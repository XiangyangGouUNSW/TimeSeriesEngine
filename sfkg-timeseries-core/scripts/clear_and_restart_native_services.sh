#!/usr/bin/env bash

set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "${script_dir}/.." && pwd)"
clear_script="${script_dir}/clear_sfkg_timeseries_db.sh"

taos_root="${SFKG_TAOS_ROOT:-${repo_root}/.runtime/tdengine/usr/local/taos}"
taos_bin="${SFKG_TAOS_BIN:-${taos_root}/bin/taos}"
taos_config_dir="${SFKG_TAOS_CONFIG_DIR:-/tmp/sfkg-core-integration/td/cfg}"
taos_lib_dir="${SFKG_TAOS_LIB_DIR:-${taos_root}/driver}"
core_session="${SFKG_CORE_TMUX_SESSION:-sfkg-core}"
tdengine_session="${SFKG_TDENGINE_TMUX_SESSION:-sfkg-tdengine}"
assume_yes=false

usage() {
    cat <<'USAGE'
Usage: clear_and_restart_native_services.sh [--yes]

Clear every project-scoped raw time-series table in sfkg_timeseries, then
restart the native TDengine and Core tmux services in dependency order.

Without --yes, the script previews the tables and row counts and asks for the
exact confirmation: DELETE ALL sfkg_timeseries PROJECTS

Environment overrides:
  SFKG_TAOS_ROOT, SFKG_TAOS_BIN, SFKG_TAOS_CONFIG_DIR, SFKG_TAOS_LIB_DIR
  SFKG_CORE_TMUX_SESSION, SFKG_TDENGINE_TMUX_SESSION
USAGE
}

while (( $# > 0 )); do
    case "$1" in
        --yes)
            assume_yes=true
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "unknown argument: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

for command in tmux nc pgrep; do
    if ! command -v "${command}" >/dev/null 2>&1; then
        echo "required command not found: ${command}" >&2
        exit 1
    fi
done

if [[ ! -x "${taos_bin}" || ! -d "${taos_config_dir}" ]]; then
    echo "TDengine CLI/config not found: ${taos_bin}, ${taos_config_dir}" >&2
    exit 1
fi

core_start="$(tmux display-message -pt "${core_session}:0.0" '#{pane_start_command}' 2>/dev/null || true)"
tdengine_start="$(tmux display-message -pt "${tdengine_session}:0.0" '#{pane_start_command}' 2>/dev/null || true)"
if [[ "${core_start}" != *sfkg-timeseries-core-server* ]]; then
    echo "${core_session}:0.0 does not retain the Core startup command; refusing to stop services" >&2
    exit 1
fi
if [[ "${tdengine_start}" != *taosd* ]]; then
    echo "${tdengine_session}:0.0 does not retain the TDengine startup command; refusing to stop services" >&2
    exit 1
fi

export SFKG_TAOS_ROOT="${taos_root}"
export SFKG_TAOS_BIN="${taos_bin}"
export SFKG_TAOS_CONFIG_DIR="${taos_config_dir}"
export SFKG_TAOS_LIB_DIR="${taos_lib_dir}"

wait_for_port_state() {
    local port="$1" desired="$2" label="$3"
    for _ in $(seq 1 60); do
        if nc -z -w 1 127.0.0.1 "${port}" >/dev/null 2>&1; then
            if [[ "${desired}" == "open" ]]; then
                echo "${label} port ${port} is ready"
                return 0
            fi
        elif [[ "${desired}" == "closed" ]]; then
            echo "${label} port ${port} is stopped"
            return 0
        fi
        sleep 1
    done
    echo "timed out waiting for ${label} port ${port} to become ${desired}" >&2
    return 1
}

wait_for_taos() {
    local output=""
    for _ in $(seq 1 90); do
        if output="$(LD_LIBRARY_PATH="${taos_lib_dir}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}" "${taos_bin}" -c "${taos_config_dir}" -k 2>&1)" &&
           [[ "${output}" == *"2: service ok"* ]]; then
            echo "TDengine health check passed: 2: service ok"
            return 0
        fi
        sleep 1
    done
    printf '%s\n' "${output:-TDengine CLI produced no output}" >&2
    echo "TDengine did not become healthy" >&2
    return 1
}

taos_is_healthy() {
    local output
    output="$(LD_LIBRARY_PATH="${taos_lib_dir}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}" "${taos_bin}" -c "${taos_config_dir}" -k 2>&1)" || return 1
    [[ "${output}" == *"2: service ok"* ]]
}

stop_tdengine() {
    tmux send-keys -t "${tdengine_session}:0.0" C-c
    for _ in $(seq 1 60); do
        if ! pgrep -x taosd >/dev/null 2>&1 &&
           ! nc -z -w 1 127.0.0.1 6030 >/dev/null 2>&1; then
            return 0
        fi
        sleep 1
    done
    echo "TDengine did not stop cleanly; inspect its tmux pane" >&2
    return 1
}

restore_stopped_tdengine() {
    if [[ "${tdengine_was_stopped}" == true ]]; then
        echo "Stopping TDengine again because cleanup was canceled..."
        stop_tdengine
    fi
}

tmux set-window-option -t "${core_session}:0" remain-on-exit on
tmux set-window-option -t "${tdengine_session}:0" remain-on-exit on

tdengine_was_stopped=false
if ! taos_is_healthy; then
    if pgrep -x taosd >/dev/null 2>&1; then
        echo "TDengine is running but not healthy yet; waiting for it..."
    else
        echo "TDengine is stopped; starting it for the cleanup preview..."
        tdengine_was_stopped=true
        tmux respawn-pane -k -t "${tdengine_session}:0.0"
    fi
    if ! wait_for_taos; then
        restore_stopped_tdengine || true
        exit 1
    fi
fi

echo "Previewing all project-scoped time-series tables in sfkg_timeseries:"
if ! "${clear_script}" --all-projects --dry-run; then
    restore_stopped_tdengine || true
    exit 1
fi

if [[ "${assume_yes}" != true ]]; then
    confirmation=""
    if ! read -r -p "This permanently deletes all listed history. Type DELETE ALL sfkg_timeseries PROJECTS to continue: " confirmation ||
       [[ "${confirmation}" != "DELETE ALL sfkg_timeseries PROJECTS" ]]; then
        restore_stopped_tdengine || true
        echo "aborted; no data was deleted" >&2
        exit 1
    fi
fi

echo "Stopping Core before clearing history..."
if nc -z -w 1 127.0.0.1 50051 >/dev/null 2>&1; then
    tmux send-keys -t "${core_session}:0.0" C-c
    wait_for_port_state 50051 closed Core
else
    echo "Core is already stopped"
fi

echo "Clearing all project-scoped raw time-series history..."
"${clear_script}" --all-projects --yes

echo "Stopping TDengine..."
stop_tdengine

echo "Starting TDengine..."
tmux respawn-pane -k -t "${tdengine_session}:0.0"
wait_for_taos

echo "Starting Core..."
tmux respawn-pane -k -t "${core_session}:0.0"
wait_for_port_state 50051 open Core

echo "Cleanup and restart completed. TDengine port: 6030; Core port: 50051."
