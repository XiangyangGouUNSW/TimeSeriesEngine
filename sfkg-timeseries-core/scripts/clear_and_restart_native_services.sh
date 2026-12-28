#!/usr/bin/env bash

set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "${script_dir}/.." && pwd)"
clear_script="${script_dir}/clear_sfkg_timeseries_db.sh"

if [[ -n "${SFKG_TAOS_ROOT:-}" ]]; then
    taos_root="${SFKG_TAOS_ROOT}"
elif [[ -d "${repo_root}/.runtime/tdengine/usr/local/taos" ]]; then
    taos_root="${repo_root}/.runtime/tdengine/usr/local/taos"
else
    taos_root="/usr/local/taos"
fi
taos_bin="${SFKG_TAOS_BIN:-${taos_root}/bin/taos}"
taosd_bin="${SFKG_TAOSD_BIN:-${taos_root}/bin/taosd}"
if [[ -n "${SFKG_TAOS_CONFIG_DIR:-}" ]]; then
    taos_config_dir="${SFKG_TAOS_CONFIG_DIR}"
elif [[ -d "${repo_root}/.runtime/tdengine-runtime/cfg" ]]; then
    taos_config_dir="${repo_root}/.runtime/tdengine-runtime/cfg"
elif [[ -d "${repo_root}/.runtime/tdengine/cfg" ]]; then
    taos_config_dir="${repo_root}/.runtime/tdengine/cfg"
else
    taos_config_dir="${taos_root}/cfg"
fi
if [[ -n "${SFKG_TAOS_LIB_DIR:-}" ]]; then
    taos_lib_dir="${SFKG_TAOS_LIB_DIR}"
elif [[ -d "${taos_root}/driver" ]]; then
    taos_lib_dir="${taos_root}/driver"
else
    taos_lib_dir="${taos_root}/lib"
fi
core_bin="${SFKG_CORE_BIN:-}"
if [[ -z "${core_bin}" ]]; then
    for candidate in \
        "${repo_root}/build-taos-local/sfkg-timeseries-core-server" \
        "${repo_root}/build-taos/sfkg-timeseries-core-server" \
        "${repo_root}/build-integration/sfkg-timeseries-core-server" \
        "${repo_root}/build-grpc/sfkg-timeseries-core-server"; do
        if [[ -x "${candidate}" ]]; then
            core_bin="${candidate}"
            break
        fi
    done
fi
core_session="${SFKG_CORE_TMUX_SESSION:-sfkg-core}"
tdengine_session="${SFKG_TDENGINE_TMUX_SESSION:-sfkg-tdengine}"
taos_port="${SFKG_TAOS_PORT:-6030}"
core_address="${SFKG_CORE_ADDRESS:-0.0.0.0:${SFKG_CORE_PORT:-50051}}"
constraint_receiver="${SFKG_CONSTRAINT_RESULT_RECEIVER_ADDRESS:-127.0.0.1:9105}"
assume_yes=false

usage() {
    cat <<'USAGE'
Usage: clear_and_restart_native_services.sh [--yes]

Clear every project-scoped raw time-series table in sfkg_timeseries, then
restart the native TDengine and Core tmux services in dependency order.

Without --yes, the script previews the tables and row counts and asks for the
exact confirmation: DELETE ALL sfkg_timeseries PROJECTS

Environment overrides:
  SFKG_CORE_BIN, SFKG_CORE_PORT, SFKG_CORE_ADDRESS
    SFKG_CORE_ADDRESS takes precedence over SFKG_CORE_PORT.
  SFKG_TAOS_ROOT, SFKG_TAOS_BIN, SFKG_TAOSD_BIN, SFKG_TAOS_CONFIG_DIR, SFKG_TAOS_LIB_DIR, SFKG_TAOS_PORT
  SFKG_CONSTRAINT_RESULT_RECEIVER_ADDRESS
  SFKG_CORE_TMUX_SESSION, SFKG_TDENGINE_TMUX_SESSION

Requires a built Core executable, TDengine client/server binaries and a TDengine
config directory. The script can create missing tmux sessions when these exist.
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

# Use the same TCP endpoint for startup and probes, including explicit binds.
core_host=""
if [[ "${core_address}" =~ ^\[([^]]+)\]:([0-9]+)$ ]]; then
    core_host="${BASH_REMATCH[1]}"
    core_port="${BASH_REMATCH[2]}"
elif [[ "${core_address}" =~ ^([^:]*):([0-9]+)$ ]]; then
    core_host="${BASH_REMATCH[1]}"
    core_port="${BASH_REMATCH[2]}"
else
    echo "expected a TCP Core address (host:port or [IPv6]:port): ${core_address}" >&2
    exit 2
fi
if [[ ! "${core_port}" =~ ^[0-9]{1,5}$ ]] ||
   (( 10#${core_port} < 1 || 10#${core_port} > 65535 )); then
    echo "Core port must be between 1 and 65535: ${core_port}" >&2
    exit 2
fi
case "${core_host}" in
    ""|0.0.0.0|\*) core_host=127.0.0.1 ;;
    ::) core_host=::1 ;;
esac

for command in tmux nc pgrep; do
    if ! command -v "${command}" >/dev/null 2>&1; then
        echo "required command not found: ${command}" >&2
        exit 1
    fi
done

if [[ ! -x "${taos_bin}" || ! -x "${taosd_bin}" || ! -d "${taos_config_dir}" ]]; then
    echo "TDengine CLI/server/config not found. Set SFKG_TAOS_ROOT, SFKG_TAOSD_BIN and SFKG_TAOS_CONFIG_DIR." >&2
    exit 1
fi
if [[ ! -x "${core_bin}" ]]; then
    echo "Core executable not found. Build it or set SFKG_CORE_BIN to the executable path." >&2
    exit 1
fi

toolchain_lib="${repo_root}/.runtime/toolchain/usr/lib/x86_64-linux-gnu"
tdengine_ld_path="${toolchain_lib}:${taos_lib_dir}:/lib/x86_64-linux-gnu:/usr/lib/x86_64-linux-gnu"
build_tmux_command() {
    local result="" quoted argument
    for argument in "$@"; do
        printf -v quoted '%q' "${argument}"
        result+="${quoted} "
    done
    printf '%s' "${result% }"
}

tdengine_command="$(build_tmux_command env "LD_LIBRARY_PATH=${tdengine_ld_path}" "${taosd_bin}" -c "${taos_config_dir}")"
core_command="$(build_tmux_command env -u grpc_proxy -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY -u ALL_PROXY -u all_proxy \
    "LD_LIBRARY_PATH=${tdengine_ld_path}" \
    "SFKG_TAOS_HOST=${SFKG_TAOS_HOST:-127.0.0.1}" "SFKG_TAOS_PORT=${taos_port}" \
    "SFKG_TAOS_USER=${SFKG_TAOS_USER:-root}" "SFKG_TAOS_PASSWORD=${SFKG_TAOS_PASSWORD:-taosdata}" \
    "SFKG_TAOS_DB=${SFKG_TAOS_DB:-sfkg_timeseries}" \
    "SFKG_TAOS_KEEP_DAYS=${SFKG_TAOS_KEEP_DAYS:-365000}" \
    "SFKG_TAOS_RAW_STABLE=${SFKG_TAOS_RAW_STABLE:-raw_timeseries_data}" \
    "SFKG_TAOS_WRITE_CONNECTIONS=${SFKG_TAOS_WRITE_CONNECTIONS:-16}" \
    "SFKG_INGEST_COLD_WORKERS=${SFKG_INGEST_COLD_WORKERS:-16}" \
    "SFKG_INGEST_HOT_WORKERS=${SFKG_INGEST_HOT_WORKERS:-16}" \
    "SFKG_INGEST_HOT_SEQUENCE_WORKERS=${SFKG_INGEST_HOT_SEQUENCE_WORKERS:-32}" \
    "SFKG_INGEST_QUEUE_CAPACITY=${SFKG_INGEST_QUEUE_CAPACITY:-128}" \
    "SFKG_CONSTRAINT_RESULT_RECEIVER_ADDRESS=${constraint_receiver}" \
    "SFKG_TIMESERIES_CORE_ADDRESS=${core_address}" "${core_bin}" "${core_address}")"

check_or_prepare_session() {
    local session="$1" expected="$2" command="$3" port="$4" host="${5:-127.0.0.1}" start
    if tmux has-session -t "${session}" 2>/dev/null; then
        start="$(tmux display-message -pt "${session}:0.0" '#{pane_start_command}' 2>/dev/null || true)"
        if [[ "${start}" == *"${expected}"* ]]; then
            tmux set-window-option -t "${session}:0" remain-on-exit on
            if ! nc -z -w 1 "${host}" "${port}" >/dev/null 2>&1; then
                tmux respawn-pane -k -t "${session}:0.0"
            fi
            return 0
        fi
        if nc -z -w 1 "${host}" "${port}" >/dev/null 2>&1; then
            echo "${session} exists but does not own port ${port}; refusing to replace it" >&2
            return 1
        fi
        tmux set-window-option -t "${session}:0" remain-on-exit on
        tmux respawn-pane -k -t "${session}:0.0" "${command}"
    else
        if nc -z -w 1 "${host}" "${port}" >/dev/null 2>&1; then
            echo "port ${port} is already active outside tmux session ${session}; refusing to stop an unmanaged service" >&2
            return 1
        fi
        tmux new-session -d -s "${session}" -c "${repo_root}" "${command}"
        tmux set-window-option -t "${session}:0" remain-on-exit on
    fi
}

export SFKG_TAOS_ROOT="${taos_root}"
export SFKG_TAOS_BIN="${taos_bin}"
export SFKG_TAOS_CONFIG_DIR="${taos_config_dir}"
export SFKG_TAOS_LIB_DIR="${taos_lib_dir}"

wait_for_port_state() {
    local port="$1" desired="$2" label="$3" host="$4"
    for _ in $(seq 1 60); do
        if nc -z -w 1 "${host}" "${port}" >/dev/null 2>&1; then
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
        if ! nc -z -w 1 127.0.0.1 "${taos_port}" >/dev/null 2>&1; then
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

tdengine_was_stopped=false
if nc -z -w 1 "${core_host}" "${core_port}" >/dev/null 2>&1; then
    check_or_prepare_session "${core_session}" "${core_bin}" "${core_command}" "${core_port}" "${core_host}"
fi
if taos_is_healthy; then
    check_or_prepare_session "${tdengine_session}" "${taosd_bin}" "${tdengine_command}" "${taos_port}"
else
    tdengine_was_stopped=true
    if pgrep -x taosd >/dev/null 2>&1; then
        if ! tmux has-session -t "${tdengine_session}" 2>/dev/null; then
            echo "TDengine is active outside tmux session ${tdengine_session}; refusing to stop an unmanaged service" >&2
            exit 1
        fi
        echo "TDengine is starting; waiting for it..."
    else
        echo "TDengine is stopped; starting it for the cleanup preview..."
        check_or_prepare_session "${tdengine_session}" "${taosd_bin}" "${tdengine_command}" "${taos_port}"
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
if nc -z -w 1 "${core_host}" "${core_port}" >/dev/null 2>&1; then
    check_or_prepare_session "${core_session}" "${core_bin}" "${core_command}" "${core_port}" "${core_host}"
    tmux send-keys -t "${core_session}:0.0" C-c
    wait_for_port_state "${core_port}" closed Core "${core_host}"
elif [[ "$(tmux display-message -pt "${core_session}:0.0" '#{pane_dead}' 2>/dev/null || true)" == 0 ]]; then
    echo "Core tmux pane is active but ${core_address} is not reachable; refusing to clear history" >&2
    exit 1
else
    echo "Core is already stopped"
fi

echo "Clearing all project-scoped raw time-series history..."
"${clear_script}" --all-projects --yes

echo "Stopping TDengine..."
stop_tdengine

echo "Starting TDengine..."
check_or_prepare_session "${tdengine_session}" "${taosd_bin}" "${tdengine_command}" "${taos_port}"
wait_for_taos

echo "Starting Core..."
check_or_prepare_session "${core_session}" "${core_bin}" "${core_command}" "${core_port}" "${core_host}"
wait_for_port_state "${core_port}" open Core "${core_host}"

echo "Cleanup and restart completed. TDengine port: ${taos_port}; Core port: ${core_port}."
