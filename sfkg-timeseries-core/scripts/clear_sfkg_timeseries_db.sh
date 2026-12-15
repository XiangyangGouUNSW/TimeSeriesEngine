#!/usr/bin/env bash

set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "${script_dir}/.." && pwd)"
default_taos_root="${repo_root}/.runtime/tdengine/usr/local/taos"
default_taos_config_dir="${repo_root}/.runtime/tdengine-runtime/cfg"

taos_root="${SFKG_TAOS_ROOT:-${default_taos_root}}"
taos_bin="${SFKG_TAOS_BIN:-${taos_root}/bin/taos}"
if [[ -n "${SFKG_TAOS_CONFIG_DIR:-}" ]]; then
    taos_config_dir="${SFKG_TAOS_CONFIG_DIR}"
elif [[ -d "${default_taos_config_dir}" ]]; then
    taos_config_dir="${default_taos_config_dir}"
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
database="${SFKG_TAOS_DB:-sfkg_timeseries}"
raw_stable="${SFKG_TAOS_RAW_STABLE:-raw_timeseries_data}"

usage() {
    cat <<'USAGE'
Usage: clear_sfkg_timeseries_db.sh (--project-id PROJECT_ID | --all-projects) [--dry-run] [--yes]

Delete rows from the project's raw-data supertable, preserving its schema and
child tables. --all-projects targets only current project-scoped raw-data
supertables; it does not delete other tables or the old unsuffixed supertable.
No deletion happens without an explicit scope. --dry-run only lists targets
and row counts. --yes skips the interactive confirmation.

Environment overrides:
  SFKG_TAOS_ROOT         TDengine installation root
  SFKG_TAOS_BIN          taos CLI path
  SFKG_TAOS_CONFIG_DIR   TDengine config directory
  SFKG_TAOS_LIB_DIR      TDengine client library directory
USAGE
}

project_id=""
scope=""
dry_run=false
assume_yes=false
while (( $# > 0 )); do
    case "$1" in
        --project-id)
            if [[ -n "${scope}" || $# -lt 2 || -z "$2" ]]; then
                echo "--project-id requires one nonempty ID and cannot be combined with --all-projects" >&2
                exit 2
            fi
            scope="project"
            project_id="$2"
            shift 2
            ;;
        --all-projects)
            if [[ -n "${scope}" ]]; then
                echo "choose exactly one scope: --project-id or --all-projects" >&2
                exit 2
            fi
            scope="all"
            shift
            ;;
        --dry-run)
            dry_run=true
            shift
            ;;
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

if [[ -z "${scope}" ]]; then
    echo "choose --project-id PROJECT_ID or --all-projects; nothing was deleted" >&2
    usage >&2
    exit 2
fi

if [[ "${database}" != "sfkg_timeseries" ||
      "${raw_stable}" != "raw_timeseries_data" ]]; then
    echo "refusing unexpected target: ${database}.${raw_stable}" >&2
    exit 2
fi

if [[ ! -x "${taos_bin}" ]]; then
    echo "taos CLI not found or not executable: ${taos_bin}" >&2
    exit 1
fi
if [[ ! -d "${taos_config_dir}" ]]; then
    echo "TDengine config directory not found: ${taos_config_dir}" >&2
    exit 1
fi

export LD_LIBRARY_PATH="${taos_lib_dir}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"

# taos -s can print "DB error" yet exit with status 0, so inspect its output too.
run_sql() {
    local sql="$1" expected="$2" output
    if ! output=$("${taos_bin}" -c "${taos_config_dir}" -w 256 -s "${sql}" 2>&1); then
        printf '%s\n' "${output}" >&2
        return 1
    fi
    output="${output//$'\r'/}"
    if [[ "${expected}" == "DELETE_SUCCESS" ]]; then
        if [[ "${output}" != *"Delete OK"* && "${output}" != *"Deleted "* ]]; then
            printf '%s\n' "${output}" >&2
            echo "TDengine did not confirm SQL success; stopping" >&2
            return 1
        fi
    elif [[ "${output}" != *"${expected}"* ]]; then
        printf '%s\n' "${output}" >&2
        echo "TDengine did not confirm SQL success; stopping" >&2
        return 1
    fi
    if [[ "${output}" == *"DB error:"* || "${output}" == *"failed to connect"* ]]; then
        printf '%s\n' "${output}" >&2
        echo "TDengine did not confirm SQL success; stopping" >&2
        return 1
    fi
    printf '%s\n' "${output}"
}

if [[ "${scope}" == "project" ]]; then
    if ! command -v python3 >/dev/null 2>&1; then
        echo "python3 is required to derive the project's TDengine supertable name" >&2
        exit 1
    fi
    # Match projectStableName() in src/taos_client.cpp: FNV-1a over UTF-8 bytes.
    project_hash=$(python3 - "${project_id}" <<'PY'
import sys

h = 1469598103934665603
for byte in sys.argv[1].encode("utf-8"):
    h = ((h ^ byte) * 1099511628211) & 0xffffffffffffffff
print(format(h, "x"))
PY
    )
    wanted_stable="${raw_stable}_p_${project_hash}"
fi

listing=$(run_sql "SELECT stable_name FROM information_schema.ins_stables WHERE db_name='${database}';" "Query OK")
targets=()
while IFS= read -r line; do
    if [[ "${line}" =~ ^[[:space:]]*(raw_timeseries_data_p_[0-9a-f]{1,16})[[:space:]]*\|[[:space:]]*$ ]]; then
        stable="${BASH_REMATCH[1]}"
        if [[ "${scope}" == "all" || "${stable}" == "${wanted_stable}" ]]; then
            targets+=("${stable}")
        fi
    fi
done <<< "${listing}"

if (( ${#targets[@]} == 0 )); then
    if [[ "${scope}" == "project" ]]; then
        echo "no raw-data supertable for project ID '${project_id}' (${database}.${wanted_stable}); nothing was deleted" >&2
        exit 1
    fi
    echo "no project raw-data supertables found; nothing to delete"
    exit 0
fi

query_count() {
    local output line
    output=$(run_sql "SELECT COUNT(*) AS total_rows FROM ${database}.$1;" "Query OK")
    while IFS= read -r line; do
        if [[ "${line}" =~ ^[[:space:]]*([0-9]+)[[:space:]]*\|[[:space:]]*$ ]]; then
            printf '%s\n' "${BASH_REMATCH[1]}"
            return 0
        fi
    done <<< "${output}"
    echo "could not parse row count for ${database}.$1" >&2
    return 1
}

echo "Targets and current row counts:"
for stable in "${targets[@]}"; do
    count=$(query_count "${stable}")
    printf '  %s.%s: %s rows\n' "${database}" "${stable}" "${count}"
done

if [[ "${dry_run}" == true ]]; then
    echo "Dry run only; nothing was deleted."
    exit 0
fi

if [[ "${assume_yes}" != true ]]; then
    echo "This will permanently delete all rows from the listed supertables." >&2
    if [[ "${scope}" == "all" ]]; then
        prompt="Type DELETE ALL sfkg_timeseries PROJECTS to continue: "
        expected_confirmation="DELETE ALL sfkg_timeseries PROJECTS"
    else
        prompt="Type sfkg_timeseries/${project_id} to continue: "
        expected_confirmation="sfkg_timeseries/${project_id}"
    fi
    if ! read -r -p "${prompt}" confirmation ||
       [[ "${confirmation}" != "${expected_confirmation}" ]]; then
        echo "aborted; nothing was deleted" >&2
        exit 1
    fi
fi

for stable in "${targets[@]}"; do
    echo "Deleting rows from ${database}.${stable}..."
    result=$(run_sql "DELETE FROM ${database}.${stable};" "DELETE_SUCCESS")
    printf '%s\n' "${result}"
    remaining=$(query_count "${stable}")
    printf 'Remaining in %s.%s: %s rows\n' "${database}" "${stable}" "${remaining}"
    if [[ "${remaining}" != "0" ]]; then
        echo "cleanup not complete for ${database}.${stable}; stopping" >&2
        exit 1
    fi
done
