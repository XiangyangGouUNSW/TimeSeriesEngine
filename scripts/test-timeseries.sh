#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
core="$root/sfkg-timeseries-core"
service="$root/timeseries-service/sfkg-timeseries-service"
suite=${1:-smoke}
case "$suite" in
  smoke) targets=(data_validation_test runtime_config_registry_test) ;;
  constraints) targets=(constraint_check_engine_test) ;;
  derived) targets=(derived_series_service_test) ;;
  real) targets=(sfkg-timeseries-core-server) ;;
  service-constraints|service-all) targets=() ;;
  -h|--help)
    printf 'Usage: %s [smoke|constraints|derived|service-constraints|service-all|real]\n' "$0"
    echo '  real  本机 TDengine + Core + Analysis，临时数据库，告警仅发往测试接收器'
    echo '        同级检出 timeseries-analysis。可通过 TIMESERIES_TEST_PYTHON 指定已安装 Analysis 依赖的 Python。'
    echo '        可通过 SFKG_TAOS_ROOT 指定 TDengine 安装目录，需含 bin/taosd、bin/taos、include 和 driver。'
    exit 0 ;;
  *) printf 'Unknown suite: %s. Use --help.\n' "$suite" >&2; exit 2 ;;
esac

work=$(mktemp -d "${TMPDIR:-/tmp}/timeseries-tests.XXXXXXXX")
work=$(realpath "$work")
trap 'rm -rf -- "$work"' EXIT

if (( ${#targets[@]} )); then
  toolchain="$core/.runtime/toolchain/usr"
  if [[ -x "$toolchain/bin/cmake" ]]; then
    export PATH="$toolchain/bin:$PATH"
    export LD_LIBRARY_PATH="$toolchain/lib/$(uname -m)-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  fi
  build="$work/core"
  options=(-DCMAKE_BUILD_TYPE=Debug -DSFKG_WITH_TAOS=OFF -DSFKG_BUILD_GRPC=OFF -DSFKG_BUILD_TESTS=ON)
  if [[ "$suite" == real ]]; then
    analysis="$root/timeseries-analysis/sfkg-timeseries-analysis"
    td=$(realpath "${SFKG_TAOS_ROOT:-$core/.runtime/tdengine/usr/local/taos}")
    cache="$core/.cache/analysis-real"
    python=${TIMESERIES_TEST_PYTHON:-"$cache/venv/bin/python"}
    if [[ -z ${TIMESERIES_TEST_PYTHON:-} && ! -x $python ]]; then
      python="$analysis/.venv/bin/python"
      [[ -x $python ]] || python=python3
    fi
    python=$(command -v "$python") || { echo '请检查 TIMESERIES_TEST_PYTHON' >&2; exit 1; }
    [[ $python == /* ]] || python="$PWD/$python"
    [[ -f "$analysis/src/analysis_engine.py" ]] || { echo "缺少 Analysis 检出 $analysis" >&2; exit 1; }
    [[ -x "$td/bin/taosd" && -x "$td/bin/taos" ]] || { echo "请设置包含 taosd 和 taos 的 SFKG_TAOS_ROOT" >&2; exit 1; }
    mkdir -p "$cache" "$work/td/cfg"
    exec 9>"$cache/build.lock"
    flock 9
    build="$cache/build"
    # Core 把配置路径编译进二进制。锁内仅切换临时配置链接，复跑无需重编译。
    ln -sfnT "$work/td/cfg" "$cache/cfg"
    trap 'rm -f -- "$cache/cfg"; rm -rf -- "$work"' EXIT
    options=(-DSFKG_WITH_TAOS=ON -DSFKG_BUILD_GRPC=ON -DSFKG_BUILD_TESTS=OFF
             -DCMAKE_PREFIX_PATH="$toolchain" -DSFKG_TAOS_ROOT="$cache"
             -DSFKG_TAOS_INCLUDE_DIR="$td/include" -DSFKG_TAOS_LIBRARY="$td/driver/libtaos.so")
    export PYTHONDONTWRITEBYTECODE=1 PYTHONOPTIMIZE=0 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 CUDA_VISIBLE_DEVICES=""
    export PYTHONPATH="$work:$analysis/src" TMPDIR="$work"
    "$python" -m grpc_tools.protoc -I"$core/proto" -I"$analysis/proto" --python_out="$work" --grpc_python_out="$work" \
      timeseries_core.proto timeseries_analysis.proto
  fi
  printf 'Running Core suite: %s\n' "$suite"
  if ! {
    cmake -S "$core" -B "$build" -DSFKG_BUILD_DEMOS=OFF "${options[@]}" &&
    cmake --build "$build" --parallel "${TIMESERIES_TEST_JOBS:-4}" --target "${targets[@]}"
  } >"$work/build.log" 2>&1; then
    tail -40 "$work/build.log" >&2
    exit 1
  fi
  if [[ "$suite" == real ]]; then
    cd "$work"
    export LD_LIBRARY_PATH="$td/driver${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    if ! timeout -k 30 120 "$python" -u "$root/scripts/real_timeseries.py" \
        "$td/bin/taosd" "$build/${targets[0]}" >check.log 2>&1; then
      if [[ -f td.log ]]; then grep -E 'ERROR|FATAL' td.log | tail -4 >&2 || true; fi
      if [[ -f core.log ]]; then tail -5 core.log >&2; fi
      tail -15 check.log >&2
      exit 1
    fi
    tail -n 1 check.log
    exit 0
  fi
  pattern=$(IFS='|'; printf '%s' "${targets[*]}")
  ctest --test-dir "$work/core" -R "^($pattern)$" --output-on-failure
else
  cd "$service"
  export TIMESERIES_GRPC_SERVER_PORT=0 TIMESERIES_GRPC_ANALYSIS_RECEIVER_PORT=0
  export TIMESERIES_LOCAL_STORE_DIR="$work/data"
  export TIMESERIES_CATALOG_DB="$work/catalog.sqlite3"
  export LOG_PATH="$work/logs"
  args=(-B -ntp)
  if [[ "$suite" == service-constraints ]]; then
    args+=(-Dtest=ConstraintOrGroupLargeScaleTests,ConstraintAlarmEventTest,DeviceConstraintTests)
  fi
  printf 'Running Service suite: %s\n' "$suite"
  if bash ./mvnw "${args[@]}" test >"$work/maven.log" 2>&1; then
    grep -E 'Tests run:|BUILD SUCCESS' "$work/maven.log" | tail -2
  else
    tail -60 "$work/maven.log" >&2
    exit 1
  fi
fi
