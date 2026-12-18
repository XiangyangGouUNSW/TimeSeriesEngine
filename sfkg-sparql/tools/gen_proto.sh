#!/usr/bin/env bash
# 生成 gRPC stub（结果在 generated/，已 gitignore，各端自己生成、不提交）。
# 用法：
#   tools/gen_proto.sh                       # 用当前环境 python
#   PYTHON=/path/to/python tools/gen_proto.sh  # 指定解释器（例如 conda 的 sfkg 环境）
set -euo pipefail

cd "$(dirname "$0")/.."
PYTHON="${PYTHON:-python3}"

mkdir -p generated

"$PYTHON" -m grpc_tools.protoc \
  -I proto \
  --python_out=generated \
  --grpc_python_out=generated \
  proto/sparql_rule.proto

echo "generated stubs:"
ls generated
