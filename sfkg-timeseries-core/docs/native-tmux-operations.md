# 原生服务重启和数据清理

本文说明通过 tmux 原生运行 Core 和 TDengine 的操作。会话名默认为 `sfkg-core` 和 `sfkg-tdengine`。Docker 部署请使用 Compose 部署脚本。

单独重启服务的 `tmux respawn-pane` 命令要求对应会话存在。清理并重启脚本 `scripts/clear_and_restart_native_services.sh` 可以创建缺失的 tmux 会话，但运行机器仍需安装 tmux、TDengine 客户端/服务端和配置，并先构建 Core。脚本会自动查找常见的 Core 构建目录；也可以用环境变量指定：

```bash
export SFKG_CORE_BIN=/path/to/sfkg-timeseries-core-server
export SFKG_TAOS_ROOT=/path/to/taos
export SFKG_TAOS_CONFIG_DIR=/path/to/taos/cfg
```

如果 TDengine 已在 tmux 外运行，脚本会拒绝接管该进程，避免误停其他服务。全新克隆没有预构建的二进制或 TDengine 运行目录；请先按仓库 README 构建 Core 并准备 TDengine。

## 哪些情况需要重启

- 只修改或重建了 Core：只重启 Core，TDengine 可以继续运行。
- 只调整了 TDengine，或 TDengine 进程异常：重启 TDengine；确认数据库恢复后，再重启 Core。Core 启动时会连接 TDengine 并初始化数据库结构。
- 两边都要重启：先重启 TDengine，等数据库就绪，再重启 Core。
- 只是想清空测试数据：重启服务不会清理数据；数据清理是单独操作。

下列命令都在普通 shell 终端执行，不需要先 attach 到 tmux。`respawn-pane -k` 会结束对应 pane 中的旧进程，并用该 pane 原来保存的启动命令重新启动。

## 只重启 Core

确保 TDengine 正常后执行：

```bash
tmux respawn-pane -k -t sfkg-core:0.0
```

## 只重启 TDengine

为避免 Core 在数据库重启期间连接失败，先停 Core 和 TDengine，确认旧进程退出，再按 TDengine、Core 的顺序恢复。下面整段在普通 shell 中执行：

```bash
tmux send-keys -t sfkg-core C-c
while nc -z -w 1 127.0.0.1 50051; do sleep 1; done

tmux send-keys -t sfkg-tdengine C-c
while pgrep -x taosd >/dev/null; do sleep 1; done

tmux respawn-pane -k -t sfkg-tdengine:0.0
```

确认 TDengine 可连接：

```bash
LD_LIBRARY_PATH=/home/yumiduo/attempt/暑期项目/sfkg-timeseries-core/.runtime/toolchain/usr/lib/x86_64-linux-gnu:/home/yumiduo/attempt/暑期项目/sfkg-timeseries-core/.runtime/tdengine/usr/local/taos/driver:/lib/x86_64-linux-gnu:/usr/lib/x86_64-linux-gnu \
/home/yumiduo/attempt/暑期项目/sfkg-timeseries-core/.runtime/tdengine/usr/local/taos/bin/taos \
-c /tmp/sfkg-core-integration/td/cfg -k
```

看到 `2: service ok` 后再重启 Core：

```bash
tmux respawn-pane -k -t sfkg-core:0.0
```

只重启 Core 时，不需要停止 TDengine，直接执行上方“只重启 Core”的命令即可。

## 确认状态与查看日志

```bash
tmux ls
ss -lntp | grep -E ':(6030|50051)\b'
nc -vz 127.0.0.1 6030
nc -vz 127.0.0.1 50051
```

查看某个服务的实时输出：

```bash
tmux attach -t sfkg-core
tmux attach -t sfkg-tdengine
```

按 `Ctrl-b`，再按 `d`，可以离开 tmux 并保持服务继续运行。

## 一次性清理全部项目历史并重启

仓库提供了组合脚本：

```bash
./scripts/clear_and_restart_native_services.sh
```

脚本会先确保 TDengine 的 tmux 会话存在且数据库可用，再预览目标表和行数，并要求输入 `DELETE ALL sfkg_timeseries PROJECTS` 确认；之后停止 Core、删除所有项目时序表中的历史行、重启并健康检查 TDengine，最后重启 Core。若 TDengine 原本已停止，脚本会启动它完成预览；取消操作时，会将临时启动的 TDengine 停回。确认当前预览无误且希望跳过交互提示时，可显式加 `--yes`。
