#!/usr/bin/env bash
# 用**源码目录**的代码跑 CLI，不碰安装目录 —— 改完源码想立刻验证时用。
# 想让它真正在线上生效，再用 deploy/sync.sh 同步到 /opt/offload 并重启。
#
# 用法：
#   bash deploy/dev-run.sh version
#   bash deploy/dev-run.sh diagnose --config /opt/offload/config.toml
#   bash deploy/dev-run.sh doctor --magnet --config /opt/offload/config.toml
#   OFFLOAD_PYTHON=/path/to/python bash deploy/dev-run.sh version
set -euo pipefail

if [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
  sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//'
  exit 0
fi

SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="${OFFLOAD_PYTHON:-/opt/offload/venv/bin/python}"

[ -x "$PY" ] || {
  echo "找不到可执行的 Python：$PY" >&2
  echo "用 OFFLOAD_PYTHON=/path/to/python 指定（需要已装 requirements.txt）" >&2
  exit 1
}

# python -m offload 靠 CWD 找包：直接切到源码根，避免再踩 No module named offload
cd "$SRC_DIR"
exec "$PY" -m offload "$@"
