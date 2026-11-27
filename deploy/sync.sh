#!/usr/bin/env bash
# 把源码目录的代码同步到安装目录并重启（开发迭代用。
# 只动代码与文档：config.toml / data / downloads / 数据库一律不碰）。
#
# 用法：
#   bash deploy/sync.sh                     # 同步 + 重启 offload
#   bash deploy/sync.sh --no-restart        # 只同步，不重启
#   bash deploy/sync.sh --check             # 同步 + 重启 + 跑一次 doctor
#   bash deploy/sync.sh --config /root/x.toml --check
#   OFFLOAD_INSTALL_DIR=/srv/offload bash deploy/sync.sh
#
# 与 install.sh 的区别：install.sh 是"装机器"（用户/目录/依赖/systemd/配置），
# 本脚本只做"把新代码放进去"，几秒钟完成，适合改完源码后反复迭代。
set -euo pipefail

SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
APP_DIR="${OFFLOAD_INSTALL_DIR:-/opt/offload}"
APP_NAME="offload"
UNIT="offload.service"
CONFIG="${OFFLOAD_CONFIG:-$APP_DIR/config.toml}"
RESTART=1
CHECK=0

while [ $# -gt 0 ]; do
  case "$1" in
    --no-restart) RESTART=0; shift ;;
    --check) CHECK=1; shift ;;
    --config) CONFIG="$2"; shift 2 ;;
    --config=*) CONFIG="${1#*=}"; shift ;;
    -h|--help) sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "未知参数：$1（--help 查看用法）" >&2; exit 1 ;;
  esac
done

[ "$(id -u)" -eq 0 ] || { echo "请用 root 运行" >&2; exit 1; }
[ -d "$APP_DIR/offload" ] || { echo "安装目录不存在：$APP_DIR（先跑 deploy/install.sh）" >&2; exit 1; }
[ -d "$SRC_DIR/offload" ] || { echo "源码目录不完整：$SRC_DIR/offload 不存在" >&2; exit 1; }

echo "== 同步代码 =="
echo "  源码：$SRC_DIR"
echo "  安装：$APP_DIR"
if command -v rsync >/dev/null 2>&1; then
  mkdir -p "$APP_DIR/deploy"
  # --delete：源码里删掉的模块也要从安装目录消失，避免"幽灵模块"继续被 import
  rsync -a --delete --exclude '__pycache__' "$SRC_DIR/offload/" "$APP_DIR/offload/"
  rsync -a --delete --exclude '__pycache__' "$SRC_DIR/deploy/" "$APP_DIR/deploy/"
else
  cp -rf "$SRC_DIR/offload/." "$APP_DIR/offload/"
  rm -rf "$APP_DIR/offload/__pycache__"
  mkdir -p "$APP_DIR/deploy"
  cp -rf "$SRC_DIR/deploy/." "$APP_DIR/deploy/"
fi
for f in README.md AGENTS.md PROJECT_NOTES.md PLAN.md requirements.txt requirements-dev.txt; do
  [ -f "$SRC_DIR/$f" ] && cp -f "$SRC_DIR/$f" "$APP_DIR/$f"
done
chown -R "$APP_NAME:$APP_NAME" "$APP_DIR/offload" "$APP_DIR/deploy" 2>/dev/null || true
echo "  ✓ 已同步"

if [ "$RESTART" -eq 1 ]; then
  echo "== 重启 =="
  systemctl restart "$UNIT"
  echo "  ✓ $UNIT 已重启"
fi

if [ "$CHECK" -eq 1 ]; then
  echo "== 自检 =="
  # 用安装目录的 venv，并 cd 到 APP_DIR（python -m offload 靠 CWD 找包）
  ( cd "$APP_DIR" && "$APP_DIR/venv/bin/python" -m offload --config "$CONFIG" doctor )
fi
