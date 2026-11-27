#!/usr/bin/env bash
# 卸载：默认保留 /opt/offload（配置与数据）；--purge 彻底删除（双确认）。
set -euo pipefail

APP_DIR="${OFFLOAD_INSTALL_DIR:-/opt/offload}"
QB_HOME="${OFFLOAD_QB_HOME:-/home/offload}"
PURGE=0
for arg in "$@"; do
  case "$arg" in
    --purge) PURGE=1 ;;
    -h|--help) sed -n '2,6p' "$0" | sed 's/^# //'; exit 0 ;;
    *) echo "未知参数：$arg" >&2; exit 1 ;;
  esac
done

[ "$(id -u)" -eq 0 ] || { echo "请用 root 运行" >&2; exit 1; }

echo "停止并禁用服务…"
systemctl stop offload offload-qbt 2>/dev/null || true
systemctl disable offload offload-qbt 2>/dev/null || true
rm -f /etc/systemd/system/offload.service /etc/systemd/system/offload-qbt.service
systemctl daemon-reload
echo "✓ systemd 单元已移除"

if [ "$PURGE" -eq 1 ]; then
  read -r -p "彻底删除会清空 $APP_DIR、qB 配置和用户 offload。输入 offload 确认： " ans || true
  if [ "$ans" != "offload" ]; then
    echo "确认不匹配，已取消（服务仍处于停止状态）"
    exit 1
  fi
  rm -rf "$APP_DIR" "$QB_HOME/.config/qBittorrent"
  userdel -r offload 2>/dev/null || true
  echo "✓ 已彻底卸载"
else
  echo "数据保留在 $APP_DIR（需要彻底删除请加 --purge）"
fi
