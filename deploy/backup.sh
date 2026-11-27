#!/usr/bin/env bash
# 导出 config.toml + SQLite 一致快照（可选下载文件/种子）。
#
# 用法：
#   bash deploy/backup.sh                          # → /opt/offload/backup-YYYYMMDD-HHMMSS.tar.gz
#   bash deploy/backup.sh /root/backup.tar.gz
#   bash deploy/backup.sh --include-downloads      # 含 downloads/ 与 qB 种子（体积大）
set -euo pipefail

APP_DIR="${OFFLOAD_INSTALL_DIR:-/opt/offload}"
CONFIG="${OFFLOAD_CONFIG:-$APP_DIR/config.toml}"
DATA_DIR="${OFFLOAD_DATA_DIR:-$APP_DIR/data}"
QB_HOME="${OFFLOAD_QB_HOME:-/home/offload}"
INCLUDE_DOWNLOADS=0
OUT=""

for arg in "$@"; do
  case "$arg" in
    --include-downloads) INCLUDE_DOWNLOADS=1 ;;
    -h|--help)
      sed -n '2,10p' "$0" | sed 's/^# //'
      exit 0 ;;
    *) OUT="$arg" ;;
  esac
done

[ "$(id -u)" -eq 0 ] || { echo "请用 root 运行" >&2; exit 1; }
[ -f "$CONFIG" ] || { echo "配置不存在：$CONFIG" >&2; exit 1; }

[ -n "$OUT" ] || OUT="$APP_DIR/backup-$(date +%Y%m%d-%H%M%S).tar.gz"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

mkdir -p "$TMP/offload/data"
cp "$CONFIG" "$TMP/offload/config.toml"

if [ -f "$DATA_DIR/offload.db" ]; then
  if command -v sqlite3 >/dev/null 2>&1; then
    # WAL checkpoint + VACUUM INTO：拿一致快照，不带 -wal/-shm
    sqlite3 "$DATA_DIR/offload.db" "PRAGMA wal_checkpoint(TRUNCATE);" >/dev/null 2>&1 || true
    sqlite3 "$DATA_DIR/offload.db" "VACUUM INTO '$TMP/offload/data/offload.db';" \
      || cp "$DATA_DIR/offload.db" "$TMP/offload/data/offload.db"
  else
    cp "$DATA_DIR/offload.db" "$TMP/offload/data/offload.db"
  fi
  echo "  已导出数据库快照"
fi

if [ "$INCLUDE_DOWNLOADS" -eq 1 ]; then
  echo "  包含 downloads/（可能很大）"
  cp -a "$APP_DIR/downloads" "$TMP/offload/downloads" 2>/dev/null || true
  if [ -d "$QB_HOME/.config/qBittorrent/BT_backup" ]; then
    mkdir -p "$TMP/offload/qBittorrent"
    cp -a "$QB_HOME/.config/qBittorrent/BT_backup" "$TMP/offload/qBittorrent/" 2>/dev/null || true
  fi
fi

tar -czf "$OUT" -C "$TMP" offload
chmod 600 "$OUT"
echo "备份完成：$OUT（$(du -h "$OUT" | cut -f1)）"
echo "在新机器上恢复：bash deploy/install.sh --restore $OUT"
echo "⚠ 恢复前务必先停掉旧机器（同一 bot token 双跑会抢 Telegram 更新）"
