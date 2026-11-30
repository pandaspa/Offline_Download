#!/usr/bin/env bash
# Offline_Download 一键安装 / 管理脚本（幂等，可重复运行）
#
# 用法：
#   bash deploy/install.sh --config /root/Offline_Download/config.toml
#   bash deploy/install.sh --config ... --qb-source=apt|static|manual
#   bash deploy/install.sh --restore backup.tar.gz
#   bash deploy/install.sh            # 已安装时进入管理菜单
#   bash deploy/install.sh --repo https://github.com/<user>/<repo>.git \
#                          --config /root/Offline_Download/config.toml
#   # (curl|wget) 直接下 install.sh 单文件 + --repo 也能装（自动 clone 到
#   #   /root/Offline_Download 后继续），目标机不用预先有项目文件
#
# 设计要点：
# - 目标机器：Ubuntu/Debian，2 核 2GB，默认路径 /opt/offload
# - 不覆盖已存在的 config.toml 与服务单元（重跑只做修复/升级）
# - qBittorrent 只监听 127.0.0.1:8080，LocalHostAuth=false
# - 依赖顺序：vendor wheels → pip 镜像 → 失败即停
set -euo pipefail

APP_NAME="offload"
APP_DIR="${OFFLOAD_INSTALL_DIR:-/opt/offload}"
QB_HOME="/home/${APP_NAME}"
CONFIG_PATH=""
DATA_DIR=""
DOWNLOAD_DIR=""
UNIT_BOT="offload.service"
UNIT_QB="offload-qbt.service"
QB_PORT="${OFFLOAD_QB_PORT:-8080}"
# BT 监听端口（固定下来才能"放行一次永久有效"；0 = 不固定，每次重启随机换）
BT_PORT="${OFFLOAD_BT_PORT:-51413}"
QB_SOURCE="${OFFLOAD_QB_SOURCE:-apt}"   # apt | static | manual
RESTORE_FILE=""
INCLUDE_DOWNLOADS=0
SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY_BIN=""
QB_BIN="/usr/bin/qbittorrent-nox"
# 自检发现"配置还没填完"时置 1：此时不启动服务（避免无意义的重启循环），
# 填好 config.toml 后由用户手动 restart。
SMOKE_SKIP_START=0

RED=$'\e[31m'; GRN=$'\e[32m'; YEL=$'\e[33m'; CYA=$'\e[36m'; DIM=$'\e[2m'; RST=$'\e[0m'
say()  { printf '%s\n' "$*"; }
ok()   { printf '%s✓%s %s\n' "$GRN" "$RST" "$*"; }
warn() { printf '%s⚠%s %s\n' "$YEL" "$RST" "$*"; }
die()  { printf '%s✗%s %s\n' "$RED" "$RST" "$*" >&2; exit 1; }
step() { printf '\n%s== %s ==%s\n' "$CYA" "$*" "$RST"; }

usage() {
  cat <<'EOF'
用法：
  install.sh [--config PATH] [--qb-source apt|static|manual] [--restore FILE]
             [--dir PATH] [--qb-port PORT] [--bt-port PORT] [--no-firewall]
             [--no-bbr] [--include-downloads] [--purge] [--menu]
  install.sh --repo <git-url> [--source-dir PATH] [--config PATH] ...
  install.sh --help

--repo <git-url>   直接从 git 仓库拉取源码再安装（目标机上不需要预先有项目文件）。
                   clone 到 --source-dir（默认 /root/Offline_Download）后自动继续。
--source-dir PATH  --repo 时源码落地目录（默认 /root/Offline_Download）。
--no-bbr           不配置 BBR 拥塞控制（默认配置；回传走 TCP，慢链路上不开会慢几十倍）。
                   ⚠ 只在两台机器直连、链路干净时才有意义。

无参数且已安装时会进入管理菜单。
EOF
}

PURGE=0
MENU_MODE=0
NO_FIREWALL="${OFFLOAD_NO_FIREWALL:-0}"
NO_BBR="${OFFLOAD_NO_BBR:-0}"
REPO_URL=""
SOURCE_DIR="/root/Offline_Download"
while [ $# -gt 0 ]; do
  case "$1" in
    --config) CONFIG_PATH="$2"; shift 2 ;;
    --config=*) CONFIG_PATH="${1#*=}"; shift ;;
    --qb-source) QB_SOURCE="$2"; shift 2 ;;
    --qb-source=*) QB_SOURCE="${1#*=}"; shift ;;
    --restore) RESTORE_FILE="$2"; shift 2 ;;
    --restore=*) RESTORE_FILE="${1#*=}"; shift ;;
    --dir) APP_DIR="$2"; shift 2 ;;
    --dir=*) APP_DIR="${1#*=}"; shift ;;
    --qb-port) QB_PORT="$2"; shift 2 ;;
    --qb-port=*) QB_PORT="${1#*=}"; shift ;;
    --bt-port) BT_PORT="$2"; shift 2 ;;
    --bt-port=*) BT_PORT="${1#*=}"; shift ;;
    --repo) REPO_URL="$2"; shift 2 ;;
    --repo=*) REPO_URL="${1#*=}"; shift ;;
    --source-dir) SOURCE_DIR="$2"; shift 2 ;;
    --source-dir=*) SOURCE_DIR="${1#*=}"; shift ;;
    --purge) PURGE=1; shift ;;
    --menu) MENU_MODE=1; shift ;;
    --no-firewall) NO_FIREWALL=1; shift ;;
    --no-bbr) NO_BBR=1; shift ;;
    --include-downloads) INCLUDE_DOWNLOADS=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "未知参数：$1（--help 查看用法）" ;;
  esac
done

# ---------------------------------------------------------------- basics
need_root() {
  [ "$(id -u)" -eq 0 ] || die "请用 root 运行（sudo bash deploy/install.sh ...）"
}

# --dir 只影响这一处解析顺序：原来的变量在解析参数前就拼好了，
# 导致 `install.sh --dir /srv/offload` 会装到 /opt/offload（参数静默失效）。
resolve_paths() {
  CONFIG_PATH="${CONFIG_PATH:-$APP_DIR/config.toml}"
  DATA_DIR="${DATA_DIR:-$APP_DIR/data}"
  DOWNLOAD_DIR="${DOWNLOAD_DIR:-$APP_DIR/downloads}"
  PY_BIN="$APP_DIR/venv/bin/python"
}

# --repo：目标机上没有项目文件时的引导器。下载 install.sh 单文件、
# 或把仓库整个 scp 过去（但放错目录）时，脚本不在完整源码目录里
# （缺 offload/ 包），自己 git clone 到 SOURCE_DIR 后 exec 副本重跑。
# 本脚本靠 SRC_DIR/offload 是否存在判断"源码是否完整"。
fetch_repo() {
  [ -n "$REPO_URL" ] || return 0
  if [ -d "$SRC_DIR/offload" ]; then
    ok "本地源码完整（$SRC_DIR），跳过 --repo 拉取"
    return 0
  fi
  command -v git >/dev/null 2>&1 || apt_install git ca-certificates
  if [ -d "$SOURCE_DIR/.git" ]; then
    step "仓库已存在，更新"
    git -C "$SOURCE_DIR" fetch --quiet origin 2>/dev/null || true
    git -C "$SOURCE_DIR" reset --hard --quiet 2>/dev/null || true
  else
    step "拉取源码：$REPO_URL"
    mkdir -p "$(dirname "$SOURCE_DIR")"
    git clone --depth 1 --quiet "$REPO_URL" "$SOURCE_DIR" \
      || die "git clone $REPO_URL 失败（检查地址/网络/git 是否可用）"
  fi
  if [ ! -d "$SOURCE_DIR/offload" ]; then
    die "clone 成功但 $SOURCE_DIR 下没有 offload/ 包——仓库是不是取错了？"
  fi
  SRC_DIR="$SOURCE_DIR"
  say "  源码：$SRC_DIR"
  exec bash "$SRC_DIR/deploy/install.sh" "$@" --source-dir "$SOURCE_DIR"
}

detect_os() {
  [ -r /etc/os-release ] || die "无法识别系统（缺 /etc/os-release）"
  # shellcheck disable=SC1091
  . /etc/os-release
  OS_ID="${ID:-unknown}"
  OS_VER="${VERSION_ID:-unknown}"
  case "$OS_ID" in
    ubuntu|debian) ;;
    *) warn "未在此系统实测（${OS_ID} ${OS_VER}），继续尝试 Ubuntu/Debian 流程" ;;
  esac
  ARCH="$(uname -m)"
  ok "系统：${PRETTY_NAME:-$OS_ID $OS_VER} / ${ARCH}"
}

ensure_apt() {
  export DEBIAN_FRONTEND=noninteractive
  if ! command -v apt-get >/dev/null 2>&1; then
    die "只支持 apt 系统（Ubuntu/Debian）"
  fi
  apt-get update -qq || warn "apt-get update 失败（继续，可能用已有索引）"
}

apt_install() {
  local pkgs=("$@")
  apt-get install -y -qq --no-install-recommends "${pkgs[@]}" \
    || die "apt 安装失败：${pkgs[*]}"
}

# ---------------------------------------------------------------- BBR
# 为什么要在这里配：回传走 WebDAV/TCP，而本项目实测的线路（VPS→家里盒子，
# 疑似 CGNAT 路径）在 cubic 下 TCP 只有 225 Kbit/s，开 BBR 后升到 8.9 Mbps、
# 上传从 13KB/s 升到 ~1MB/s（80 倍）。不配 BBR，换机重建后速度会莫名其妙地
# 慢回几十 KB/s，而现象和"没资源/网盘慢"长得一模一样，很难定位。
#
# 三条都不能省：
#   1. 模块（tcp_bbr/sch_fq）必须先加载 —— 没加载时 `sysctl --system`
#      会以 "Invalid argument" 静默跳过 BBR，看起来像写进去了其实没生效
#   2. default_qdisc=fq 只对**新建**接口生效，已有的 wg0/ens18 要 tc qdisc replace
#   3. 写在 sysctl.d 里才能重启持久（临时 sysctl -w 重启即失效）
setup_bbr() {
  step "BBR 拥塞控制"
  if [ "${NO_BBR:-0}" = "1" ]; then
    warn "已跳过（--no-bbr）。回传走 TCP，不配 BBR 时慢链路可能只有几十 KB/s"
    return 0
  fi
  # 判断内核到底能不能用 BBR：不靠 modinfo（精简镜像常没装 kmod，会误判成"不支持"），
  # 直接试着加载模块，再看 /proc 里有没有注册进来。内建 BBR 的内核不加载模块也会出现。
  modprobe tcp_bbr 2>/dev/null || true
  modprobe sch_fq 2>/dev/null || true
  if ! grep -qw bbr /proc/sys/net/ipv4/tcp_available_congestion_control 2>/dev/null; then
    warn "当前内核没有可用的 BBR（$(uname -r)）：跳过。升内核后才能启用"
    return 0
  fi

  printf 'tcp_bbr\nsch_fq\n' > /etc/modules-load.d/bbr.conf

  cat > /etc/sysctl.d/99-bbr.conf <<'EOF'
# Offline_Download: 回传走 TCP，慢链路（CGNAT/跨网）必须靠 BBR
net.core.default_qdisc = fq
net.ipv4.tcp_congestion_control = bbr
EOF
  sysctl --system >/dev/null 2>&1 || warn "sysctl --system 有告警（BBR 可能未生效，见下方校验）"

  # 已有接口的 qdisc 不会跟着 default_qdisc 变：逐个替换，失败只警告
  local dev
  if command -v tc >/dev/null 2>&1; then
    for dev in $(ls /sys/class/net 2>/dev/null); do
      # 显式 if 而不是 `[ ... ] && continue`：后者在 set -e 下依赖
      # "&& 列表里非末尾命令失败不退出" 这条细则，写死更稳
      if [ "$dev" = "lo" ]; then
        continue
      fi
      tc qdisc replace dev "$dev" root fq 2>/dev/null || true
    done
  else
    warn "没找到 tc（iproute2）：已有接口的 qdisc 不会变成 fq，重启后才会生效"
  fi

  local cc qd
  cc="$(sysctl -n net.ipv4.tcp_congestion_control 2>/dev/null || true)"
  qd="$(sysctl -n net.core.default_qdisc 2>/dev/null || true)"
  if [ "$cc" = "bbr" ]; then
    ok "BBR 已启用（qdisc=${qd:-未知}）；已写入 /etc/sysctl.d/99-bbr.conf，重启持久"
  else
    warn "BBR 未生效（当前 ${cc:-未知}）：检查内核是否支持，或手动 sysctl -w net.ipv4.tcp_congestion_control=bbr 看报错"
  fi
}

# ---------------------------------------------------------------- firewall
# 只放行 BT 监听端口（TCP+UDP）。WebUI 端口（QB_PORT）永远只监听 127.0.0.1，不放行。
#
# 为什么必须固定端口 + 放行：
#   qB 默认端口每次重启可能变化，安全组规则追不上；端口不可达时 qB 显示
#   `connection_status: firewalled`，别的做种者连不进来，冷门种子会长期 0 速度。
# 为什么不能只靠本机防火墙：
#   云厂商（阿里云/腾讯云/AWS 等）默认在**安全组**拦入站，本机 ufw/firewalld 全放行
#   也没用。所以这里能自动做的都做，剩下一定打印清楚要去控制台点哪一项。
nf_exists() { command -v "$1" >/dev/null 2>&1; }

allow_port_ufw() {
  local port="$1"
  nf_exists ufw || return 1
  # status 输出为 inactive 时不要强行 enable（会把用户其它规则一起改成拦截）
  if ! ufw status 2>/dev/null | head -1 | grep -qi "active"; then
    return 1
  fi
  ufw allow "${port}/tcp" >/dev/null 2>&1 && ufw allow "${port}/udp" >/dev/null 2>&1
}

allow_port_firewalld() {
  local port="$1"
  nf_exists firewall-cmd || return 1
  [ "$(firewall-cmd --state 2>/dev/null)" = "running" ] || return 1
  firewall-cmd --permanent --add-port="${port}/tcp" >/dev/null 2>&1
  firewall-cmd --permanent --add-port="${port}/udp" >/dev/null 2>&1
  firewall-cmd --reload >/dev/null 2>&1
}

iptables_blocks_inbound() {
  nf_exists iptables || return 1
  # 默认策略是 DROP 且没有放行过该端口 → 入站会被本机拦掉
  local policy
  policy="$(iptables -S INPUT 2>/dev/null | head -1 || true)"
  case "$policy" in
    *"-P INPUT ACCEPT"*) return 1 ;;
  esac
  return 0
}

public_ip_hint() {
  local ip=""
  command -v curl >/dev/null 2>&1 || return 0
  ip="$(curl -fsS --max-time 6 https://api.ipify.org 2>/dev/null \
        || curl -fsS --max-time 6 http://100.64.0.1 2>/dev/null || true)"
  printf '%s' "$ip"
}

allow_bt_ports() {
  local port="$BT_PORT"
  step "防火墙 / 端口"
  if [ "${NO_FIREWALL}" = "1" ]; then
    warn "已跳过本机防火墙配置（--no-firewall）。仍需在云厂商安全组放行 ${port}/tcp+udp"
    return 0
  fi
  case "$port" in
    ''|*[!0-9]*) die "--bt-port 非法：$port（应为 1024..65535）" ;;
  esac
  if [ "$port" -lt 1024 ] || [ "$port" -gt 65535 ]; then
    die "--bt-port 超出范围：$port（应为 1024..65535）"
  fi

  local done_any=0
  if allow_port_ufw "$port"; then
    ok "ufw 已放行 ${port}/tcp + ${port}/udp"
    done_any=1
  elif allow_port_firewalld "$port"; then
    ok "firewalld 已放行 ${port}/tcp + ${port}/udp"
    done_any=1
  fi
  if [ "$done_any" -eq 0 ]; then
    if iptables_blocks_inbound; then
      warn "本机 iptables 默认拦截入站，但没有可自动管理的防火墙（ufw/firewalld）"
      say "  手动放行：iptables -I INPUT -p tcp --dport ${port} -j ACCEPT"
      say "            iptables -I INPUT -p udp --dport ${port} -j ACCEPT"
    else
      ok "本机没有活动的 ufw/firewalld，入站不受本机拦截"
    fi
  fi

  say "  BT 监听端口固定为 ${port}（policy.qb_listen_port，已写入配置）"
  local pub
  pub="$(public_ip_hint)"
  warn "还必须到云厂商控制台放行（本机脚本无法操作安全组）："
  say "  安全组 / 网络 ACL 入方向放行  TCP:${port} + UDP:${port}"
  [ -n "$pub" ] && say "  本机公网 IP：${pub}（在安全组规则里指向这个 IP 或 0.0.0.0/0）"
  say "  放行后验证：$PY_BIN -m offload --config $CONFIG_PATH diagnose"
  say "  看到 connection_status: connected 才算生效（firewalled = 还没放通）"
}

# ---------------------------------------------------------------- user & dirs
ensure_user() {
  if id -u "$APP_NAME" >/dev/null 2>&1; then
    ok "用户 $APP_NAME 已存在"
  else
    useradd --system --create-home --home-dir "$QB_HOME" --shell /usr/sbin/nologin "$APP_NAME"
    ok "已创建系统用户 $APP_NAME（nologin，home=$QB_HOME）"
  fi
}

ensure_dirs() {
  mkdir -p "$APP_DIR" "$DATA_DIR" "$DOWNLOAD_DIR" "$APP_DIR/torrents"
  chown -R "$APP_NAME:$APP_NAME" "$APP_DIR"
  chmod 750 "$APP_DIR"
  chmod 750 "$DATA_DIR" "$DOWNLOAD_DIR" "$APP_DIR/torrents"
  # qB 的 unit 里有 ProtectHome=read-only + ReadWritePaths=$QB_HOME/.config $QB_HOME/.local：
  # systemd 建立 mount namespace 时这些"打洞"路径**必须已存在**，否则直接
  # status=226/NAMESPACE 起不来（无限重启）。.config 由 write_qb_config 建，.local 必须在这里建。
  mkdir -p "$QB_HOME/.local" "$QB_HOME/.config"
  chown -R "$APP_NAME:$APP_NAME" "$QB_HOME/.local" "$QB_HOME/.config"
  ok "目录：$APP_DIR（data/downloads/torrents 已就绪）"
}

copy_app() {
  # 只同步代码，避免覆盖 config/数据
  # requirements.txt 必须一起部署：pip_install 用 -r 读它，是唯一的依赖来源
  local items=(offload deploy README.md PROJECT_NOTES.md PLAN.md AGENTS.md requirements.txt)
  for item in "${items[@]}"; do
    [ -e "$SRC_DIR/$item" ] || continue
    if [ "$item" = "deploy" ]; then
      mkdir -p "$APP_DIR/deploy"
      cp -rf "$SRC_DIR/deploy/." "$APP_DIR/deploy/"
    elif [ "$item" = "offload" ]; then
      mkdir -p "$APP_DIR/offload"
      cp -rf "$SRC_DIR/offload/." "$APP_DIR/offload/"
      rm -rf "$APP_DIR/offload/__pycache__"
    else
      cp -f "$SRC_DIR/$item" "$APP_DIR/$item"
    fi
  done
  if [ -d "$SRC_DIR/vendor" ]; then
    cp -rf "$SRC_DIR/vendor" "$APP_DIR/vendor"
  fi
  chown -R "$APP_NAME:$APP_NAME" "$APP_DIR/offload" "$APP_DIR/deploy" 2>/dev/null || true
  ok "代码已同步到 $APP_DIR"
}

# ---------------------------------------------------------------- python deps
ensure_python() {
  if ! command -v python3 >/dev/null 2>&1; then
    apt_install python3 python3-venv python3-pip
  fi
  # 3.10 没有 tomllib，需要 tomli；3.11+ 自带
  local ver major minor
  ver="$(python3 -c 'import sys;print("%d.%d" % sys.version_info[:2])')"
  major="${ver%.*}"; minor="${ver#*.}"
  if [ "$major" -lt 3 ] || { [ "$major" -eq 3 ] && [ "$minor" -lt 10 ]; }; then
    die "需要 Python 3.10+（当前 $(python3 -V 2>&1)）"
  fi
  ok "Python：$(python3 -V 2>&1)"

  if [ ! -x "$PY_BIN" ]; then
    python3 -m venv "$APP_DIR/venv" || {
      apt_install python3-venv
      python3 -m venv "$APP_DIR/venv"
    }
    ok "已创建 venv：$APP_DIR/venv"
  fi
  chown -R "$APP_NAME:$APP_NAME" "$APP_DIR/venv"
}

pip_install() {
  # 依赖只有一份来源：源码里的 requirements.txt（copy_app 已同步到 APP_DIR）。
  # 以前这里硬编码三个包，和 requirements.txt 的约束会悄悄漂移（aiohttp 少了 <4）。
  local reqs="$APP_DIR/requirements.txt"
  [ -f "$reqs" ] || die "缺少 $reqs：请从完整源码目录运行安装脚本"
  local pip="$APP_DIR/venv/bin/pip"
  if [ -d "$APP_DIR/vendor" ] && ls "$APP_DIR"/vendor/*.whl >/dev/null 2>&1; then
    say "  使用离线 wheels：$APP_DIR/vendor"
    "$pip" install -q --no-index --find-links "$APP_DIR/vendor" -r "$reqs" \
      && { ok "依赖安装完成（vendor）"; return; }
    warn "vendor 安装失败，回退在线安装"
  fi
  local mirrors=("${PIP_INDEX_URL:-}" "https://pypi.tuna.tsinghua.edu.cn/simple" "https://mirrors.aliyun.com/pypi/simple" "https://pypi.org/simple")
  local m
  for m in "${mirrors[@]}"; do
    [ -n "$m" ] || continue
    say "  pip 源：$m"
    if "$pip" install -q --upgrade pip >/dev/null 2>&1 && "$pip" install -q -i "$m" -r "$reqs"; then
      # 锁死实际版本，便于复现
      "$pip" freeze >"$APP_DIR/requirements.lock" 2>/dev/null || true
      ok "依赖安装完成（$m）"
      return
    fi
  done
  die "依赖安装失败（所有镜像都不通）。可在有网机器 pip download 到 vendor/ 后重跑。"
}

# ---------------------------------------------------------------- qbittorrent
qb_version() {
  "$QB_BIN" --version 2>/dev/null | head -1 || true
}

# 静态版 qbittorrent-nox：从 userdocs/qbittorrent-nox-static 的 release 里按架构取资产
# 该项目的资产命名固定为 <arch>-qbittorrent-nox，且提供 .../releases/latest/download/ 固定入口，
# 不必依赖 GitHub API（API 有未认证限流，安装机上经常 403）。
install_qb_static() {
  local arch url tmp
  case "$(uname -m)" in
    x86_64|amd64)   arch="x86_64" ;;
    aarch64|arm64)  arch="aarch64" ;;
    armv7l|armv7)   arch="armv7" ;;
    armv6l|armhf)   arch="armhf" ;;
    *) die "静态 qB 不支持的架构：$(uname -m)（请用 --qb-source=manual 手动安装）" ;;
  esac
  url="https://github.com/userdocs/qbittorrent-nox-static/releases/latest/download/${arch}-qbittorrent-nox"
  say "  下载静态包（${arch}）：$url"
  tmp="$(mktemp)"
  if ! curl -fL --retry 3 --retry-delay 2 --connect-timeout 15 -o "$tmp" "$url"; then
    rm -f "$tmp"
    warn "静态包下载失败（网络/GitHub 不可达）。可手动放置："
    say "  https://github.com/userdocs/qbittorrent-nox-static/releases"
    say "  选 ${arch}-qbittorrent-nox → /usr/bin/qbittorrent-nox（chmod 755）后重跑"
    return 1
  fi
  install -m 755 "$tmp" "$QB_BIN"
  rm -f "$tmp"
  if "$QB_BIN" --version >/dev/null 2>&1; then
    ok "静态 qBittorrent 已安装：$(qb_version)"
  else
    warn "下载的文件无法执行（架构不匹配或缺少运行库），请手动安装"
    return 1
  fi
}

install_qb() {
  if [ -x "$QB_BIN" ]; then
    ok "qBittorrent 已安装：$(qb_version)"
    return
  fi
  case "$QB_SOURCE" in
    apt)
      apt_install qbittorrent-nox || warn "apt 安装 qbittorrent-nox 失败，尝试静态版本"
      ;;
    static)
      install_qb_static || warn "静态安装失败，回退 apt"
      ;;
    manual) ;;
    *) die "--qb-source 只能是 apt|static|manual" ;;
  esac
  if [ ! -x "$QB_BIN" ] && [ "$QB_SOURCE" != "manual" ]; then
    # apt 没装上 / 静态也失败 → 最后再试一次 apt（可能只是索引过期）
    apt_install qbittorrent-nox || true
  fi
  if [ ! -x "$QB_BIN" ]; then
    warn "未找到 $QB_BIN，需要手动安装静态 qbittorrent-nox"
    say "  下载：https://github.com/userdocs/qbittorrent-nox-static/releases"
    say "  放到 /usr/bin/qbittorrent-nox 并 chmod 755，然后重跑本脚本"
    say "  （arm64 机器请确认下载的是 aarch64 架构的包）"
    die "qBittorrent 安装未完成"
  fi
  ok "qBittorrent：$(qb_version)"
}

write_qb_config() {
  local qb_cfg_dir="$QB_HOME/.config/qBittorrent"
  local qb_cfg="$qb_cfg_dir/qBittorrent.conf"
  mkdir -p "$qb_cfg_dir"
  if [ -f "$qb_cfg" ]; then
    ok "qBittorrent.conf 已存在，保留原配置（只确保 WebUI 端口/绑定正确）"
    sed -i "s/^WebUI\\\\Port=.*/WebUI\\\\Port=${QB_PORT}/" "$qb_cfg" || true
  else
    cat >"$qb_cfg" <<EOF
[Application]
FileLogger\\Enabled=false

[LegalNotice]
Accepted=true

[Preferences]
WebUI\\Address=127.0.0.1
WebUI\\Port=${QB_PORT}
WebUI\\LocalHostAuth=false
WebUI\\CSRFProtection=false
WebUI\\AuthSubnetWhitelist=127.0.0.1/32
WebUI\\BanDuration=3600
WebUI\\ClickjackingProtection=true
WebUI\\UseUPnP=false
Downloads\\SavePath=${DOWNLOAD_DIR}
Downloads\\TempPath=${DOWNLOAD_DIR}/.tmp
Downloads\\TempPathEnabled=false
Downloads\\PreallocateAll=false
Downloads\\DiskCache=${OFFLOAD_DISK_CACHE:-128}

[BitTorrent]
# qB 4.x/5.x 的 BT 设置放在 [BitTorrent] 的 Session\\ 键下（老版本用 [Preferences]
# 里的 BitTorrent\\ 键；未知键会被忽略，所以下面两套都写，谁认谁生效）。
# 真正的权威值是程序启动时的 app/setPreferences（见 offload.__main__._qb_prefs），
# 这里只是保证"程序还没起来时 qB 也能正常监听/不限队列"。
Session\\Port=${BT_PORT}
Session\\DefaultSavePath=${DOWNLOAD_DIR}
Session\\TempPathEnabled=false
# 队列默认关闭：本项目自己用 policy.max_active_downloads 控制并发。
# 开着 qB 队列时超出的种子长期 queuedDL（永久 0 速度），最容易误判成"没资源"。
Session\\QueueingSystemEnabled=false
Session\\MaxActiveDownloads=10
Session\\MaxActiveTorrents=10
Session\\DHTEnabled=true
Session\\PeXEnabled=true
Session\\LSDEnabled=true
EOF
    ok "已生成 qBittorrent.conf（127.0.0.1:${QB_PORT}，免密回环，无 UPnP，队列关闭）"
  fi
  # BT 监听端口固定下来：随机端口没法配安全组规则，"放行一次永久有效"就做不到。
  # 用 python 处理反斜杠：qB 的键名里带一个字面反斜杠，sed 的多层转义极易写错。
  python3 - "$qb_cfg" "$BT_PORT" <<'PY'
import re, sys

path, port = sys.argv[1], sys.argv[2]
text = open(path, encoding="utf-8", errors="replace").read()
KEY = 'Session\\Port='          # 一个反斜杠：Session\Port=
line = KEY + port
pat = re.compile("^" + re.escape(KEY) + r".*$", re.M)
if pat.search(text):
    # 用函数做替换：替换串里的反斜杠不会被 re.sub 当成转义
    text = pat.sub(lambda _m: line, text)
elif re.search(r"^\[BitTorrent\]$", text, re.M):
    text = re.sub(r"^\[BitTorrent\]$", lambda _m: "[BitTorrent]\n" + line, text, count=1, flags=re.M)
else:
    text = text.rstrip("\n") + "\n\n[BitTorrent]\n" + line + "\n"
open(path, "w", encoding="utf-8").write(text)
PY
  ok "BT 监听端口：${BT_PORT}（TCP+UDP，配合下面的防火墙放行）"
  chown -R "$APP_NAME:$APP_NAME" "$QB_HOME/.config"
  chmod 700 "$qb_cfg_dir"; chmod 600 "$qb_cfg"
}

install_qb_unit() {
  local qb_home="$QB_HOME"
  # 再次确保打洞路径存在：ReadWritePaths 指向不存在的目录会让 unit 以
  # status=226/NAMESPACE 无限重启（journalctl 里是 "Failed to set up mount namespacing"）
  mkdir -p "$qb_home/.config" "$qb_home/.local" "$qb_home/.cache"
  chown -R "$APP_NAME:$APP_NAME" "$qb_home/.config" "$qb_home/.local" "$qb_home/.cache"
  cat >"/etc/systemd/system/$UNIT_QB" <<EOF
[Unit]
Description=qBittorrent-nox (offload backend)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=$APP_NAME
Group=$APP_NAME
Environment=HOME=$qb_home
WorkingDirectory=$qb_home
ExecStart=$QB_BIN --webui-port=$QB_PORT
Restart=on-failure
RestartSec=5
# 2GB 机器：限制 qB 别把内存吃满
MemoryMax=1024M
MemoryHigh=900M
Nice=5
LimitNOFILE=65535
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=full
ProtectHome=read-only
ReadWritePaths=$DOWNLOAD_DIR $qb_home/.config $qb_home/.local $qb_home/.cache

[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
  systemctl enable --now "$UNIT_QB" >/dev/null 2>&1 || warn "启动 $UNIT_QB 失败（稍后看 journalctl -u $UNIT_QB）"
  ok "systemd 单元：$UNIT_QB"
}

wait_qb() {
  local i
  for i in $(seq 1 60); do
    if curl -fsS --max-time 2 "http://127.0.0.1:${QB_PORT}/api/v2/app/version" >/dev/null 2>&1; then
      ok "qB WebUI 已就绪：$(curl -fsS "http://127.0.0.1:${QB_PORT}/api/v2/app/version")"
      return 0
    fi
    sleep 0.5
  done
  warn "qB WebUI 30s 内未就绪，稍后用 offload doctor 复查"
  return 1
}

# ---------------------------------------------------------------- config
gen_bind_code() {
  python3 - <<'PY'
import secrets
print(secrets.token_hex(8))
PY
}

ensure_config() {
  if [ -f "$CONFIG_PATH" ]; then
    ok "配置已存在，保留：$CONFIG_PATH（不会覆盖）"
    return
  fi
  [ -n "$CONFIG_PATH" ] || CONFIG_PATH="$APP_DIR/config.toml"
  mkdir -p "$(dirname "$CONFIG_PATH")"
  if [ -f "$SRC_DIR/deploy/config.toml.example" ]; then
    cp "$SRC_DIR/deploy/config.toml.example" "$CONFIG_PATH"
  else
    cp "$APP_DIR/deploy/config.toml.example" "$CONFIG_PATH"
  fi
  local code
  code="$(gen_bind_code)"
  sed -i "s|^bind_code = .*|bind_code = \"$code\"|" "$CONFIG_PATH"
  sed -i "s|^save_path = .*|save_path = \"$DOWNLOAD_DIR\"|" "$CONFIG_PATH"
  sed -i "s|^data_dir = .*|data_dir = \"$DATA_DIR\"|" "$CONFIG_PATH"
  sed -i "s|^url = \"http://127.0.0.1:8080\"|url = \"http://127.0.0.1:${QB_PORT}\"|" "$CONFIG_PATH"
  # BT 端口写进配置：程序启动时会把 policy.qb_listen_port 下发给 qB（幂等），
  # 这样 qB.conf 与程序配置永远是同一个值
  sed -i "s|^qb_listen_port = .*|qb_listen_port = ${BT_PORT}|" "$CONFIG_PATH"
  chown "$APP_NAME:$APP_NAME" "$CONFIG_PATH"
  chmod 600 "$CONFIG_PATH"

  say ""
  warn "请把下面这些值填进 $CONFIG_PATH（chmod 600，程序不会改写它）："
  say "  [telegram] token        ← @BotFather 获取"
  say "  [webdav]   base_url / username / password"
  say "  绑定口令（已随机生成，发给 bot 用 /bind 这个值）："
  printf '    %s%s%s\n' "$GRN" "$code" "$RST"
  say ""
  if [ ! -t 0 ]; then
    warn "非交互环境：跳过编辑提示，填好后执行 'systemctl restart offload'"
  fi
}

# ---------------------------------------------------------------- service
install_bot_unit() {
  cat >"/etc/systemd/system/$UNIT_BOT" <<EOF
[Unit]
Description=offload bot (magnet -> WebDAV -> Telegram)
After=network-online.target $UNIT_QB
Wants=network-online.target
Requires=$UNIT_QB

[Service]
Type=simple
User=$APP_NAME
Group=$APP_NAME
WorkingDirectory=$APP_DIR
Environment=PYTHONUNBUFFERED=1
Environment=PYTHONDONTWRITEBYTECODE=1
ExecStart=$PY_BIN -m offload run --config $CONFIG_PATH
Restart=on-failure
RestartSec=10
# 4 = 被另一台机器接管 / 已被接管后拒绝启动：不要再自动拉起来，
# 否则两台 VPS 会来回抢同一个 bot token（每次抢都把对方踢掉）。
RestartPreventExitStatus=4
# 2GB 机器：防失控上限（不是配额）
MemoryMax=512M
MemoryHigh=400M
Nice=5
LimitNOFILE=65535
# 加固
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=$APP_DIR
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectControlGroups=true
RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX
SystemCallFilter=@system-service
SystemCallErrorNumber=EPERM
StandardOutput=journal
StandardError=journal
SyslogIdentifier=offload

[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
  systemctl enable "$UNIT_BOT" >/dev/null 2>&1 || warn "enable $UNIT_BOT 失败"
  ok "systemd 单元：$UNIT_BOT"
}

install_cli_wrapper() {
  # `python -m offload` 靠 CWD 找包（项目没有 pip 安装）。systemd 靠
  # WorkingDirectory=/opt/offload 才能跑；人手动在别的目录跑就会
  # "No module named offload"。这里装一个包装脚本，任意目录都能用。
  local wrapper="/usr/local/bin/offload"
  mkdir -p /usr/local/bin
  cat >"$wrapper" <<EOF
#!/usr/bin/env bash
# 由 Offline_Download 的 install.sh 生成：任意目录都能用 offload 命令
set -euo pipefail
cd "$APP_DIR"
exec "$PY_BIN" -m offload "\$@"
EOF
  chmod 755 "$wrapper"
  ok "命令行入口：offload（$wrapper）"
}

smoke_test() {
  step "自检"
  set +e
  local rc=0
  if [ "${SMOKE_MAGNET:-1}" = "1" ]; then
    ( cd "$APP_DIR" && "$PY_BIN" -m offload --config "$CONFIG_PATH" doctor --magnet )
  else
    ( cd "$APP_DIR" && "$PY_BIN" -m offload --config "$CONFIG_PATH" doctor )
  fi
  rc=$?
  set -e
  # root 建的 .selftest 目录要清掉（qB 以 offload 用户写入，不该留 root 痕迹）
  rm -rf "$DOWNLOAD_DIR/.selftest"
  # 自检失败绝不能中断安装：首次安装时 token 还没填，doctor 必然返回 2
  # （配置错误），但代码/依赖/unit 都已就绪。
  if [ "$rc" -eq 2 ]; then
    SMOKE_SKIP_START=1
    warn "配置还没填完（telegram.token / webdav 等），本次跳过真实下载自检"
    warn "填好 $CONFIG_PATH 后运行：systemctl restart offload"
    warn "再自检：$PY_BIN -m offload --config $CONFIG_PATH doctor --magnet"
  elif [ "$rc" -ne 0 ]; then
    warn "自检未通过（见上方输出）：服务仍会启动，修好配置/网络后重跑 doctor --magnet"
  fi
  return 0
}

restart_bot() {
  if systemctl is-enabled --quiet "$UNIT_BOT" 2>/dev/null; then
    systemctl restart "$UNIT_BOT" && ok "服务已重启：$UNIT_BOT" || warn "重启失败，看 journalctl -u $UNIT_BOT -n 50"
  fi
}

# ---------------------------------------------------------------- backup / restore
do_backup() {
  local out="${1:-$APP_DIR/backup-$(date +%Y%m%d-%H%M%S).tar.gz}"
  step "备份"
  # 备份逻辑只保留一份：deploy/backup.sh（copy_app 已把它同步到 APP_DIR）。
  # 用环境变量把当前安装路径传进去，避免两处实现悄悄漂移。
  local extra=()
  [ "$INCLUDE_DOWNLOADS" -eq 1 ] && extra+=(--include-downloads)
  OFFLOAD_INSTALL_DIR="$APP_DIR" \
  OFFLOAD_CONFIG="$CONFIG_PATH" \
  OFFLOAD_DATA_DIR="$DATA_DIR" \
  OFFLOAD_QB_HOME="$QB_HOME" \
    bash "$APP_DIR/deploy/backup.sh" ${extra[@]+"${extra[@]}"} "$out" \
    || die "备份失败"
  ok "备份：$out"
}

do_restore() {
  local file="$1"
  [ -f "$file" ] || die "备份文件不存在：$file"
  step "恢复"
  local tmp
  tmp="$(mktemp -d)"
  tar -xzf "$file" -C "$tmp"
  [ -d "$tmp/offload" ] || die "备份包结构不对（缺 offload/ 目录）"
  systemctl stop "$UNIT_BOT" 2>/dev/null || true
  if [ -f "$tmp/offload/config.toml" ]; then
    cp -f "$tmp/offload/config.toml" "$CONFIG_PATH"
    chown "$APP_NAME:$APP_NAME" "$CONFIG_PATH"; chmod 600 "$CONFIG_PATH"
  fi
  mkdir -p "$DATA_DIR"
  if [ -f "$tmp/offload/data/offload.db" ]; then
    rm -f "$DATA_DIR"/offload.db-wal "$DATA_DIR"/offload.db-shm
    cp -f "$tmp/offload/data/offload.db" "$DATA_DIR/offload.db"
    chown "$APP_NAME:$APP_NAME" "$DATA_DIR/offload.db"
  fi
  if [ -d "$tmp/offload/downloads" ]; then
    cp -a "$tmp/offload/downloads/." "$DOWNLOAD_DIR/"
    chown -R "$APP_NAME:$APP_NAME" "$DOWNLOAD_DIR"
  fi
  if [ -d "$tmp/offload/qBittorrent/BT_backup" ]; then
    mkdir -p "$QB_HOME/.config/qBittorrent"
    cp -a "$tmp/offload/qBittorrent/BT_backup" "$QB_HOME/.config/qBittorrent/"
    chown -R "$APP_NAME:$APP_NAME" "$QB_HOME/.config/qBittorrent/BT_backup"
  fi
  rm -rf "$tmp"
  ok "恢复完成。注意：旧机器必须先停掉（同一 token 双跑会抢 Telegram 更新）"
}

# ---------------------------------------------------------------- uninstall
do_uninstall() {
  step "卸载"
  if [ "$PURGE" -ne 1 ]; then
    say "这会停止并禁用服务，保留 $APP_DIR（含配置/数据）。"
    say "彻底删除请加 --purge（会删 $APP_DIR 与用户，需再次确认）。"
  fi
  systemctl stop "$UNIT_BOT" "$UNIT_QB" 2>/dev/null || true
  systemctl disable "$UNIT_BOT" "$UNIT_QB" 2>/dev/null || true
  rm -f "/etc/systemd/system/$UNIT_BOT" "/etc/systemd/system/$UNIT_QB"
  systemctl daemon-reload
  if [ "$PURGE" -eq 1 ]; then
    read -r -p "输入 ${APP_NAME} 确认彻底删除（不可恢复）： " ans || true
    if [ "$ans" = "$APP_NAME" ]; then
      rm -rf "$APP_DIR" "$QB_HOME/.config/qBittorrent"
      userdel -r "$APP_NAME" 2>/dev/null || true
      ok "已彻底卸载"
    else
      die "确认不匹配，已取消删除"
    fi
  else
    ok "服务已移除，数据保留在 $APP_DIR"
  fi
}

# ---------------------------------------------------------------- menu
menu() {
  while true; do
    printf '\n%s离线下载（%s）管理菜单%s\n' "$CYA" "$APP_DIR" "$RST"
    printf '  1) 查看状态\n  2) 重装/升级（重跑安装，不覆盖配置）\n  3) 重启服务\n'
    printf '  4) 备份（config + DB）\n  5) 查看日志（最近 60 行）\n  6) 卸载（保留数据）\n'
    printf '  7) 检查/启用 BBR（上传慢时先看这个）\n  0) 退出\n'
    read -r -p "选择 [0-7]: " choice || exit 0
    case "$choice" in
      1) systemctl --no-pager status "$UNIT_BOT" "$UNIT_QB" | head -40 ;;
      2) main_install ;;
      3) systemctl restart "$UNIT_BOT"; echo "已重启" ;;
      4) do_backup ;;
      5) journalctl -u "$UNIT_BOT" -n 60 --no-pager ;;
      6) do_uninstall; exit 0 ;;
      7) setup_bbr ;;
      0|"") exit 0 ;;
      *) warn "无效选择" ;;
    esac
  done
}

# ---------------------------------------------------------------- main
main_install() {
  need_root
  resolve_paths
  # --repo 引导：本地没有完整源码 → 拉取后 exec 副本；有源码则跳过
  fetch_repo "$@"
  step "环境检查"
  detect_os

  step "系统依赖"
  ensure_apt
  local p
  local missing=()
  for p in python3 curl sqlite3 tar tc; do
    command -v "$p" >/dev/null 2>&1 || missing+=("$p")
  done
  if [ ${#missing[@]} -ne 0 ] || [ ! -x "$(command -v python3)" ]; then
    apt_install python3 python3-venv python3-pip curl ca-certificates sqlite3 tar iproute2
    ok "系统依赖已安装"
  else
    # venv 模块可能单独缺失（Debian 精简镜像常见）
    python3 -c 'import venv' >/dev/null 2>&1 || apt_install python3-venv
    ok "系统依赖已就绪"
  fi

  # 时钟同步（偏差会破坏 TLS 校验）
  if command -v timedatectl >/dev/null 2>&1; then
    systemctl enable --now systemd-timesyncd >/dev/null 2>&1 || true
  fi

  # 回传走 TCP：慢链路没有 BBR 会掉到几十 KB/s，装完必须顺手配好（幂等）
  setup_bbr

  step "用户与目录"
  ensure_user
  ensure_dirs

  step "代码"
  copy_app

  step "Python 依赖"
  ensure_python
  pip_install

  step "qBittorrent"
  install_qb
  write_qb_config
  install_qb_unit
  wait_qb || true

  # 放行 BT 端口：qB 已经起来、端口也固定了，才谈得上"放行后立刻生效"
  allow_bt_ports

  step "配置"
  ensure_config

  step "Bot 服务"
  install_bot_unit
  install_cli_wrapper

  if [ -n "$RESTORE_FILE" ]; then
    do_restore "$RESTORE_FILE"
  fi

  smoke_test
  if [ "$SMOKE_SKIP_START" -eq 1 ]; then
    warn "配置未填完：服务先不启动（避免每 10s 重启一次的空转）"
  else
    restart_bot
  fi

  printf '\n%s安装完成%s\n' "$GRN" "$RST"
  say "  服务：systemctl status offload offload-qbt"
  say "  日志：journalctl -u offload -f"
  say "  自检：$PY_BIN -m offload --config $CONFIG_PATH doctor --magnet"
  say "  速度排查：$PY_BIN -m offload --config $CONFIG_PATH diagnose"
  say "  端口：BT ${BT_PORT}（TCP+UDP）已尝试在本机放行；云厂商安全组需手动放行同一端口"
  say "  BBR：$(sysctl -n net.ipv4.tcp_congestion_control 2>/dev/null || echo '未知')（回传走 TCP，慢链路必须开）"
  say "  重跑本脚本可进入管理菜单"
  if [ -n "$REPO_URL" ]; then
    say "  本次由 git 仓库引导安装，源码在 $SRC_DIR（改代码后重跑本脚本同步）"
  fi
}

case "${INSTALL_ONLY:-0}" in
  1) main_install ;;
  *)
    if [ "$MENU_MODE" -eq 1 ]; then
      need_root
      resolve_paths
      fetch_repo "$@"
      if [ -f "/etc/systemd/system/$UNIT_BOT" ]; then menu; else main_install; fi
    else
      main_install
    fi
    ;;
esac
