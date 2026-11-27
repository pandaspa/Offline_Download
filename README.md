# Offline_Download

**Telegram 磁力下载机器人：qBittorrent 离线下片 → 原样上传到你的 WebDAV 网盘 → 校验后自动清理本地。一条命令即可在新 VPS 上重建。**

[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-blue)](./requirements.txt)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)
[![Tests](https://img.shields.io/badge/tests-237%20passed-brightgreen)](./tests)

---

## 这是什么？

一个跑在云 VPS 上的**单用户离线下载系统**，全程用 Telegram bot 操作：

```
你发一条磁力 → qBittorrent 下载 → 原样上传到你指定的 WebDAV 网盘 → 校验大小一致 → 删除本地文件 → Telegram 通知你完成
```

核心设计目标是**可迁移**：下载机器经常换，新机器几分钟内一条命令就能重建，任务历史、未完成的下载都能接着跑。

### 为什么做它

- 主流 TG 下载 bot（mirror-leech 系列）都绑 GDrive / Telegram 频道 / MangoDB+Docker，而你手上的网盘只给了 **WebDAV 接口**；
- 需要**换机几分钟重建**——尽量少依赖、单文件配置、原生 systemd；
- 小众网盘配 rclone 太绕，**直连原生 WebDAV** 最简单。

---

## 特性

| 能力 | 说明 |
|---|---|
| 🧲 **磁力离线下载** | 直接发磁力链接、`.torrent` 文件，或指向 `.torrent` 的直链 |
| ☁️ **WebDAV 原样上传** | 不打包不分卷；流式 PUT 内存占用恒定；上传后逐个 `PROPFIND` 终验大小，验证通过才删本地 |
| 📱 **纯按钮控制台** | 只保留 `/bind /menu /start /help` 四个命令，其余全部是 `/menu` 里的按钮：VPS 状态 / 下载任务 / 云盘上传进度 / 种子健康体检 |
| 🩺 **种子体检** | 只读本机 qB，九种结论（没资源 / 端口不通 / tracker 死了 / 元数据卡住…）告诉你该做什么——**不访问任何外部站点**，磁力里的私站 passkey 不会泄露 |
| 💾 **99% 卡住救急** | 最后几个分片全网没人做种时，可按按钮把**已下完的完整文件**保存上传，不烂在磁盘上 |
| ⏸️ **暂停 / 继续 / 重试 / 取消** | 全部按钮操作，取消时可选「保存已下内容」或「删除本地」 |
| 🔄 **崩溃恢复** | 重启自动对账：半截任务续传、已传文件跳过、qB 错位条目认领，不会整部片子重下 |
| 🖥️ **两台 VPS 互斥** | 同一个 bot token 只允许一台在跑：新机器在网盘上写租约自动接管，旧机器停机退出，不用手工干预 |
| 🔒 **日志脱敏** | 磁力原文 / bot token / WebDAV 凭据不会出现在日志与通知里 |
| 🚀 **一条命令重建** | `install.sh` 幂等安装 + `backup.sh` 迁移历史 + 原生 systemd，换机几分钟 |

### 测试

- `pytest`：**237 个单元/集成测试**（全 fake qB + fake WebDAV，无需真实环境）
- 端到端：**29 项断言全通过**
- `pyflakes` 静态检查无告警

---

## 快速开始

### 1. 准备

- 一台 **Ubuntu VPS**（2 核 2GB / 40-60GB 盘即可）
- 一个 **WebDAV** 网盘（任何支持 MKCOL/PUT/PROPFIND 的都可）
- 一个 **Telegram bot token**（[@BotFather](https://t.me/botfather) 获取）

### 2. 一条命令安装

**方式 A：从 Git 直接拉取（目标机不需要预先有项目文件）**

```bash
bash <(curl -fsSL https://raw.githubusercontent.com/pandaspa/Offline_Download/main/deploy/install.sh) \
  --repo https://github.com/pandaspa/Offline_Download.git
# 也可指定安装目录 / 端口：
bash <(curl -fsSL <install.sh 的 raw 链接>) \
  --repo https://github.com/pandaspa/Offline_Download.git \
  --config /root/offload/config.toml
```

脚本会自动 `git clone` 到 `/root/Offline_Download`（可用 `--source-dir` 覆盖）然后继续安装。

**方式 B：手动把项目传到服务器**

```bash
scp -r Offline_Download root@your-vps:/root/
ssh root@your-vps 'bash /root/Offline_Download/deploy/install.sh --config /root/Offline_Download/config.toml'
```

安装脚本自动完成：系统依赖 → qBittorrent → Python venv → systemd 服务 → 配置模板 → 自检。

### 3. 填配置

编辑 `/opt/offload/config.toml`（`chmod 600`），填三项：

```toml
[telegram]
token = "123456:ABC..."          # @BotFather 获取
bind_code = "..."                # 安装脚本自动生成，/bind 口令

[webdav]
base_url = "https://dav.example.com"   # 你的网盘
username = "..."
password = "..."

[policy]
qb_listen_port = 51413           # 固定端口，然后去云厂商安全组放行 TCP+UDP
```

然后：

```bash
offload doctor            # 自检：配置 / DB / qB / WebDAV / 磁盘
offload doctor --magnet   # 真实磁力下载 1MB 验证整条链路
systemctl restart offload
```

### 4. 使用

在 Telegram 里给 bot 发 `/bind <口令>` 绑定，然后：

- 直接发一条 **磁力链接** 或 `.torrent` 文件
- `/menu` 打开控制台：看进度、暂停/继续、取消、看种子健康状态
- 完成任务上传到网盘后，Telegram 会收到通知

---

## 项目结构

```
offload/
  __main__.py      CLI 入口（run / doctor / diagnose / probe / lease …）
  bot.py           命令解析（纯逻辑）+ 面板回调 + aiogram 适配器
  ui.py            交互式面板：文本 + 内联键盘（纯数据，可直接单测）
  worker.py        状态机：pending → downloading → uploading → done/failed/canceled
  qb.py            qBittorrent WebUI API（4.x / 5.x 双版本兼容）
  webdav.py        WebDAV 客户端（MKCOL / 流式 PUT / PROPFIND / 429 退避）
  uploader.py      扫描 → 上传 → 终验 → 落库 → 删本地
  torrent_check.py  种子健康体检（做种者 / 资源 / 该做什么）
  notify.py        通知文案 + 节流推送
  lease.py         跨机器租约（两台 VPS 互斥）
  selftest.py      真实磁力链路自检
  db.py            SQLite（WAL），任务状态唯一事实源
  config.py        TOML + 环境变量覆盖 + 校验（只读不写回）
  util.py          日志脱敏 / 格式化 / 安全删除
  lock.py          单实例 flock
deploy/            安装 / 备份 / 卸载 / 同步 + 两个只读排查工具
tests/             fake qB + fake WebDAV + pytest 套件 + 端到端
```

运行依赖只有 `aiogram` / `aiohttp`（Python 3.11+ 连 `tomli` 都不需要）。

---

## 文档

| 文档 | 内容 |
|---|---|
| [`README.md`](./README.md) | 本页：项目介绍 + 快速开始 |
| [`AGENTS.md`](./AGENTS.md) | 给开发者：架构分层、关键实现语义、改代码守则、qB 4.x/5.x 差异 |

更多使用细节见 AGENTS.md 与 `deploy/config.toml.example` 里的注释。

---

## 常见问题

**下载到 99% 卡住 / 最后一点没速度？**
最后几个分片全网没人做种时，qB 永远到不了 100%。进 `/menu` → 🩺 种子状态 看有没有源；确认是冷门种子后，可以在「下载任务」里选「取消并保存已下内容」，把已下完的完整文件传上云。

**两台 VPS 共用同一个 bot token？**
项目自带互斥：新机器在网盘上写租约自动接管，旧机器检测到后停掉本机种子并退出（exit 4），不需要手工干预。详见 AGENTS.md。

**VPS 只有下载需求，不需要上传？**
配置 `policy.upload_enabled = false` 即关闭整条上传链路，下载完成直接结束、本地文件保留。

---

## 许可证

[MIT](./LICENSE) © 2026 Offline_Download 贡献者

> **免责声明**：本项目用于备份和依法允许的离线下载场景。请遵守你所在地区与资源来源的相关法律与版权规定，不要用于下载受版权保护但你没有权利获取的内容。
