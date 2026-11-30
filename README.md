# Offline_Download

磁力离线下载系统：Telegram 发磁力 → qBittorrent 下载 → 上传到 WebDAV 网盘 → 校验后删本地。核心诉求是**换机几分钟重建**。

- Python 3.10+，依赖只有 `aiogram` / `aiohttp` / `tomli`(3.10)
- 原生 systemd（`offload.service` + `offload-qbt.service`），不用 Docker
- 状态机：`pending → downloading → uploading → done`，异常 `failed`（保留本地）/ `canceled`

## 架构

```
Telegram ⇄ bot.py ─┐
                   ├─→ SQLite(WAL)  任务状态唯一事实源
worker.py ─────────┘
  ├─→ qb.py      → qBittorrent-nox (127.0.0.1:8080)
  └─→ webdav.py  → 你的网盘 (Basic auth, MKCOL/PUT/PROPFIND)
```

## 安装

```bash
# 已有源码目录
bash deploy/install.sh --config /root/Offline_Download/config.toml

# 目标机没有源码：直接从 git 拉取后安装
bash <(curl -fsSL https://raw.githubusercontent.com/pandaspa/Offline_Download/main/deploy/install.sh) \
  --repo https://github.com/pandaspa/Offline_Download.git
```

`install.sh` 会一并配置 BBR（回传走 TCP，慢链路不开会慢几十倍）；不想动网络参数加 `--no-bbr`。

## 常用命令

安装后 `/usr/local/bin/offload` 任意目录可用：

```bash
offload run --config /opt/offload/config.toml          # 启动（systemd 同款）
offload doctor --config /opt/offload/config.toml       # 自检：配置/DB/qB/WebDAV/磁盘/时钟/BBR
offload doctor --upload-mb 600 ...                     # 加传 600MB 探针，查服务端体积/临时目录限制
offload diagnose --config /opt/offload/config.toml     # 没速度排查：端口/队列/每个种子
offload lease --config /opt/offload/config.toml        # 看当前哪台机器持有跨机器租约
offload lease --clear ...                              # 解除本机"已被接管"封锁
```

## Telegram 控制台

发 `/menu` 打开按钮控制台，所有操作都在按钮里：

```
🖥 VPS 状态   ⬇️ 下载任务   ☁️ 云盘上传   🩺 种子状态
```

文本命令只有 `/bind` `/menu` `/start` `/help`；其余旧命令已移除。直接发磁力 / `.torrent` 文件 / 指向 `.torrent` 的直链即可提交任务（直链交给 qB 解析，不是通用 HTTP 下载器）。

> **单用户设计**：绑定口令是长期有效的共享密钥，所有已绑定会话看到同一份任务列表，不要外发。

## 两台 VPS 同时跑

同一个 bot token 只允许一台机器在跑。项目自带网盘租约互斥，**不用手工停旧机器**：

1. 新机器装好、填同一份 `config.toml`、`systemctl start offload`
2. 新机器在网盘写租约 `offload-cluster/instance.json` 接管 bot
3. 旧机器每 `[cluster] check_interval_sec`（默认 120s）复查，发现不是自己的 → 停本机种子 + 退出（exit 4，systemd 不会重拉）
4. 旧机器记下"已被接管"，之后重启直接拒绝启动；确认不要了执行 `offload lease --clear` 解除

克隆整机镜像（`/etc/machine-id` 相同）时，在配置里显式写 `[cluster] instance_id = "vps-a"` / `"vps-b"`。

## 迁移

```bash
scp -r Offline_Download root@new:/root/
ssh root@new 'bash /root/Offline_Download/deploy/install.sh --config /root/Offline_Download/config.toml'
# 保留历史：旧机 bash deploy/backup.sh → 新机 install.sh --restore backup.tar.gz
```

## 排查

| 现象 | 先做什么 |
|---|---|
| 没速度 | `offload diagnose`；`firewalled` → 放行 `policy.qb_listen_port` 的 TCP+UDP |
| 上传慢（几十 KB/s） | 查 `sysctl net.ipv4.tcp_congestion_control` 是否为 `bbr` |
| 上传 5xx / 大文件失败 | `offload doctor --upload-mb 600`；对端查 nginx `client_body_temp_path` / `client_max_body_size` / `error_log` |
| 机器人不回话 | `python deploy/bot_diag.py --config ...` |
| 网盘 PUT 失败 | `python deploy/dav_diag.py --base <url> --dir <dir>` |

## 只跑下载（关闭上传）

```toml
[policy]
upload_enabled = false   # 下载完成即 done，本地文件保留；[webdav] base_url 可留空
```

## 目录

```
offload/  __main__ config db qb webdav uploader worker torrent_check selftest bot ui notify lease util lock
deploy/   install.sh backup.sh uninstall.sh sync.sh dev-run.sh config.toml.example bot_diag.py dav_diag.py
tests/    fake_qb.py fake_webdav.py e2e.py + pytest 套件
```

## 开发

```bash
python -m pytest tests -q      # 单元/集成（fake qB + fake WebDAV）
python -m tests.e2e            # 端到端验收（全 fake）
python -m pyflakes offload tests
```

改完源码用 `bash deploy/dev-run.sh <cmd>` 直接用源码跑；`bash deploy/sync.sh --check` 同步到 `/opt/offload` 并重启 + 自检。

> `sync.sh` 只同步代码，不跑 `install.sh` 的系统级步骤（BBR/防火墙/qB 安装）；新机器必须走 `install.sh`。

更多实现细节见 `AGENTS.md`（改代码前必读）。

## 许可

[MIT](./LICENSE) © 2026 Offline_Download 贡献者

> **免责声明**：本项目用于备份和依法允许的离线下载场景。请遵守你所在地区与资源来源的相关法律与版权规定，不要用于下载受版权保护但你没有权利获取的内容。
