# AGENTS.md — 交接文档

> 面向任何接手改代码的 AI/人：10 分钟建立心智模型。面向人类的介绍在 README.md。

## 1. 一句话定位

云 VPS 上「Telegram 发磁力 → qBittorrent 下载 → 原样上传小众 WebDAV → 校验后删本地」，核心诉求是**换机几分钟重建**。

## 2. 分层与依赖方向

```
__main__.py（装配 + CLI）
   ├─ bot.py     ← 命令解析（纯函数，不依赖 aiogram）+ 面板回调 + AiogramRunner 适配器
   │    └─ ui.py        交互式面板：文本 + 内联键盘（纯数据，可直接单测）
   ├─ worker.py  ← 状态机：pending→downloading→(qB)→uploading→done/failed/canceled
   │    ├─ qb.py         qB WebUI API（4.x/5.x 双版本）
   │    ├─ torrent_check.py  种子体检（做种情况/有没有资源）→ 控制台「🩺 种子状态」与 diagnose 共用
   │    └─ uploader.py   → webdav.py
   ├─ notify.py  ← 文案 + 节流推送（发送函数由 __main__ 注入）
   └─ db.py      ← SQLite WAL，任务状态唯一事实源
config.py / util.py / lock.py 为基础层，不反向依赖业务模块。
lease.py      ← 跨机器租约（网盘上的 instance.json），只依赖 webdav.py
```

**硬规则**：bot/worker/uploader 里不出现 aiogram 类型；测试通过直接构造 `BotApp` / `Worker` 驱动。

## 3. 必须知道的实现语义

| 主题 | 规则 |
|---|---|
| 任务目录 | 每任务独立 `downloads/<6位短号>`（`worker.task_dir_for`）。qB 的 savepath 就是它，因此上传扫描不会串到别的任务 |
| 远端路径 | `remote_dir/<template>`，默认 `{date}_{name}`；可用占位符只有 `{date} {name} {code}`（写别的会在配置校验时报错）；逐段 `sanitize_component`（去控制字符/危险符号，200 字节截断加 hash 后缀） |
| 完成判定 | `progress≈1 && amount_left<=1 && state∈COMPLETED && state∉TRANSIENT`（不看 `is_completed`，U2） |
| 上传顺序 | 扫描 → (resume 时 PROPFIND 跳过已存在) → MKCOL → 流式 PUT 退避重试 → **终验 PROPFIND** → **先落库 verified** → 删本地 → done。顺序不可反 |
| 上传开关 | `policy.upload_enabled=false` 时整条上传链路不跑（`dav=None`）：下载完成即 done，本地保留。见 §8 |
| 空目录 | 目录空且历史记录全 verified → 直接 done（覆盖"删完未落库"窗口）；否则 failed |
| 失败 | 一律保留本地文件；面板「🔁 重试」重入 uploading，远端已传的自动跳过 |
| 崩溃恢复 | `db.recover_interrupted()` 保留 pending（重启后重新提交；qB 已有条目会被 `_adopt_existing` 认领）；`worker.reconcile()` 对账 qB 缺失/本地目录丢失 → 按 `on_missing_files` 重下或失败；qB 读不到时**跳过**对账（避免误判整批重下） |
| 重下 | `_redownload()` 先删 qB 旧条目再回 pending，并清空内部计时（否则死循环：认领已完成 → 空目录失败 → 再重下） |
| 磁力 hash | `qb.magnet_hash()` 把 base32/十六进制统一成 40 位小写十六进制；`qb.torrent_infohash()` 算 `.torrent` 的 info SHA-1。查 qB 一律用这两个函数 |
| 上传失败重试 | 判据只有 `webdav.is_transient_error()`：401/4xx 永久错误不重试，5xx/连接超时/`WebDAVStallError` 重试 |
| 写停滞看门狗 | `_FilePayload.write` 按 64KB 切片写、每片计 `idle_timeout_sec`（默认 300s）；超时抛 `WebDAVStallError`（可重试）。aiohttp 的超时只有 `sock_read`，管不到纯写的 PUT——没有它，隧道半死时任务会永远停在 uploading 且日志空白。**按切片而不是按整块计时**，否则慢链路（13KB/s）会被误杀 |
| 上传心跳 | `Uploader._heartbeat` 每 60s 打一行「上传中：x/y 百分比，速度/s，在途 N 个」。与看门狗分工：看门狗负责**掐断**死链，心跳负责**让人看见**还活着。没有它，慢链路传 20GB 时日志只有开头一行，"慢"和"挂死"分不清（2026-11-30 排查最费时间的地方） |
| 失败通知带进度 | `Uploader._failure_message`：失败通知第一行是「N/M 个文件已成功，仅剩 K 个未传（重试只补传这些）」。全部传完才失败（终验/清理阶段）时写「M 个文件都已传完」。一个都没传成（401/连接失败）时不加前缀，直接报错 |
| HTTP 错误文本 | `webdav._summarize_error_body` 优先取 `<title>`（nginx 整页 HTML 只截 200 字符会只剩 `<html><head><tit`）；`_status_hint` 给 5xx/413/403/409/423 附一句"下一步查什么"。5xx 一律先指向**服务端**，别让人在客户端反复调参 |
| 回传拥塞控制（BBR） | 回传是 TCP：跨网/CGNAT 在 `cubic` 下只有几十 KB/s，开 BBR 快几十倍（实测 13KB/s→1MB/s）。`deploy/install.sh` 的 `setup_bbr()` 幂等配置：`modules-load.d`（`tcp_bbr`/`sch_fq`）+ `sysctl.d`（`fq`/`bbr`）+ `modprobe` + `sysctl --system` + 每接口 `tc qdisc replace … fq`，最后校验。**模块必须先加载**，否则 `sysctl --system` 以 `Invalid argument` 静默跳过；`default_qdisc` 只影响新接口，已有 `wg0`/`ens18` 要单独换。**别用 `modinfo` 判内核支持**（精简镜像无 kmod 会误判）——`modprobe` 后查 `/proc/sys/net/ipv4/tcp_available_congestion_control`。`--no-bbr` 可跳过，管理菜单第 7 项可单独跑。拥塞控制只在发送端生效，对端盒子 4.4 内核不需要。`doctor` 的「拥塞控制（BBR）」段显示当前值 |
| 首次/重试上传 | `resume=` 看 `db.list_files()` 是否已有记录：首次上传不做逐文件 PROPFIND；重试（崩溃/面板「重试」）才比对远端大小做幂等跳过 |
| 日志脱敏 | `util.install_redaction()` 给根 handler 挂 `RedactingFilter`；所有通知文案再过 `util.redact()` |
| 种子体检 | `torrent_check.check()` 是唯一判定入口（控制台「🩺 种子状态」与 `diagnose` 共用）；只读本机 qB，不查外部站点 |
| 没速度三件套 | `connection_status=firewalled`（端口）→ `queueing_enabled`（队列，默认关）→ `dht_nodes=0`（UDP 出站）；判定顺序见 README |
| 单实例 | `lock.InstanceLock`（flock）。同 token 双跑会让 Telegram 抢更新 |
| 跨机器互斥 | 网盘上的 `offload-cluster/instance.json`（`lease.py`）：**最后写入者独占**，新机器接管，旧机器读到别人的租约就停 qB 种子 + exit 4；被接管过的机器重启直接拒绝启动，需 `offload lease --clear`。读租约失败 fail-open（不停服）；`upload_enabled=false` 时无共享点，只靠 Telegram 409 兜底 |
| 交互式面板 | `ui.py` 只产出文本+按钮（不依赖 aiogram）；`BotApp.callback()` 处理回调；暂停 = `paused=1` 不换 status；"保存已下载内容" = `upload_only:<id>` 清单 + 只传完整文件 |

## 4. qB 版本差异（U1）

- WebAPI < 2.11 → `/torrents/pause` + `/torrents/resume`，完成态 `pausedUP`
- WebAPI ≥ 2.11（qB 5.x）→ `/torrents/stop` + `/torrents/start`，完成态 `stoppedUP`
- `detect_features()` 自动探测；`stop()` / `start()` 遇 404 自动回退另一套并记住
- 完成判定只认 `progress≈1 && amount_left<=1 && state∈COMPLETED`：**99% 卡住**
  的种子永远进不了 uploading，这正是"停在当前进度上传"存在的原因（见 §10）

## 5. 测试

```bash
python -m pytest tests -q          # 单元/集成（fake qB + fake WebDAV）
python -m tests.e2e                # 端到端 29 项断言（全 fake，无需真实网盘）
python -m offload --config cfg doctor   # 真实环境自检（含 qB 连通性/队列）
python -m offload --config cfg doctor --upload-mb 600  # 另传一个 600MB 文件探针（查服务端临时目录/体积上限）
python -m offload --config cfg diagnose # 没速度排查（端口/队列/每个种子的做种情况）
python -m offload --config cfg probe    # 打印真实 qB 版本/偏好键（定 U1/U2 常量）
python -m pyflakes offload tests   # 静态检查（无未用导入/未定义名）
```

Windows 开发走 WSL：
```powershell
wsl -d Ubuntu-22.04 -- bash -lc 'cd /mnt/d/code/Offline_Download && python3 -m pytest tests -q'
```

## 6. 改代码守则

1. 新增/改依赖**只改 `requirements.txt`**：`deploy/install.sh` 的 `pip_install` 用
   `pip install -r "$APP_DIR/requirements.txt"` 读取它（vendor 离线与 pip 镜像两条路径都是），
   `copy_app` 会把它同步到安装目录；不要再在 install.sh 里硬编码包名/版本约束
2. 任何删除文件/目录的代码必须走 `util.safe_rmtree`（resolve 后必须在下载根之下）
3. 改状态机先看 `tests/test_worker_qb.py` 与 `tests/e2e.py`，两处都要过
4. 通知文案全部纯文本（不设 parse_mode）：磁力名含 `*_[]` 会导致 Markdown 解析报错
5. 数据库结构变更要升 `SCHEMA_VERSION` 并在 `DB._init_schema` 加迁移
6. 配置文件**只读不写回**（运行期状态一律进 DB）——这是"不丢注释/不丢 0600"的前提

## 7. 部署

```bash
# 方式一：脚本在完整源码目录里（clone/scp 过去）
bash deploy/install.sh --config /root/Offline_Download/config.toml

# 方式二：目标机没有项目文件，直接让脚本从 git 仓库拉（`--repo` 引导器）
#   --repo 只接管"源码不在本地"这一步：clone 到 /root/Offline_Download
#   （可 --source-dir 覆盖）后 exec 仓库副本的 install.sh 继续。
bash <(curl -fsSL <install.sh 的 raw 链接>) --repo https://github.com/<user>/<repo>.git
#   已有完整源码目录时 --repo 会被忽略（offload/ 存在即视为已就绪）

bash deploy/install.sh --menu      # 已安装 → 管理菜单
bash deploy/backup.sh              # config + DB 一致快照
bash deploy/backup.sh --include-downloads   # 另含 downloads/ 与 qB 种子
bash deploy/install.sh --restore backup.tar.gz
bash deploy/uninstall.sh [--purge]
```

`install.sh` 会顺手配 BBR（见 §3「回传拥塞控制」）；不想动网络参数加 `--no-bbr`。

## 8. 下一次开发从这里开始

**真机验收（M3）与 U1/U2 实测值均已完成并回填，项目处于稳定可用状态。**
剩下的开发事项只有 P2 可选项（大种子 >1500 文件的拒绝提示优化、超大单文件 2GB+ 的实测）
与 P3 未要求的功能扩展。改状态机前先看 `tests/test_worker_qb.py` 与 `tests/e2e.py`。

（历史开发逐轮记录在本地维护，不在本仓库。）

2026-11-10 第三轮优化已落地（`tests/test_round3.py`）：

- **infohash 归一化**：`qb.magnet_hash()` 现在把 base32 btih 转成 40 位十六进制（qB 只认十六进制）；
  `qb.torrent_infohash()` 从 `.torrent` 的 info 字典算 SHA-1，种子重复提交按它认领 qB 条目。
- **上传并发**：`policy.max_concurrent_uploads`（默认 1）限制同时上传的任务数；其余留在 uploading 排队。
  WebDAV 连接池上限按 `Config.webdav_connection_limit` 推导（别再写死 8，否则并发会被连接池串行化）。
- **错误分类**：`webdav.is_transient_error()` 是唯一的"能不能重试"判据。
  `WebDAVAuthError`(401) 与 `WebDAVPermanentError`(400/403/405/413/507) **一律不重试**；
  改 PUT 重试逻辑时走它，不要自己写 `except Exception`。
- **"☁️ 开始上传"通知**改由 `uploader.on_remote_ready` 触发（路径确定之后）；worker 的 `_upload_one` 不再发。
- **重下前必删 qB 旧条目**（`_redownload`），否则会被认领成已完成 → 空目录失败 → 死循环。
- **reconcile** 认"本地已空但文件全 verified"为 done，不再重下整部片。
- 日志降频：提交失败指数退避（不越过 300s 宽限期终点）、qB 轮询失败 30s→600s。

### 2026-11-11 新增：`policy.upload_enabled`（可只跑下载）

网盘侧不可写时先跑通下载用的开关（`tests/test_upload_disabled.py`）。**该模式真机未启用**：
2026-11-12 已用真实可写网盘完成全链路验收，这条只在换网盘前先验下载链路时用：

- **false** → `__main__._run` 不建 WebDAV 会话（`dav=None`），`validate()` 允许 `webdav.base_url` 为空；
  `Worker._finish_download` 下载完成直接 `done`（`error=""`）、**不删本地**、发 `download_only` 通知；
  `_run_uploading` / `reconcile` 把遗留的 `uploading` 收尾为 `done`；`bot._retry` 直接提示无需重传。
- 改这条路径时注意：`dav=None` 是合法状态，任何上传相关代码都要先看 `upload_enabled`，
  不要写 `self.dav.xxx`（会在下载专用模式下 AttributeError）。
- 下载专用模式下 `doctor` 的 WebDAV 段输出"已跳过"，时钟探测退回用 qB URL。

### 2026-11-11 新增：两个只读排查脚本（`deploy/`）

- `deploy/bot_diag.py`：机器人不回话时先跑。检查 token 格式 → systemd 状态 → 单实例锁/重复进程
  → `getMe`/`getWebhookInfo`/`getUpdates` → journalctl 关键词与「Bot 开始长轮询」→ 依赖导入。
  它**只读**，不会改配置或重启服务。
- `deploy/dav_diag.py`：网盘 PUT 失败时二分 14 种请求形态（UA / Content-Type / chunked /
  `Expect: 100-continue` / 扩展名 / 目录层级 / 1MB 体积）。`--keep` 保留探针文件便于在网页端核对。
- `bot.py` 的 `AiogramRunner` 现在把轮询异常**打日志并向上抛**（原来静默吞掉：服务 active 但机器人不回话）；
  文本/文档处理器各自 try/except，出错也会回一句"处理失败：…"，不再出现"发了没反应"。

**剩余未修**的只有下面几条：

- `bot._submit` 的 `http(s)/ftp` 直链依赖 qB 的 `torrents/add` 解析 URL（不是真正的 HTTP 下载器）；
  下载不了的站（需要 cookie/Referer）会表现为 qB 里长期 0 进度，需要人工干预。
- `install.sh --qb-source=static` 已能自动从 GitHub release 下载 `<arch>-qbittorrent-nox`，
  但完全没有外网时仍要手动放二进制。

### 2026-11-13 新增：跨机器互斥（两台 VPS 共用一个 bot token）

起因：用户问"再把项目在另一台 VPS 上也跑，机器人会分不清用哪台、会不会乱"。
答案是"会乱"（409 抢更新 → 同一条磁力被任意一台吃掉 → 两份任务/两份网盘目录），
所以加了主动仲裁，**不需要手工停旧机器**。

- **`offload/lease.py`**：网盘上的租约文件 `<cluster.lease_path>`（默认
  `offload-cluster/instance.json`，**完整远端路径**，不受 `webdav.remote_dir` 影响）。
  语义是**最后写入者独占**：新机器启动写自己的租约 → 接管；同时启动时
  `settle_sec` 后复查，输的抛 `LeaseConceded` 退出。
- 判据只是一行 `instance != 自己的`：**运行期只读不写**（心跳重写会把新机器的租约盖回去，
  最后写入者独占就反了）。
- **旧机器退出路径**：`watch()` 发现租约不是自己的 → `_stop_own_torrents()` 停掉本机
  qB 里 `qbittorrent.category` 的种子（qB 是独立 unit，不停就继续占带宽）→ 写
  `data/cluster.json` 的 defeated 标记 → `stop_event` → `_run` 返回 **4**。
  `deploy/install.sh` 的 unit 有 `RestartPreventExitStatus=4`，不会再被反复拉起。
  `_run` 开头的 `state.defeated` 检查让它重启也拒绝启动，直到 `offload lease --clear`。
- **fail-open**：读租约失败（网盘抖动）只降频 WARN，绝不停服；写失败才 abort。
- **`offload lease [--clear]`**：查看持有者；`--clear` 把网盘租约写成 `{}` 并清掉本机标记。
- **兜底**：`AiogramRunner(on_conflict=...)` + `bot._ConflictWatcher`（logging.Handler）
  连续两次 `ConflictError` 就停服。只在 `upload_enabled=false`（没有共享网盘）时真正兜底。
- `WebDAV.put_bytes()/fetch()` 是租约专用的小文件读写（走完整远端路径）；
  `TorrentInfo.category` 是从 `torrents/info` 新读的字段（接管时按分类挑种子）。
- 伪造测试注意：`tests/fake_webdav.py` 现在**存真实内容**（`contents`），普通 GET（无
  Range）返回它；Range GET 仍是单字节/忽略 Range 的模拟行为。
  ⚠ 改 fake GET 时别让 `ignore_range` 分支回完整大 body：客户端会等满 Content-Length 超时。
- 测试：`tests/test_lease.py`（17 条）。验证：pytest 236 passed、e2e 29/29、pyflakes 无告警。

### 2026-11-11 新增：种子体检 + 没速度排查（`torrent_check.py`）

现场问题是"磁力提交后 0 速度"，根因往往不在下载器而在**端口/队列/元数据通道**。改动：

- `offload/torrent_check.py`：只读本机 qB（`torrents/info` + `torrents/trackers` +
  `transfer/info`），产出九种结论（`ok / unreachable / no_source / tracker_dead /
  metadata / queued / completed / error / missing`）+ "下一步该做什么"。
  **不访问任何外部站点**：磁力可能带私站 passkey。
- `python -m offload diagnose [--json] [--hash <infohash|短号>]`：全局 → 队列/限速 →
  逐种子的排查顺序；与「🩺 种子状态」共用同一判定，不会两边结论打架。
- Bot：新增「🩺 种子状态」按钮（原 `/check <短号>` 已移除）；**提交后 30 秒自动体检一次并发消息**，之后只在
  0 速度时每 5 分钟复查、结论变化才再发（`worker._maybe_health`）。
- `policy.no_source_timeout_sec`（默认 900）：体检确认"全网 0 做种者"持续到点即判死，
  不必等 `stall_timeout_sec`（默认 24h）。**`queuedDL` / `metaDL` 不算无源**，不会误杀。
- `policy.tracker_autofix`（默认 true）：结论是 metadata/unreachable/tracker_dead/no_source
  时，一次性 `addTrackers` 补公共 tracker + `reannounce`（每任务只做一次）。
- `policy.qb_queueing`（默认 **false**）：qB 自带队列默认关闭 —— 开着时超出的种子长期
  `queuedDL`，和"没资源"完全一样。`_qb_prefs()` 同时下发 4.x/5.x 两套键名
  （`max_active_dl` 与 `max_active_downloads`，qB 对未知键静默忽略）+ `dht/pex/lsd/upnp`。
- `policy.qb_listen_port`（默认 0 = 不动）：固定端口后才能在安全组放行 TCP+UDP；
  `firewalled` 是"tracker 报告有人做种、本机 0 连接"的最常见原因。
- `PUBLIC_TRACKERS` 去掉了停运的 `demonii`，补了 `https://` 条目（纯 UDP 列表在
  UDP 出站被封的机器上等于没有 tracker）。
- `doctor` 的 qB 段新增连通性与队列/端口检查（`firewalled` 直接给处理建议）。
- ⚠ 改 `_handle_info` 顺序时注意：**先判 `completed` 再体检**，否则完成瞬间会多
  发一条体检消息（`tests/test_torrent_check.py` 有覆盖）。

### 2026-11-11 工程一致性优化（不改变 Linux 上的运行行为）

- **依赖只有一份来源**：`deploy/install.sh` 的 `pip_install` 改为
  `pip install -r "$APP_DIR/requirements.txt"`（vendor 离线 wheels 与在线镜像两条路径都是），
  `copy_app` 会把它同步到安装目录；改依赖只动 `requirements.txt`，别再动 install.sh。
- 修掉 `config.validate()` 末尾无条件重算 `remote_dir`、覆盖 `upload_enabled=false`
  分支的问题；回归用例在 `tests/test_config.py`。
- `config._is_abs()` 让路径校验按 POSIX 语义（配置本来就是给 Linux 部署机用的），
  Windows 开发机也能跑同一份配置；`lock.py` 的退化路径现在也会留下锁文件；
  `doctor` / `diagnose` 的 DB 句柄在异常路径也会关闭；`bot.torrent_file_name()` 兼容
  客户端给的 `C:\fakepath\x.torrent`。
- 新增 `.gitignore`；测试里写进 TOML 的路径统一用 `as_posix()`，避免 Windows 反斜杠
  被当成 `\UXXXXXXXX` 转义；README / PLAN / PROJECT_NOTES 的状态描述已同步。

### 2026-11-11 第二轮：退出路径 / 重定向 / 开发依赖

- `__main__._run`：bot/worker 异常退出时不再提前 `return 1`，改为记下 `exit_code` 后
  照常取消另一协程并 `worker.shutdown()`。原来会跳过收尾，上传中的任务只能等
  `asyncio.run` 强杀（并留下 "Task was destroyed" 警告）。
- `worker.reconcile`：未绑定 hash 的任务只解析一次磁力。原来在每个 qB 条目上重复调用
  `magnet_hash`，种子多时是 O(n×m) 次正则。
- `webdav.resolve_redirect()`：拒绝 HTTPS → 非 HTTPS 的重定向（Basic 凭据不能走明文）；
  同主机换路径、跨主机但仍是 HTTPS 的照旧，跨主机仍剔除 Authorization。
- 新增 `requirements-dev.txt`（= `requirements.txt` + pytest/coverage/pyflakes + Windows tzdata），
  一条命令装齐验证环境；README / AGENTS 的安装命令已改用它。

### 2026-11-11 第三轮：通知补发 / 入口监督可测 / 备份去重

- `notify`：撞 429 后**终态**通知（done/failed/canceled）不再直接丢弃，改为按任务暂存
  （最多 100 条），解除静默后由下一次发送补发；进度消息仍可丢（可重建）。
  顺带修掉 `push_progress` 的两处漏洞：首次发送绕过静默检查、429 时不进入静默期
  （原来会每轮继续撞）。相关用例：`test_notifier_replays_terminal_after_429`、
  `test_progress_is_silent_during_429`。
- `__main__._supervise()`：把 `_run` 的「等退出 → 取消同伴 → `worker.shutdown()` → 裁剪记录」
  抽成独立函数，可直接单测（`tests/test_cli.py`）；`_run` 只负责装配。
  改这段时注意：异常退出也必须走完收尾，不能提前 `return`。
- `deploy/install.sh` 的 `do_backup` 改为委托 `deploy/backup.sh`（用 `OFFLOAD_*` 环境变量
  传安装路径），备份逻辑只保留一份。`--restore` 仍由 install.sh 负责。
- `selftest` 的临时目录权限 0777 → 01777（sticky：同机其他用户不能删/换 qB 的文件）；
  `bot` 的未授权限速表加上限（1000），长期运行不随陌生 chat 无限增长。
- 验证：pytest 176 passed、e2e 25/25、pyflakes 无告警、覆盖率 78%（`__main__` 56%→60%）。

### 2026-11-11 第四轮：远端路径消歧 / 配置边界 / 文档校准

- `uploader._unique_remote_rels()`：`sanitize_rel` 会把 `a:b` 与 `a_b` 规整成同一远端路径，
  原来会互相覆盖且 DB 只留一条；现在冲突时给后者加短 hash 后缀（保留扩展名）。
  注意：`_run_inner` 之后**不要再** `sanitize_rel`（二次截断会改名，终验就对不上了）。
- `config._norm_remote_dir()` 拒绝 `..` 路径段（否则拼接后会跑出 remote_dir）。
- `webdav._safe_url()` 同时抹掉 userinfo：base_url 写成 `https://user:pass@host` 时，
  日志/报错里不会漏账号密码。
- 文档：`config.toml.example` 注明 `save_path` / `data_dir` 必须在 APP_DIR 下
  （systemd `ReadWritePaths` 只放开 APP_DIR；`doctor` 以 root 跑，看不出这个限制）；
  README 明确直链只是"指向 .torrent 的 URL"，并写明单用户假设（`/tasks` 不按 chat 过滤）。

### 2026-11-11 第五轮：失败文件清理 / 单文件上限

- 新增 `/purge <天数>`：先预览（任务数、短号、占用），60 秒内 `/purge <天数> confirm` 才执行。
  只删 `downloads/<短号>`，走 `util.safe_rmtree`（越界守卫）；**远端文件与任务记录都保留**，
  之后 `/retry` 仍可重新下载。实现：`db.list_failed_before()` + `BotApp._purge_candidates()`。
  没有候选任务时会在确认检查前直接返回（测试里要注意这个顺序）。
- 新增 `policy.max_file_size_mb`（默认 0 = 不限）：上传扫描后、任何网络请求前检查，
  超限直接 failed 并保留本地。原因是 WebDAV 的 PUT 不支持分片续传，超大文件断线要整文件重传。
- 验证：pytest 182 passed、e2e 25/25、pyflakes 无告警、覆盖率 78%（bot 64%→67%）。

### 2026-11-11 自检行为核查 + 安装脚本修复

自检分两层，别混淆：

- `doctor`（默认）**不下载**：只查配置/磁盘/DB/qB 连通性/WebDAV/PROPFIND 大小/时钟/目录权限。
- `doctor --magnet` 才真实下载：Sintel（固定 infohash，带 BEP19 webseed），
  默认只下 **1MB** 就停（`--magnet-full` 才下完整 129MB），结束删 qB 条目与 `.selftest`；
  不写 DB、不注册任务。`offload magnet-test` 是等价独立入口，`--timeout` 可调。
- `install.sh` 的 `smoke_test` 默认带 `--magnet`（`SMOKE_MAGNET=0` 可关）。

**修掉的安装缺陷**：`smoke_test` 原来在 doctor 非 0 时 `return 1`，在 `set -e` 下会直接
终止安装脚本，导致后面的 `restart_bot` 不执行——首次安装（token 还没填、doctor 返回 2）
时服务根本没启动，用户误以为安装失败。现在：

- 自检失败**不再中断安装**；
- doctor 返回 2（配置未填）→ `SMOKE_SKIP_START=1`，跳过启动并提示先填 `config.toml`
  （否则 systemd 会每 10s 重启一次空转）；
- 其他非 0（qB/网盘不通）→ 提示但照常 `restart_bot`。

注意：全新安装时看到的"自检"通常只是配置错误，**不会真的下载**；填好 token/网盘后
重跑 `doctor --magnet` 才是真实链路测试。

### 2026-11-11 命令行入口修复（`No module named offload`）

- 现象：手动在别的目录跑 `/opt/offload/venv/bin/python -m offload ...` 报
  `No module named offload`；systemd 能跑是因为 unit 里 `WorkingDirectory=/opt/offload`。
- 原因：项目没有 `pyproject.toml`/`setup.py`，也没有 `pip install` 成包；
  `python -m X` 只在 `sys.path`（含 CWD、`PYTHONPATH`、site-packages）里找 `X`。
- 修复：`install.sh` 新增 `install_cli_wrapper()`，生成 `/usr/local/bin/offload`
  （内部 `cd $APP_DIR` 再 `exec $PY_BIN -m offload "$@"`），任意目录可用。
  README 命令段同时给出 `offload ...` 与 `cd /opt/offload && ./venv/bin/python -m offload ...` 两种写法。
- 注意：wrapper 指向安装目录 `/opt/offload` 的代码副本；改完源码要重跑 `install.sh` 才会同步。

### 2026-11-11 源码 / 安装副本同步

- 两份代码：源码 `/root/Offline_Download`，安装副本 `/opt/offload`（`install.sh` 复制）。
  `/usr/local/bin/offload` 跑的是安装副本，所以改源码不会自动生效。
- `deploy/dev-run.sh`：用**源码**直接跑 CLI（`cd` 源码根 + 默认 `/opt/offload/venv/bin/python`，
  可用 `OFFLOAD_PYTHON` 覆盖），适合改完先验证，不碰安装目录。
- `deploy/sync.sh`：把 `offload/`、`deploy/`、文档、requirements 同步到 `APP_DIR` 并重启
  （`--no-restart` 只同步，`--check` 顺便跑 doctor）。优先用 `rsync -a --delete`
  （源码删掉的模块不会在安装目录留下"幽灵"），没有 rsync 时退回 `cp -rf`；
  不碰 config/data/downloads/DB。
- 生产仍以 `/opt/offload` 为准；`dev-run.sh` 只用于开发验证。

### 2026-11-11 诊断结论修复（unreachable / 限速误报）

- `diagnose` 的全局结论原来只汇总 `no_source` 和「`ok` 且速度为 0」，漏了 `unreachable`，
  会出现「单种子 `unreachable`、全局却 `ok`」的自相矛盾。新增 `_pick_global_verdict()`：
  有种子在产生数据 → `ok`（若还有坏种子则 `partial`）；没有速度 →
  `dead` > `unreachable` > `tracker_dead` > `no_speed_but_ok`。
- `HealthReport.advice()`：`unreachable` 且 `connection_status=connected` 时不再建议放行端口
  （端口明明是通的），改为提示对端离线/冷门种子；只有 `firewalled` 才给安全组建议。
- 限速提示：`alt_dl_limit` 只是数值，必须 `use_alt_speed_limits=true` 才生效。
  `q_mask` 补了 `use_alt_speed_limits`，新增 `_limit_warnings()`：
  未启用时只提示「不影响当前速度」，不再误报「存在全局限速」。
- tracker 行用 `✓/✗/·/…` 代替 qB 的数字状态码（0-4），便于直接看。
- 验证：pytest 186 passed、pyflakes 无告警。

### 2026-11-12 交互式面板 + 停在当前进度上传（`ui.py` / `db v2` / `tests/test_panel.py`）

现场问题：磁力下到 99.3% 后**最后几个分片全网没人做种**，qB 永远到不了 100%，
`completed` 永远为假 → 任务永远进不了 uploading → 已下载的 1.1GB 烂在磁盘上。
另外用户要求"不再是一串命令，而是点按钮"。两条都改了：

**交互式面板（`offload/ui.py` 纯逻辑 + `BotApp.callback`）**

- `/menu` 打开控制台，**四个**按钮：`st` VPS 状态 / `dl` 下载任务 / `up` 云盘上传 /
  `th` 种子状态（Q1 要求"点进去看正在下载的种子状态"，复用 `torrent_check.check()`）
- **文本命令只保留 `/bind` `/menu` `/start` `/help`**（Q2 明确"清除之前的命令"）。
  旧的 `/task /cancel /retry /check /stats /clean /purge /tasks` 全部删除，
  发出去只回"这个命令已经取消了，发 /menu"。`notify` 里的
  `task_detail/format_task_list/stats_text` 是这些命令的专用格式化函数，一并删掉——
  ⚠ 别为了"兼容"再加回文本命令：动作与文案会两处分叉
- 列表每行是 `1. ⬇️ 名称（#短号）` + 进度/速度/已下时长/剩余；**编号 = 该列表里的位置**
  （`_download_codes()` 是唯一编号源）。下载列表额外包含"失败但本地还有文件"（标 ❌ + 原因）
  与"取消但本地还留了文件"（标 🚫，只能删除）的任务——旧 `/purge` `/retry` 删掉后，
  这是唯一能看到并清理它们的地方
- 四个二级动作：取消（`dl:ask:c`）/ 暂停（`dl:ask:p`）/ 继续（`dl:ask:r`）/
  重试（`dl:ask:t`）。全部要求用户回一个**列表里显示的序号**（`_choice[chat_id]`，120s
  过期）；重试只对 failed 项有效，界面上会标出哪几个序号可重试
- 不可恢复的动作都两道按钮：保存（`dl:c2:<code>:keep`）→ 直接执行；
  删除（`dl:d2:<code>` = 确认页 → `dl:c3:<code>` = 真正删除）
- `Reply` 现在继承 `str` 并多带一个 `keyboard` 属性：老测试里所有
  `"已提交" in reply` / `split_text(reply)` 不用改；aiogram 层用
  `AiogramRunner.markup()` 把 `(文字, callback_data)` 转成 InlineKeyboardMarkup
- 回调数据协议见 `ui.py` 顶部（`dl:c2:ABC123:keep` 只有 16 字节，远低于 64 上限）
- ⚠ 加按钮时记得同时改 `ui.parse_callback` 的白名单（第一段只认 menu/st/dl/up）

**"暂停"是独立维度，不是新状态**

- `db v2` 给 tasks 加了 `paused`（`SCHEMA_VERSION=2` + `_migrate` ALTER）。
  **暂停不换 status**：换成 pending 会被 tick 重新提交、换成别的就丢掉"下载中"语义
- `Worker._poll_downloading` 里 `paused` 的任务走 `_keep_paused()`：只保证 qB 侧是停的
  （qB 重启后条目可能自己跑起来），**不判停滞、不判无源、不推进状态**
- 暂停/继续/取消都把 `_stall_since`/`_active_since`/`_no_source_since`/`_health_at`
  清空：否则"暂停两小时再继续"会被停滞超时立刻判死
- `set_status()` 进终态或给了 `clear_paused=True` 时把 `paused` 归零（否则 `/retry`
  拉回 pending 后又被 `_keep_paused` 停掉）
- 上传侧暂停 = 取消 `_upload_tasks` 里的后台 Task；已传文件在 DB 有记录，
  继续时 `resume=True` 走 PROPFIND 幂等跳过

**"取消时保存已下载内容"（`Worker.stop_and_upload_partial`）**

- 读 `torrents/files` 挑出 `progress≈1`（且 priority≠0）的文件，把相对路径写进
  `runtime` 的 `upload_only:<task_id>`，再 `stop` + 转 uploading
- `Uploader._upload_only()` 读这份清单，只上传这些相对路径；清单为空/对不上时**退回
  全量扫描**（宁可多传，不能让任务卡死）；`_rel_matches` 兜底比文件名
- 单文件种子差最后几个分片时一个完整文件都没有 → 不假装成功，直接回
  "保存也传不上去"，让用户继续等或删除
- 清单只在**上传成功**（DONE）后删除；FAILED 要保留，重试仍按"只传完整文件"收尾——
  否则重试走全量扫描，qB 不预分配时半截文件会被当完整文件传上云（终验只比大小拦不住）。
  取消与重下路径（`cancel_task` / `_redownload` / `bot._apply_retry` 重下分支）会主动作废清单
- 面板判断"有没有完整文件"用的是 qB 的 `files[].progress`，**不是**本地扫描：
  qB 不预分配时半截文件也叫原名、不带 `.!qB`，扫描会把 99% 的半成品当完整文件

**上传面板的数据来源**

- `Worker.upload_stats()`：`uploader.progress` 只有字节数，速度靠每轮 tick 采样差分；
  `upload_live_ids()` 区分"正在传"与"被并发上限挡着（排队中）"
- bot 通过构造参数 `actions=worker` 拿到这两个方法（`getattr` 取，单测里不注入也能跑）

验证：pytest 208 passed、e2e 29/29、pyflakes 无告警。

### 2026-11-12 晚：旧命令残留清理 + 全项目审查修复

收尾两件事：把改造后残留的旧命令引用清干净（15 处注释/docstring + 删除零调用方的
`db.list_failed_before()`，它是 `/purge` 专用查询），然后做了一次全项目只读审查，
修掉审查发现的 9 个行为问题。改动按危害排序：

- **半截文件重试上云（数据正确性）**：`_upload_one` 的 `upload_only` 清单原在 DONE/FAILED
  都删——部分保存上传**失败**后清单没了，重试走全量扫描，qB 不预分配时半截文件
  （叫原名、不带 `.!qB`）被当完整文件 PUT 上云，终验只比大小必然通过 → 云端损坏文件标
  done。现在 FAILED 保留清单，重试仍只传完整文件（`test_upload_only_list_survives_failed_upload`）。
- **裸 `dl:c2:<code>` 安全默认反转**：原来 `keep = tail == "keep"`，缺尾参/未知尾参恰好
  落进 keep=False 直接删盘。现役按钮只发 `:keep`，触发面只有陈旧/畸形回调，但安全默认
  应该是"宁可少删"——未知尾参一律按 keep=True 处理，`:del` 走 `_confirm_delete`
  （`test_bare_c2_callback_defaults_to_keep_files`）。
- **暂停后 qB 不补停**：`pause_task` 先把任务放进 `_paused_synced` 再 stop，失败不撤标记；
  `_keep_paused` 见 id 在集合里直接跳过 → 永不重试。现在失败时 `discard`（下一轮自动补停），
  与 `_keep_paused` 自身的重试语义对齐（`test_pause_stop_failure_is_retried_by_keep_paused`）。
- **序号会话超时吞消息**：`_handle_choice` 先判 deadline 后判命令，过期后第一条
  /menu/磁力/链接也被"操作已超时"吃掉。现在命令/磁力/链接照常放行，普通文本才回超时
  （`test_choice_timeout_still_passes_commands_through`）。
- **通知首发撞 429 仍会丢终态**：`send_text` 内部捕获异常后直接 return，`event()` 在
  "静默期刚结束、首发就 429" 这条路径上没兜底。现在 `send_text` 返回是否送达，
  `event()` 对未送达且已进静默期的终态通知补进暂存（`test_terminal_event_queued_when_first_send_hits_429`）。
- **回调鉴权口径**：`AiogramRunner` 原来用 `query.from_user.id` 鉴权，与文本命令的
  chat id 口径在群聊里相反。抽了 `bot.callback_chat_id()`：优先 message.chat.id，
  inline 拿不到 message 才退 from_user。
- **canceled+有文件的任务从面板消失**：加入下载列表（标 🚫），终态任务（failed/canceled）
  的"取消"入口变成"清理本地文件"页——只给🗑删除、不再给💾保存（点了也会被 worker 拒绝）
  （`test_canceled_with_files_visible_and_cleanable`）。
- **`upload_only` 清单泄漏**：`_redownload` / `_apply_retry` 重下分支现在作废清单
  （否则重下完成后上传被旧清单限制）；`stop_and_upload_partial` 把清单落库挪到状态
  条件写**之后**（撞取消竞态不再留孤儿键）；`cancel_task` 一律作废清单。
- 文档尾巴：README 状态头/e2e 数、PROJECT_NOTES「遗留与下一步」里已实现的
  `max_file_size_mb` 仍挂待办、bot_diag 的 30→40 行、dav_diag 12→14 种形态、
  删除 `ui.back()` 死代码并更新 ui.py 协议注释。

验证：pytest 217 passed、e2e 29/29、pyflakes（offload tests deploy）无告警。

## 9. 环境备忘
- 本机 Windows 无**系统级** Python；首选 WSL（`wsl -d Ubuntu-22.04`）验证
- 也可直接用 IDE 会话内置的 Python 3.13 跑全套：`py_compile` / `pytest` / `tests.e2e`。
  依赖一条命令装齐：`python3 -m pip install --user -r requirements-dev.txt`
  （`requirements-dev.txt` = 运行时依赖 + pytest/coverage/pyflakes，并在 Windows 上带 tzdata；
  不装 tzdata 会让配置校验测试成片失败）
- 看测试总数要加 `-o addopts=''`：`python3 -m pytest tests -o addopts='' -q`
- 语法快速检查：`python3 -m py_compile offload/*.py tests/*.py`；静态检查 `python3 -m pyflakes offload tests`
- 2026-11-11 实测（Windows + Python 3.13）：pytest 167 passed、e2e 25/25、pyflakes 无告警
