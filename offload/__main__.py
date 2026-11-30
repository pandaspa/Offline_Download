"""offload 入口：`python -m offload run` / `doctor` / `probe`。

- run    ：常驻（单实例锁 + bot 长轮询 + worker 协程同一事件循环）
- doctor ：配置/DB/qB/WebDAV/磁盘检查，打印结论与建议
- probe  ：连真实 qB 打印版本与偏好键（PLAN.md U1/U2 的现场核实工具）
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import sys
import time
from pathlib import Path
from typing import Any, Optional

from . import util
from .config import Config, ConfigError, load_config
from .db import DB
from .lock import AlreadyRunning, InstanceLock

LOG = logging.getLogger("offload")


DEFAULT_CONFIG_PATH = "/opt/offload/config.toml"


class _SkipProbe(Exception):
    """doctor 里"这一段按配置跳过"的信号（不是错误）。"""


def build_parser() -> argparse.ArgumentParser:
    """`--config` 既能写在子命令前，也能写在子命令后。

    两种写法在文档/单元文件里都出现过（systemd 的 ExecStart 用的是
    `run --config ...`），只支持其中一种会让服务起不来。
    子命令里的同名参数用 SUPPRESS 作默认值，否则会把主解析器已经拿到的值覆盖掉。
    """
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--config",
        "--config-file",
        dest="config",
        default=DEFAULT_CONFIG_PATH,
        help=f"配置文件路径（默认 {DEFAULT_CONFIG_PATH}）",
    )
    sub_common = argparse.ArgumentParser(add_help=False)
    sub_common.add_argument(
        "--config", "--config-file", dest="config", default=argparse.SUPPRESS
    )

    p = argparse.ArgumentParser(
        prog="offload",
        description="磁力离线下载 → WebDAV → Telegram",
        parents=[common],
    )
    sub = p.add_subparsers(dest="command")

    run = sub.add_parser("run", parents=[sub_common], help="启动服务（默认）")
    run.add_argument("--no-lock", action="store_true", help="跳过单实例锁（仅调试）")

    doctor = sub.add_parser(
        "doctor", parents=[sub_common], help="自检：配置、DB、qB、WebDAV、磁盘"
    )
    doctor.add_argument(
        "--magnet",
        action="store_true",
        help="额外跑真实磁力下载测试（默认只下 1MB 就停，会自动清理）",
    )
    doctor.add_argument(
        "--magnet-full",
        action="store_true",
        help="真实磁力测试下完整种子（约 129MB）",
    )
    doctor.add_argument(
        "--test-magnet",
        default="",
        help="换一个测试磁力（默认 Sintel，带 webseed 的公共种子）",
    )
    doctor.add_argument(
        "--upload-mb",
        type=float,
        default=0.0,
        help="额外传一个指定大小的文件探针（MB，0=跳过）。服务端临时目录/单请求上限"
        "只在传大文件时才暴露，小探针永远查不出来",
    )
    probe = sub.add_parser("probe", parents=[sub_common], help="连接 qB 打印版本与偏好键")
    probe.add_argument("--json", action="store_true", help="以 JSON 输出")
    diag = sub.add_parser(
        "diagnose", parents=[sub_common], help="为什么没速度：qB 连通性/端口/队列/每个种子的做种情况"
    )
    diag.add_argument("--json", action="store_true", help="以 JSON 输出")
    diag.add_argument(
        "--hash", default="", help="只查某个 infohash（40 位十六进制或短号）"
    )
    # 单独跑真实磁力测试（doctor --magnet 的等价入口，装完想复查时用）
    mt = sub.add_parser(
        "magnet-test", parents=[sub_common], help="真实磁力下载测试（默认只下 1MB，自动清理）"
    )
    mt.add_argument("--full", action="store_true", help="下完整种子（约 129MB）")
    mt.add_argument("--magnet", default="", help="换一个测试磁力")
    mt.add_argument("--timeout", type=float, default=180.0, help="数据阶段超时（秒）")

    sub.add_parser("version", parents=[sub_common], help="打印版本")

    lease = sub.add_parser(
        "lease", parents=[sub_common], help="查看 / 解除跨机器租约（两台 VPS 同时跑时用）"
    )
    lease.add_argument(
        "--clear",
        action="store_true",
        help="解除本机的『已被接管』标记并清掉网盘租约（确认另一台已停掉后再用）",
    )
    return p


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    command = args.command or "run"

    if command == "version":
        from . import __version__

        print(__version__)
        return 0

    try:
        cfg = load_config(args.config)
    except ConfigError as exc:
        print(f"配置错误：{exc}", file=sys.stderr)
        return 2

    try:
        return asyncio.run(_dispatch(command, cfg, args))
    except KeyboardInterrupt:
        return 0


async def _dispatch(command: str, cfg: Config, args: argparse.Namespace) -> int:
    util.setup_logging(cfg.daemon.log_level)
    if command == "doctor":
        return await _doctor(
            cfg,
            magnet=bool(getattr(args, "magnet", False) or getattr(args, "magnet_full", False)),
            magnet_full=bool(getattr(args, "magnet_full", False)),
            test_magnet=str(getattr(args, "test_magnet", "") or ""),
            upload_mb=float(getattr(args, "upload_mb", 0.0) or 0.0),
        )
    if command == "magnet-test":
        return await _magnet_test(
            cfg,
            full=bool(getattr(args, "full", False)),
            magnet=str(getattr(args, "magnet", "") or ""),
            timeout=float(getattr(args, "timeout", 180.0) or 180.0),
        )
    if command == "probe":
        return await _probe(cfg, as_json=args.json)
    if command == "diagnose":
        return await _diagnose(cfg, as_json=args.json, only=getattr(args, "hash", "") or "")
    if command == "run":
        return await _run(cfg, use_lock=not getattr(args, "no_lock", False))
    if command == "lease":
        return await _lease(cfg, clear=bool(getattr(args, "clear", False)))
    raise SystemExit(f"未知命令：{command}")


# ---------------------------------------------------------------- run


async def _run(cfg: Config, *, use_lock: bool) -> int:
    from .bot import AiogramRunner, BotApp
    from .lease import ClusterLease, Lease, LeaseConceded, LocalState, acquire, watch
    from .notify import Notifier
    from .qb import QBittorrent
    from .webdav import WebDAV
    from .worker import Worker

    lock = InstanceLock(cfg.lock_path)
    try:
        lock.acquire()
    except AlreadyRunning as exc:
        print(str(exc), file=sys.stderr)
        return 3

    db: Optional[DB] = None
    qb: Optional[QBittorrent] = None
    dav: Optional[WebDAV] = None
    worker: Optional[Worker] = None
    lease_task: Optional[asyncio.Task] = None
    try:
        db = DB(cfg.db_path)
        interrupted = db.recover_interrupted()
        if interrupted:
            LOG.info("启动重排 %d 个未提交的排队任务：%s", len(interrupted), ", ".join(interrupted))

        qb = QBittorrent(cfg.qbittorrent.url, cfg.qbittorrent.username, cfg.qbittorrent.password)
        try:
            await qb.open()
        except Exception as exc:
            # qB 可能比 bot 晚启动（或正在重启）：不在这里退出，
            # 每个请求都会重新登录（QBittorrent._ensure_login），恢复后自动继续
            LOG.warning("启动时连不上 qB（稍后自动重试）：%s", util.redact(str(exc)))
        if cfg.policy.upload_enabled:
            dav = WebDAV(
                cfg.webdav.base_url,
                cfg.webdav.username,
                cfg.webdav.password,
                cfg.webdav.remote_dir,
                verify_tls=cfg.webdav.verify_tls,
                idle_timeout_sec=cfg.webdav.idle_timeout_sec,
                connection_limit=cfg.webdav_connection_limit,
            )
            await dav.open()
        else:
            # 上传关闭时不建 WebDAV 会话：base_url 可能是空的，连了也是白连
            dav = None
            LOG.info("policy.upload_enabled=false：跳过 WebDAV，下载完成后直接收尾（本地文件保留）")

        # ---- 跨机器租约（两台 VPS 共用一个 bot token 时只允许一台在跑）
        #
        # 必须在起 bot 长轮询之前完成：否则这段时间 Telegram 的 getUpdates 会被
        # 两台机器抢（409），用户发的磁力可能被任意一台吃掉。
        state: Optional[LocalState] = None
        lease_ctl: Optional[ClusterLease] = None
        me: Optional[Lease] = None
        if cfg.cluster.enabled:
            state = LocalState.load(
                cfg.cluster_state_path, instance_override=cfg.cluster.instance_id
            )
            state.save(cfg.cluster_state_path)
            if state.defeated:
                print(
                    f"本机（{state.host}）已被另一台机器（{state.defeated_host or state.defeated_by}）"
                    "接管，拒绝启动。\n"
                    "确认那台机器已经停掉后，执行 `offload lease --clear` 解除。",
                    file=sys.stderr,
                )
                return 4
            if dav is None:
                LOG.warning(
                    "policy.upload_enabled=false：没有共享网盘，无法写跨机器租约。"
                    "两台机器共用一个 token 时只能靠 Telegram 409 兜底。"
                )
            else:
                lease_ctl = ClusterLease(dav, cfg.cluster.lease_path)
                me = Lease(instance=state.instance, host=state.host, started_at=time.time())
                try:
                    previous = await acquire(
                        lease_ctl, me, settle_sec=cfg.cluster.settle_sec
                    )
                except LeaseConceded as exc:
                    print(
                        f"另一台机器（{exc.other.host}）刚接管了这个 bot，本机让步退出。",
                        file=sys.stderr,
                    )
                    return 4
                if previous is not None and previous.instance != me.instance:
                    LOG.warning(
                        "已接管 bot：原机器 %s（实例 %s）应当停止运行",
                        previous.host, previous.instance[:8],
                    )
                LOG.info(
                    "跨机器租约：本机 %s（实例 %s）持有，%ds 复查一次 %s",
                    state.host,
                    state.instance[:8],
                    cfg.cluster.check_interval_sec,
                    lease_ctl.path,
                )

        # aiogram 发送适配器：这里先建 Bot 对象，worker 通知直接复用
        from aiogram import Bot

        bot = Bot(token=cfg.telegram.token)

        async def send(chat_id: str, text: str):
            return await bot.send_message(chat_id, text, parse_mode=None)

        async def edit(chat_id: str, msg_id, text: str):
            return await bot.edit_message_text(text, chat_id=chat_id, message_id=msg_id, parse_mode=None)

        notifier = Notifier(db, send, edit, interval_sec=cfg.ui.progress_interval_sec)

        worker = Worker(cfg, db, qb, dav, notifier)
        app = BotApp(
            cfg,
            db,
            qb,
            notifier,
            progress_getter=lambda: dict(worker.uploader.progress),
            health_getter=worker.health_of,
            # 面板上的暂停/取消/继续要真改状态，只能由 worker 做（它持有 qB 会话
            # 与后台上传任务）；bot 层保持纯逻辑，便于单测
            actions=worker,
        )

        stop_event = asyncio.Event()

        def _shutdown(*_a):
            LOG.info("收到退出信号，正在停止…")
            stop_event.set()
            worker.stop()

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _shutdown)
            except NotImplementedError:  # pragma: no cover (Windows)
                pass

        # 启动时的队列/缓存偏好下发（幂等，逐项容错：qB 5.x 可能改键名）
        if cfg.policy.apply_qb_preferences:
            await _apply_qb_preferences(qb, _qb_prefs(cfg))
        else:
            LOG.info("policy.apply_qb_preferences=false：不改 qB 偏好")

        worker_task = asyncio.create_task(worker.run(), name="worker")

        # 拿不到共享租约时（上传关闭 / 租约写入失败）的兜底：aiogram 会把 409
        # 吞进日志里无限重试，这里检测到两次就主动停服。
        def _conflict_shutdown() -> None:
            stop_event.set()
            worker.stop()

        bot_task = asyncio.create_task(
            AiogramRunner(cfg, app, bot=bot, on_conflict=_conflict_shutdown).run(),
            name="bot",
        )

        # 被别的机器接管 → 本机直接退出（exit 4：systemd 的 RestartPreventExitStatus
        # 不会把它反复拉起，避免两台机器来回抢）
        if cfg.cluster.enabled and lease_ctl is not None and me is not None:
            async def _on_taken_over() -> None:
                other = await watch(
                    lease_ctl, me, interval_sec=cfg.cluster.check_interval_sec
                )
                LOG.warning(
                    "另一台机器（%s）已接管这个 bot，本机退出。", other.host
                )
                # 只退出 offload 进程不够：qB 是独立 unit（offload-qbt），会继续
                # 用这台机器的带宽下载。这里先把本项目分类下的种子全部停掉，
                # 让"旧机器禁止继续跑"是真的停，而不只是不响应 Telegram。
                stopped = await _stop_own_torrents(qb, cfg)
                if stopped:
                    LOG.warning("已暂停本机 qB 里 %d 个本项目的种子", stopped)
                if state is not None:
                    state.mark_defeated(other)
                    state.save(cfg.cluster_state_path)
                stop_event.set()
                worker.stop()

            lease_task = asyncio.create_task(_on_taken_over(), name="lease")

        rc = await _supervise(
            worker_task,
            bot_task,
            stop_event,
            worker=worker,
            db=db,
            keep_terminal=cfg.ui.keep_terminal_tasks,
            extra_tasks=[t for t in (lease_task,) if t is not None],
        )
        # 被接管后正常收尾：返回 4，让 systemd 的 RestartPreventExitStatus=4
        # 不要把它反复拉起（否则两台机器会来回抢，每次抢都把对方踢掉）
        if rc == 0 and state is not None and state.defeated:
            return 4
        return rc
    finally:
        if lease_task is not None and not lease_task.done():
            lease_task.cancel()
        for closer in (qb, dav):
            if closer is not None:
                try:
                    await closer.close()
                except Exception:
                    pass
        if db is not None:
            db.close()
        lock.release()


async def _supervise(
    worker_task: asyncio.Task,
    bot_task: asyncio.Task,
    stop_event: asyncio.Event,
    *,
    worker: Any,
    db: Any,
    keep_terminal: int,
    extra_tasks: list[asyncio.Task] | None = None,
) -> int:
    """等 worker/bot 之一退出或收到停止信号，再统一收尾；返回进程退出码。

    收尾顺序固定：取消另一个协程 → 等它退出 → worker.shutdown()（取消在跑的上传）
    → 裁剪终态记录。任何一步失败都只记日志，不能挡住后面的清理。
    抽成独立函数是为了能直接测：常驻入口 `_run` 本身没法在单测里跑。

    `extra_tasks` 是租约协程这类"跑完就意味着该停服"的辅助任务。
    """
    stop_task = asyncio.create_task(stop_event.wait(), name="stop")
    watched = {worker_task, bot_task, stop_task, *(extra_tasks or [])}
    done, pending = await asyncio.wait(
        watched, return_when=asyncio.FIRST_COMPLETED
    )
    code = 0
    if stop_task not in done:
        # bot / worker / 租约协程异常退出 → 一起停。
        # 不要在这里直接 return：那会跳过下面的 cancel 与 worker.shutdown()，
        # 上传中的任务得不到收尾，只会留下 asyncio "Task was destroyed" 警告。
        for t in done:
            exc = t.exception()
            if exc:
                LOG.error("%s 异常退出：%s", t.get_name(), util.redact(str(exc)))
                code = 1
    # stop_event 被置位（被接管 / 收到 SIGTERM）时也走同一套收尾
    for t in pending:
        t.cancel()
    for t in pending:
        try:
            await t
        except (asyncio.CancelledError, Exception):
            pass
    try:
        await asyncio.wait_for(worker.shutdown(), timeout=10)
    except Exception:
        pass
    try:
        db.prune_terminal(keep_terminal)
    except Exception:
        pass
    return code


# ---------------------------------------------------------------- lease


async def _stop_own_torrents(qb: Any, cfg: Config) -> int:
    """把本机 qB 里属于本项目的种子全部停掉；返回停掉的个数。

    被另一台机器接管时，只退出 offload 进程是不够的：qB 是独立 systemd unit，
    会继续下载/做种，白占旧机器的带宽和磁盘。按 `qbittorrent.category` 过滤
    （本项目提交时都带这个分类），不会误伤机器上别的种子。
    """
    try:
        rows = await qb.torrents_info()
    except Exception as exc:
        LOG.warning("接管后停止本机种子失败（读不到 qB 列表）：%s", util.redact(str(exc)))
        return 0
    category = cfg.qbittorrent.category
    mine = [r for r in rows if not category or getattr(r, "category", "") == category]
    if not mine:
        return 0
    try:
        await qb.stop([r.hash for r in mine])
    except Exception as exc:
        LOG.warning("接管后停止本机种子失败：%s", util.redact(str(exc)))
        return 0
    return len(mine)


async def _lease(cfg: Config, *, clear: bool = False) -> int:
    """`offload lease`：看现在到底是哪台机器持有租约；`--clear` 解除本机封锁。

    典型用法：旧 VPS 被新 VPS 顶掉之后（exit 4 + '拒绝启动'），确认新机已经跑起来，
    在旧机上执行 `offload lease --clear`，它就能重新启动（比如新机坏了要切回来）。
    """
    from .lease import ClusterLease, LocalState
    from .webdav import WebDAV

    state = LocalState.load(cfg.cluster_state_path, instance_override=cfg.cluster.instance_id)
    print("== 本机 ==")
    print(f"  主机名：{state.host}")
    print(f"  实例 id：{state.instance}")
    print(f"  已被接管：{'是（' + (state.defeated_host or state.defeated_by) + '）' if state.defeated else '否'}")

    print("\n== 跨机器租约 ==")
    if not cfg.cluster.enabled:
        print("  [cluster] enabled=false：跨机器互斥已关闭（两台机器可能同时跑）")
    elif not cfg.policy.upload_enabled:
        print("  policy.upload_enabled=false：没有共享网盘，无法读写租约")
    else:
        dav = WebDAV(
            cfg.webdav.base_url,
            cfg.webdav.username,
            cfg.webdav.password,
            cfg.webdav.remote_dir,
            verify_tls=cfg.webdav.verify_tls,
            idle_timeout_sec=cfg.webdav.idle_timeout_sec,
            connection_limit=cfg.webdav_connection_limit,
        )
        await dav.open()
        try:
            lease_ctl = ClusterLease(dav, cfg.cluster.lease_path)
            try:
                other = await lease_ctl.read()
            except Exception as exc:
                print(f"  读取失败：{util.redact(str(exc))}")
                other = None
                if not clear:
                    return 1
            if other is None:
                print(f"  {lease_ctl.path}：无（还没有机器写过租约）")
            else:
                mine = other.instance == state.instance
                when = (
                    time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(other.started_at))
                    if other.started_at
                    else "?"
                )
                who = "本机" if mine else "另一台机器"
                print(f"  持有者：{who} {other.host}（实例 {other.instance[:8]}，启动于 {when}）")
                print(f"  路径：{lease_ctl.path}")
            if clear:
                # 清掉网盘租约：删不了就覆盖成一个"已释放"的空内容，
                # 下次任何一台机器启动都会把它当成无租约（parse 失败即 None）
                try:
                    await lease_ctl.ensure_dir()
                    await dav.put_bytes(
                        lease_ctl.path, b"{}\n", content_type="application/json"
                    )
                    print(f"  已清空 {lease_ctl.path}（内容 {{}}）")
                except Exception as exc:
                    print(f"  清空租约失败：{util.redact(str(exc))}")
                    return 1
        finally:
            await dav.close()

    if clear:
        state.clear_defeated()
        state.save(cfg.cluster_state_path)
        print("\n已解除本机的『已被接管』标记，现在可以 `offload run` 了。")
    return 0


# ---------------------------------------------------------------- doctor


async def _apply_qb_preferences(qb, prefs: dict[str, object]) -> None:
    """逐项下发偏好：某一项被 qB 拒绝（版本改键/无该键）只 WARN，不影响其余项。"""
    for key, value in prefs.items():
        try:
            await qb.set_preferences({key: value})
        except Exception as exc:
            LOG.warning("qB 偏好 %s=%s 下发失败（忽略）：%s", key, value, util.redact(str(exc)))


def _qb_prefs(cfg: Config) -> dict[str, object]:
    """按 qB 版本生成偏好表。

    键名在 4.x → 5.x 之间改过（`max_active_dl` → `max_active_downloads`，
    `max_active_up` → `max_active_uploads`）。qB 对未知键是**静默忽略**，
    所以两个名字都发一遍最省事：老版本认老的，新版本认新的，都不会坏。
    """
    limit = max(1, cfg.policy.max_active_downloads)
    prefs: dict[str, object] = {
        # qB 自带队列默认关掉：本项目自己控制并发，开着只会让多余种子长期 queuedDL
        "queueing_enabled": bool(cfg.policy.qb_queueing),
        "max_active_dl": limit,
        "max_active_downloads": limit,
        "max_active_torrents": max(4, limit * 2),
        "disk_cache": cfg.policy.disk_cache_mb,
        # Peer 发现三件套：缺任何一个，冷门种子都会"报告有做种却连不上"
        "dht": True,
        "pex": True,
        "lsd": True,
        # qB 默认只向第一层 tracker 的第一个 announce：多个 tracker 的种子经常
        # 只拿到一个不健康 tracker 的 peer。全量 announce 能提高冷门种子的发现率
        # （私站可能不喜欢，介意的话把这两项删掉即可）。
        "announce_to_all_trackers": True,
        "announce_to_all_tiers": True,
        # VPS 上没有 UPnP 可用（也不该用），开着只是每个种子多一条失败记录
        "upnp": False,
    }
    if cfg.policy.qb_listen_port:
        prefs["listen_port"] = cfg.policy.qb_listen_port
    return prefs


def _print_bbr_status(
    cc_path: str = "/proc/sys/net/ipv4/tcp_congestion_control",
    qd_path: str = "/proc/sys/net/core/default_qdisc",
) -> None:
    """打印本机拥塞控制状态。

    为什么放在 doctor 里：回传慢最容易被误判成"网盘慢/没资源"，而真实原因常常是
    重启后 BBR 没了（sysctl.d 没写、模块没加载）。这个检查把"是否 bbr"直接摆在
    doctor 输出里，省掉一整套 curl 测速 + 猜测。

    两个路径参数只为了让测试能喂临时文件（生产永远走 /proc）。
    """
    import platform

    cc_file = Path(cc_path)
    qd_file = Path(qd_path)
    if not cc_file.exists():
        print("  - 非 Linux 或无 /proc：跳过（本项目只在 Linux 部署）")
        return
    try:
        cc = cc_file.read_text().strip()
    except OSError as exc:
        print(f"  - 读不到拥塞控制设置：{exc}")
        return
    qd = qd_file.read_text().strip() if qd_file.exists() else "未知"
    if cc == "bbr":
        print(f"  ✓ tcp_congestion_control=bbr（default_qdisc={qd}）")
    else:
        print(f"  ⚠ tcp_congestion_control={cc or '未知'}（default_qdisc={qd}）")
        print(
            "    → 回传走 TCP：跨网/CGNAT 链路在 cubic 下可能只有几十 KB/s，开 BBR 常能快几十倍。\n"
            "      启用：deploy/install.sh 会自动配置；手工则写 /etc/modules-load.d/bbr.conf\n"
            "      （tcp_bbr、sch_fq）+ /etc/sysctl.d/99-bbr.conf 后 sysctl --system，\n"
            "      再 tc qdisc replace dev <网卡> root fq（已有接口不会自动换 qdisc）。"
        )
    kernel = platform.release()
    print(
        f"  （内核 {kernel}；对端如果是不支持 BBR 的老内核也不需要开——"
        "拥塞控制只在发送端生效）"
    )


async def _doctor(
    cfg: Config,
    *,
    magnet: bool = False,
    magnet_full: bool = False,
    test_magnet: str = "",
    upload_mb: float = 0.0,
) -> int:
    from .qb import QBittorrent
    from .webdav import WebDAV

    ok = True
    print("== 配置 ==")
    print(f"  文件：{cfg.source_path}")
    print(f"  qB： {cfg.qbittorrent.url}  save_path={cfg.qbittorrent.save_path}")
    if cfg.policy.upload_enabled:
        # 账号名也打出来：新建了 WebDAV 账号却忘了改 config 是最常见的坑
        print(
            f"  WebDAV： {cfg.webdav.base_url}{cfg.webdav.remote_dir or '/'}"
            f"  账号={cfg.webdav.username or '（匿名）'}"
        )
    else:
        print("  WebDAV： 已关闭（policy.upload_enabled=false，下载完成即收尾，本地文件保留）")
    print(f"  数据目录： {cfg.daemon.data_dir}")

    print("\n== 磁盘 ==")
    free = util.free_disk_mb(cfg.qbittorrent.save_path)
    if free is None:
        print("  ✗ 无法读取磁盘剩余（目录可能不存在）")
        ok = False
    else:
        print(f"  剩余 {util.fmt_bytes(free * 1024 * 1024)}（下限 {cfg.policy.min_free_disk_mb}MB）")
        if free < cfg.policy.min_free_disk_mb:
            print("  ⚠ 低于下限，任务提交会被拒绝")

    print("\n== 数据库 ==")
    db = None
    try:
        db = DB(cfg.db_path)
        print(f"  可用（schema v{db.get_runtime('schema_version')}）")
        counts = db.count_by_status()
        print("  " + ", ".join(f"{k}={v}" for k, v in sorted(counts.items())) or "  空")
    except Exception as exc:
        print(f"  ✗ {exc}")
        ok = False
    finally:
        # 读取中途抛异常也要关掉连接（WAL 文件会一直被占着）
        if db is not None:
            try:
                db.close()
            except Exception as exc:
                LOG.warning("关闭数据库失败：%s", util.redact(str(exc)))

    print("\n== qBittorrent ==")
    qb = QBittorrent(cfg.qbittorrent.url, cfg.qbittorrent.username, cfg.qbittorrent.password)
    try:
        await qb.open()
        print(f"  ✓ version={qb.version} webapi={qb.webapi_version} 控制接口=/{qb._stop_method}")
        # 连通性（决定"有没有速度"的最常见原因）：端口不可达时全场都会很慢
        try:
            transfer = await qb.transfer_info()
            conn = str(transfer.get("connection_status", "") or "?")
            mark = "✓" if conn == "connected" else "⚠"
            note = "（端口未放行：别的做种者连不进来，速度会很低）" if conn == "firewalled" else ""
            print(f"  {mark} 连通性：{conn}{note}　DHT 节点 {transfer.get('dht_nodes', 0)}")
            if conn != "connected":
                print(
                    "    → 在云厂商安全组放行 policy.qb_listen_port 的 TCP+UDP，"
                    "再跑 `offload diagnose` 复查"
                )
        except Exception as exc:
            print(f"  - 读取连通性失败：{util.redact(str(exc))}")
        try:
            prefs = await qb.app_preferences()
            qkeys = {
                k: prefs.get(k)
                for k in (
                    "queueing_enabled",
                    "max_active_downloads",
                    "max_active_dl",
                    "max_active_torrents",
                    "listen_port",
                )
                if k in prefs
            }
            print("  队列/端口：" + (", ".join(f"{k}={v!r}" for k, v in qkeys.items()) or "（读不到）"))
            if qkeys.get("queueing_enabled"):
                print("    ⚠ qB 队列已开启：超出的种子会长期 queuedDL（0 速度，像没资源）")
        except Exception as exc:
            print(f"  - 读取偏好失败：{util.redact(str(exc))}")
    except Exception as exc:
        print(f"  ✗ 连接失败：{util.redact(str(exc))}")
        ok = False
    finally:
        await qb.close()

    print("\n== WebDAV ==")
    if not cfg.policy.upload_enabled:
        print("  - 已跳过（policy.upload_enabled=false：下载完成后直接收尾，本地文件保留）")
        print("    想恢复上传：把该行改回 true（或删掉），再跑一次 doctor")
        dav = None
    else:
        dav = WebDAV(
            cfg.webdav.base_url,
            cfg.webdav.username,
            cfg.webdav.password,
            cfg.webdav.remote_dir,
            verify_tls=cfg.webdav.verify_tls,
        )
    try:
        if dav is None:
            raise _SkipProbe()
        await dav.open()
        report = await dav.probe(probe_size_mb=upload_mb)
        for k, v in report.items():
            if k == "propfind_expect":
                continue
            mark = "✓" if (v == "ok" or isinstance(v, int) or str(v).startswith("ok")) else "✗"
            print(f"  {mark} {k}: {v}")
            if mark == "✗":
                ok = False
        # 探针只报告"PROPFIND 拿到了一个数字"是不够的：大小必须等于刚 PUT 的内容，
        # 否则"能读长度但长度不对"的网盘（代理/缓存/转码）会在终验阶段把每个文件判失败。
        expect = report.get("propfind_expect")
        got = report.get("propfind")
        if isinstance(expect, int) and isinstance(got, int):
            if got == expect:
                print(f"  ✓ propfind 大小一致（{got}B）")
            else:
                print(f"  ✗ propfind 大小不一致：期望 {expect}B，实际 {got}B")
                ok = False
        # 按探针结果给出结论与下一步：PUT 500 是"存储层不让写"，方向完全不同
        both_put = [report.get("put"), report.get("put_subdir")]
        failed = [str(v) for v in both_put if not str(v).startswith("ok")]
        if failed and any("HTTP 5" in f for f in failed):
            if all(not str(v).startswith("ok") for v in both_put):
                print(
                    "  → 根目录与子目录都写不进去：MKCOL（只动目录元数据）能过、PUT 失败，\n"
                    "    说明问题在**存储后端**（配额/上传流量到顶、磁盘满、只读、后端异常），\n"
                    "    不是账号密码也不是路径。下一步：\n"
                    "    ① 到网盘后台看配额/上传流量/回收站/只读开关；\n"
                    "    ② 跑 `python3 deploy/dav_diag.py --base <base_url> --dir <remote_dir>`\n"
                    "       二分请求形态（0 字节/1MB/8MB、UA、chunked、扩展名、目录层级）；\n"
                    "       有任何一种成功，就说明是客户端特征问题，把输出贴回来对齐即可。"
                )
            else:
                print(
                    "  → 根目录可写、子目录不可写：多半是新建目录的属主/权限继承问题，\n"
                    "    检查网盘对 dav 目录的权限设置。"
                )
        elif failed and any("HTTP 40" in f for f in failed):
            print("  → 4xx：路径或权限被拒；看上面返回体里的 <d:exception> 字段。")
        # 小文件全过、大文件失败 = 服务端临时目录/单请求上限（2026-11-30 的 500）
        big = report.get("put_big")
        if isinstance(big, str) and not big.startswith("ok") and not failed:
            print(
                "  → 小文件能写、大文件写不进去：问题在服务端的上传缓冲区/体积限制，"
                "不在账号或路径。\n"
                "    对端是 nginx 时，PUT 的请求体会先落到 client_body_temp_path：\n"
                "    ① 该目录所在分区必须放得下最大的文件（/tmp 是 tmpfs 时，内存有多大就只能传多大）；\n"
                "    ② 检查 client_max_body_size 是否被某个 server/location 段覆盖成小值；\n"
                "    ③ 确认 nginx 的 error_log 没被关掉（error_log /dev/null 会把真因吞掉）。"
            )
    except _SkipProbe:
        pass
    except Exception as exc:
        print(f"  ✗ 连接失败：{util.redact(str(exc))}")
        ok = False
    finally:
        if dav is not None:
            await dav.close()

    print("\n== 时钟 ==")
    try:
        import email.utils
        import time as _time
        from urllib.parse import urlsplit

        import aiohttp

        probe_url = cfg.webdav.base_url or cfg.qbittorrent.url
        parts = urlsplit(probe_url)
        if not parts.netloc and not parts.path.startswith("///"):
            raise ValueError(f"没有可探测的主机：{probe_url!r}")
        url = f"{parts.scheme}://{parts.netloc}/" if parts.netloc else probe_url
        async with aiohttp.ClientSession() as s:
            async with s.head(url, timeout=aiohttp.ClientTimeout(total=10)) as r:
                date_hdr = r.headers.get("Date")
        if date_hdr:
            server_ts = email.utils.parsedate_to_datetime(date_hdr).timestamp()
            skew = abs(_time.time() - server_ts)
            mark = "✓" if skew <= 120 else "⚠"
            print(f"  {mark} 与网盘时钟偏差 {skew:.0f}s（>120s 会破坏 TLS 校验）")
        else:
            print("  - 服务器未返回 Date 头")
    except Exception as exc:
        print(f"  - 无法检测：{util.redact(str(exc))}")

    print("\n== 拥塞控制（BBR） ==")
    _print_bbr_status()

    print("\n== 运行环境 ==")
    for label, path in (
        ("下载目录", cfg.qbittorrent.save_path),
        ("数据目录", cfg.daemon.data_dir),
    ):
        p = Path(path)
        if p.is_dir():
            writable = os.access(p, os.W_OK)
            mark = "✓" if writable else "⚠"
            print(f"  {mark} {label}可写：{path}" + ("" if writable else "（无写权限）"))
            if not writable:
                ok = False
        else:
            print(f"  ✗ {label}不存在：{path}")
            ok = False
    try:
        free_mb2 = util.free_disk_mb(cfg.daemon.data_dir)
    except Exception:
        free_mb2 = None
    if free_mb2 is not None:
        print(f"  数据目录剩余 {util.fmt_bytes(free_mb2 * 1024 * 1024)}")

    if magnet:
        if not await _magnet_section(cfg, full=magnet_full, magnet=test_magnet):
            ok = False

    print("\n结论：", "全部通过" if ok else "存在问题，见上方 ✗")
    if not magnet:
        print("  （真实下载链路未测：加 --magnet 只下 1MB 验证一遍，或 --magnet-full 下完整种子）")
    return 0 if ok else 1


async def _magnet_section(cfg: Config, *, full: bool, magnet: str) -> bool:
    """doctor 的"真实磁力测试"段：真的下载字节，证明整条链路通。"""
    from .qb import QBittorrent
    from .selftest import DEFAULT_TEST_MAGNET, TEST_SIZE_HINT, run_magnet_test

    target = TEST_SIZE_HINT if full else 1024 * 1024
    print("\n== 真实磁力测试 ==")
    print(
        f"  种子：{(magnet or DEFAULT_TEST_MAGNET)[:100]}…\n"
        f"  只下 {util.fmt_bytes(target)}"
        f"{'（完整种子）' if full else '（够证明链路通，不占磁盘）'}"
        "，结束后自动删 qB 条目与文件"
    )
    qb = QBittorrent(cfg.qbittorrent.url, cfg.qbittorrent.username, cfg.qbittorrent.password)
    try:
        await qb.open()
        result = await run_magnet_test(
            qb,
            cfg,
            magnet=magnet,
            target_bytes=target,
            data_timeout=300.0 if full else 180.0,
        )
    except Exception as exc:
        print(f"  ✗ 无法执行：{util.redact(str(exc))}")
        return False
    finally:
        try:
            await qb.close()
        except Exception:
            pass
    for line in result.format().splitlines():
        print("  " + line)
    print("  ✓ 真实下载通过" if result.ok else "  ✗ 真实下载未通过（见上面的「下一步」）")
    return result.ok


async def _magnet_test(cfg: Config, *, full: bool, magnet: str, timeout: float) -> int:
    """独立入口：`offload magnet-test`（装完之后想再验一次链路时用）。"""
    from .qb import QBittorrent
    from .selftest import TEST_SIZE_HINT, run_magnet_test

    target = TEST_SIZE_HINT if full else 1024 * 1024
    qb = QBittorrent(cfg.qbittorrent.url, cfg.qbittorrent.username, cfg.qbittorrent.password)
    try:
        await qb.open()
    except Exception as exc:
        print(f"qB 连接失败：{util.redact(str(exc))}", file=sys.stderr)
        return 1
    try:
        result = await run_magnet_test(
            qb,
            cfg,
            magnet=magnet,
            target_bytes=target,
            # 元数据阶段最多给 timeout 的一半：`--timeout 30` 时不该还等满 90s
            meta_timeout=max(5.0, min(90.0, timeout)),
            data_timeout=timeout,
        )
    finally:
        await qb.close()
    print(result.format())
    return 0 if result.ok else 1


async def _probe(cfg: Config, *, as_json: bool) -> int:
    from .qb import QBittorrent

    qb = QBittorrent(cfg.qbittorrent.url, cfg.qbittorrent.username, cfg.qbittorrent.password)
    try:
        await qb.open()
        report = await QBittorrent.probe(qb)
    except Exception as exc:
        print(f"qB 连接失败：{util.redact(str(exc))}", file=sys.stderr)
        return 1
    finally:
        await qb.close()
    if as_json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(f"版本       : {report.get('version')}")
        print(f"WebAPI     : {report.get('webapi_version')}")
        print(f"控制接口   : /{report.get('control_method')}")
        prefs = report.get("preferences_sample") or {}
        print("偏好键样本 :")
        for k, v in prefs.items():
            print(f"  {k} = {v!r}")
        keys = report.get("preferences_keys") or []
        print(f"偏好键总数 : {len(keys)}")
        if report.get("states_seen"):
            print(f"现有种子状态: {', '.join(report['states_seen'])}")
    return 0


# ---------------------------------------------------------------- diagnose


# qB tracker status：0=disabled 1=not contacted 2=working 3=updating 4=not working
_TRACKER_MARK = {0: "-", 1: "·", 2: "✓", 3: "…", 4: "✗"}


def _verdict_banner(verdict: str) -> str:
    """把结论翻成一句"该去动哪里"，运维只看这一行就够。"""
    return {
        "ok": "链路正常",
        "partial": "整体链路正常（有种子在下载），但部分种子连不上做种者",
        "no_speed_but_ok": "有做种者但没速度 → 查限速/磁盘",
        "unreachable": "tracker 有做种者但本机没连上 → 端口/对端/冷门种子，见单种子建议",
        "tracker_dead": "tracker 全部连不上 → 换 .torrent 或查 DHT",
        "firewalled": "端口不可达（firewalled）→ 放行 listen_port 的 TCP+UDP",
        "queue_full": "qB 队列满 → 关掉 queueing_enabled",
        "no_dht": "DHT 不通 → 可能是 UDP 出站被封",
        "dead": "确实没有可用资源",
    }.get(verdict, verdict)


def _pick_global_verdict(gw: list[str], reports: list[Any]) -> str:
    """全局结论：已发现的全局问题优先，否则从单种子结论里挑最确定的一个。

    关键点：只要**有任何一个种子在产生数据**，整机链路就不算坏。此时若还有
    unreachable/no_source 的种子，用 partial 提醒"部分种子有问题"，而不是
    把它们混成一个和单种子结论自相矛盾的 ok。
    """
    if gw:
        return gw[0]
    if not reports:
        return "ok"
    from .torrent_check import V_NO_SOURCE, V_OK, V_TRACKER_DEAD, V_UNREACHABLE

    bad = (V_NO_SOURCE, V_UNREACHABLE, V_TRACKER_DEAD)
    if any(r.dlspeed > 0 for r in reports):
        return "partial" if any(r.verdict in bad for r in reports) else "ok"
    if any(r.verdict == V_NO_SOURCE for r in reports):
        return "dead"
    if any(r.verdict == V_UNREACHABLE for r in reports):
        return "unreachable"
    if any(r.verdict == V_TRACKER_DEAD for r in reports):
        return "tracker_dead"
    if any(r.verdict == V_OK for r in reports):
        return "no_speed_but_ok"
    return "ok"


def _limit_warnings(prefs: dict[str, Any]) -> list[tuple[bool, str]]:
    """把 qB 的限速偏好翻成提示；返回 (是否真正生效, 文案)。

    `alt_dl_limit` 只是"备用限速的数值"，要 `use_alt_speed_limits=true` 才生效。
    原实现看到它非 0 就报"存在全局限速"，在 qB 默认配置下属于误报。
    """
    out: list[tuple[bool, str]] = []
    dl = prefs.get("dl_limit")
    if isinstance(dl, int) and dl > 0:
        out.append((True, f"全局下载限速 {util.fmt_speed(dl)}：速度为 0 可能就是它"))
    alt = prefs.get("alt_dl_limit")
    alt_on = prefs.get("use_alt_speed_limits")
    if isinstance(alt, int) and alt > 0:
        if alt_on is True:
            out.append((True, f"备用下载限速已启用（{util.fmt_speed(alt)}）：速度为 0 可能就是它"))
        elif alt_on is False:
            out.append(
                (False, "备用限速值已设置但未启用（use_alt_speed_limits=false），不影响当前速度")
            )
    if prefs.get("scheduler_enabled"):
        out.append((True, "时段限速已开启（scheduler_enabled=true）"))
    return out


async def _diagnose(cfg: Config, *, as_json: bool, only: str = "") -> int:
    """一键回答"为什么没速度"。只读。

    输出顺序就是排查顺序：全局连通性 → 队列/限速 → 每个种子的做种情况。
    与控制台「🩺 种子状态」共用 ``torrent_check`` 的判定，不会出现"机器人说没问题、命令行说没资源"。
    """
    from .qb import QBittorrent
    from .torrent_check import check as check_health

    qb = QBittorrent(cfg.qbittorrent.url, cfg.qbittorrent.username, cfg.qbittorrent.password)
    data: dict[str, object] = {}
    try:
        try:
            await qb.open()
        except Exception as exc:
            print(f"qB 连接失败：{util.redact(str(exc))}", file=sys.stderr)
            return 1
        try:
            transfer = await qb.transfer_info()
        except Exception as exc:
            print(f"读取 transfer/info 失败：{util.redact(str(exc))}", file=sys.stderr)
            transfer = {}
        try:
            prefs = await qb.app_preferences()
        except Exception:
            prefs = {}
        try:
            infos = await qb.torrents_info()
        except Exception as exc:
            print(f"读取 torrents/info 失败：{util.redact(str(exc))}", file=sys.stderr)
            return 1

        conn = str(transfer.get("connection_status", "") or "")
        gw: list[str] = []
        if conn == "firewalled":
            gw.append("firewalled")
        if not transfer.get("dht_nodes"):
            gw.append("no_dht")
        q_mask: dict[str, object] = {
            k: prefs.get(k)
            for k in (
                "queueing_enabled",
                "max_active_dl",
                "max_active_downloads",
                "max_active_torrents",
                "listen_port",
                "dht",
                "pex",
                "lsd",
                "alt_dl_limit",
                "dl_limit",
                "use_alt_speed_limits",
                "scheduler_enabled",
            )
            if k in prefs
        }
        if q_mask.get("queueing_enabled") and len(infos) > int(
            q_mask.get("max_active_downloads") or q_mask.get("max_active_dl") or 2
        ):
            gw.append("queue_full")

        reports = []
        rows = infos
        if only:
            key = only.strip().lower()
            by_code = {}
            db = None
            try:
                db = DB(cfg.db_path)
                for t in db.list_tasks(limit=0):
                    by_code[t.code.lower()] = t.qb_hash
            except Exception:
                pass
            finally:
                if db is not None:
                    try:
                        db.close()
                    except Exception:
                        pass
            target = by_code.get(key, key)
            rows = [i for i in rows if i.hash.lower() == target]
        for info in rows:
            rep = await check_health(qb, info.hash, transfer=transfer)
            reports.append(rep)

        # 全局没问题时才看单种子；有种子在动时用 partial，避免"单种子 unreachable、
        # 全局却说 ok"这种自相矛盾的结论。
        verdict = _pick_global_verdict(gw, reports)
        verdict_counts: dict[str, int] = {}
        for rep in reports:
            verdict_counts[rep.verdict] = verdict_counts.get(rep.verdict, 0) + 1
        data = {
            "verdict": verdict,
            "summary": _verdict_banner(verdict),
            "verdict_counts": verdict_counts,
            "connection_status": conn,
            "dht_nodes": transfer.get("dht_nodes", 0),
            "global_dl_speed": transfer.get("dl_info_speed", 0),
            "preferences": q_mask,
            "torrents": [
                {
                    "hash": r.qb_hash,
                    "name": r.name,
                    "state": r.state,
                    "progress": r.progress,
                    "dlspeed": r.dlspeed,
                    "seeds_reported": r.seeds_reported,
                    "seeds_connected": r.seeds_connected,
                    "availability": r.availability,
                    "verdict": r.verdict,
                    "title": r.title,
                    "advice": r.advice(),
                    "trackers": [
                        {"url": t.url, "status": t.status, "seeds": t.seeds, "msg": t.msg}
                        for t in r.trackers
                    ],
                }
                for r in reports
            ],
        }
    finally:
        await qb.close()

    if as_json:
        print(json.dumps(data, ensure_ascii=False, indent=2))
        return 0

    print("== 全局 ==")
    print(f"  qB: {qb.version} / webapi {qb.webapi_version}")
    print(f"  连接状态：{conn or '?'}" + ("  ← 端口未放行（NAT 后不可直连）" if conn == "firewalled" else ""))
    print(f"  DHT 节点：{data['dht_nodes']}" + ("" if data["dht_nodes"] else "  ← UDP 出站可能被封"))
    print(f"  全局速度：↓{util.fmt_speed(data['global_dl_speed'])}")
    if q_mask:
        print("  关键偏好：" + ", ".join(f"{k}={v!r}" for k, v in q_mask.items()))
        for active, line in _limit_warnings(q_mask):
            print(("  ⚠ " if active else "  · ") + line)
    if not data["torrents"]:
        print("\n  qB 里没有种子（也没匹配到 --hash）")
        print("\n结论：" + data["summary"])
        return 0

    print("\n== 种子（做种情况）==")
    for t in data["torrents"]:
        print(f"\n  [{t['verdict']}] {t['name'][:60]}")
        print(f"    state={t['state']} progress={t['progress']:.3f} dl={util.fmt_speed(t['dlspeed'])}")
        print(
            f"    做种者：报告 {t['seeds_reported']} / 已连 {t['seeds_connected']}"
            f"　可用性 {t['availability']:.2f}"
        )
        if t["trackers"]:
            for tr in t["trackers"][:8]:
                mark = _TRACKER_MARK.get(tr["status"], "?")
                print(f"      {mark} {tr['url'][:70]} seeds={tr['seeds']} {tr['msg'][:40]}")
        print(f"    结论：{t['title']}")
        if t["advice"]:
            print(f"    下一步：{t['advice']}")

    if data.get("verdict_counts"):
        counts = data["verdict_counts"]
        pairs = "、".join(
            f"{k} {v}" for k, v in sorted(counts.items(), key=lambda kv: -kv[1])
        )
        print(f"\n== 汇总 ==\n  共 {len(data['torrents'])} 个种子：{pairs}")

    print("\n== 结论 ==")
    print("  " + str(data["verdict"]) + "：" + str(data["summary"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
