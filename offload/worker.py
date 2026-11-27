"""Worker：状态机推进器（qB 下载 → 上传），3s tick。

职责
- 把 pending 任务提交给 qB
- 批量轮询 qB 进度（只取 torrents/info，不拉 files）
- 完成判定 → 停止做种 → 转 uploading → 交给 Uploader
- 磁力元数据超时止损、error/missingFiles 失败判定
- 启动对账：下载中任务 hash 丢失 → 按配置重下；上传中任务目录丢失 → 重下或失败
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from pathlib import Path
from typing import Optional

from . import util
from .config import Config
from .db import (
    ACTIVE_STATUSES,
    DB,
    DOWNLOADING,
    DONE,
    FAILED,
    KIND_MAGNET,
    KIND_TORRENT,
    KIND_URL,
    PENDING,
    UPLOADING,
    Task,
)
from .notify import Notifier
from .qb import (
    PUBLIC_TRACKERS,
    QBError,
    QBittorrent,
    QBRejected,
    TorrentInfo,
    magnet_hash,
    torrent_infohash,
)
from .torrent_check import (
    V_METADATA,
    V_NO_SOURCE,
    V_TRACKER_DEAD,
    V_UNREACHABLE,
    HealthReport,
    check as check_health,
    format_no_speed_advice,
    missing_trackers,
)
from .uploader import Uploader
from .webdav import WebDAV

LOG = logging.getLogger("offload.worker")

# 下载中任务在 qB 里"消失"多久之后才按 on_missing_files 处理（防误杀刚提交的任务）
MISSING_GRACE_SEC = 60
# 终态记录裁剪间隔（常驻进程里 DB 不能无限增长）
PRUNE_INTERVAL_SEC = 1200
# 提交任务失败后的宽限期：qB 短暂不可达时排队任务不能被判死
SUBMIT_FAIL_GRACE_SEC = 300
# 宽限期内重试提交的最大退避（首次 5s，逐次翻倍，封顶 60s）
SUBMIT_MAX_BACKOFF_SEC = 60
# 首次种子体检的时刻（提交后 qB 要 announce 一次才拿得到做种数）
HEALTH_FIRST_SEC = 30
# 后续体检间隔：只在"长时间 0 速度"时做，避免每 3s 逐个拉 trackers
HEALTH_INTERVAL_SEC = 300


class Worker:
    def __init__(
        self,
        cfg: Config,
        db: DB,
        qb: QBittorrent,
        dav: WebDAV,
        notifier: Notifier,
    ) -> None:
        self.cfg = cfg
        self.db = db
        self.qb = qb
        self.dav = dav
        self.notifier = notifier
        self.uploader = Uploader(cfg, db, dav)
        # "开始上传"通知要带上远端目录，而远端目录在上传流水线内部才确定
        self.uploader.on_remote_ready = self._notify_upload_started
        # 磁力首次进入 active 的时刻（仅内存，重启后从头计时可接受）
        self._active_since: dict[str, float] = {}
        # 下载中任务在 qB 里查不到的时刻（同上，仅内存）
        self._missing_since: dict[str, float] = {}
        # 下载停滞计时：task_id → (上次进度量, 上次变化时刻)
        self._stall_since: dict[str, tuple[float, float]] = {}
        # 种子体检：task_id → (上次体检时刻, 上次结论)
        self._health_at: dict[str, float] = {}
        self._health: dict[str, HealthReport] = {}
        # "全网 0 做种者"从何时开始持续（用于 no_source_timeout_sec 提前止损）
        self._no_source_since: dict[str, float] = {}
        # 已补过公共 tracker 的任务（一次性，别每轮重打 qB）
        self._trackers_fixed: set[str] = set()
        # 已下发过"暂停"的下载任务（避免每轮 tick 都 stop 一次）
        self._paused_synced: set[str] = set()
        # 上一次体检的结论（用于"结论变了才再发消息"）
        self._health_verdict: dict[str, str] = {}
        self._last_prune: float = time.monotonic()
        # 任务首次提交失败的时刻（宽限期用，仅内存）
        self._submit_fails: dict[str, float] = {}
        # 下次允许重试提交的时刻（指数退避，避免 qB 不可达时每 3s 打一次并刷日志）
        self._submit_next: dict[str, float] = {}
        self._submit_attempts: dict[str, int] = {}
        # 上传是后台任务：不能阻塞 tick（大任务要传几小时，期间仍需轮询下载进度）
        self._upload_tasks: dict[str, asyncio.Task] = {}
        # 上传速度采样：task_id → (上次已传字节, 上次时刻)
        self._upload_rate: dict[str, tuple[int, float]] = {}
        # qB 轮询失败的降频日志状态（qB 长时间挂掉时别把 journald 刷满）
        self._poll_warn_count: int = 0
        self._poll_warn_next: float = 0.0
        self._running = False
        self._stop = asyncio.Event()

    # ------------------------------------------------------------------ loop
    async def run(self) -> None:
        self._running = True
        await self.reconcile()
        LOG.info("worker 启动：tick=%ss", self.cfg.daemon.poll_interval_sec)
        while not self._stop.is_set():
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception:
                LOG.exception("worker tick 异常（下一轮继续）")
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.cfg.daemon.poll_interval_sec)
            except asyncio.TimeoutError:
                pass

    def stop(self) -> None:
        self._stop.set()

    async def shutdown(self) -> None:
        """取消在跑的上传任务（本地文件保留，重启后幂等续传）。"""
        self._stop.set()
        for tid, t in list(self._upload_tasks.items()):
            t.cancel()
        for t in list(self._upload_tasks.values()):
            try:
                await t
            except (asyncio.CancelledError, Exception):
                pass
        self._upload_tasks.clear()

    @property
    def progress(self) -> dict[str, tuple[int, int]]:
        return self.uploader.progress

    def upload_live_ids(self) -> set[str]:
        """正在跑上传的任务 id（bot 面板用来区分"正在传"与"排队等位置"）。"""
        return {tid for tid, t in self._upload_tasks.items() if not t.done()}

    def upload_stats(self) -> dict[str, tuple[int, int, int]]:
        """task_id → (已传字节, 总字节, 速度字节/秒)。

        速度靠两次采样之间取差分：uploader 只记字节数（它不知道时间基准）。
        每轮 tick 采样一次，面板打开时读到的才是"当前速度"而不是 0。
        """
        if not hasattr(self, "_upload_rate"):
            self._upload_rate = {}  # 测试里用 Worker.__new__ 直接构造的实例
        now = time.monotonic()
        out: dict[str, tuple[int, int, int]] = {}
        for tid, (done, total) in self.uploader.progress.items():
            prev = self._upload_rate.get(tid)
            if prev is None or now - prev[1] <= 0:
                speed = 0
            elif done < prev[0]:
                speed = 0  # 新一轮上传从 0 开始：别算成负速度
            else:
                speed = int((done - prev[0]) / (now - prev[1]))
            self._upload_rate[tid] = (done, now)
            out[tid] = (done, total, speed)
        for tid in [k for k in self._upload_rate if k not in self.uploader.progress]:
            self._upload_rate.pop(tid, None)
        return out

    # ------------------------------------------------------------------ tick
    async def tick(self) -> None:
        await self._submit_pending()
        await self._poll_downloading()
        await self._run_uploading()
        self._maybe_prune()

    # ------------------------------------------------------------------ ui actions
    #
    # 交互式面板（offload/ui.py + bot 回调）通过这四个方法改状态。它们都只做
    # "一次明确的动作"，不做轮询判断——状态机仍由 tick 推进，避免两处逻辑打架。

    async def pause_task(self, task: Task) -> tuple[bool, str]:
        """暂停：下载中 → 与 qB 同步 stop；上传中 → 掐掉在跑的上传。

        暂停只置 `paused=1`，不换 status（换回 pending 会被 tick 重新提交）。
        计时器一起清掉：否则暂停几小时再继续，会被"停滞超时/无源超时"立刻判死。
        """
        task = self.db.get_task(task.id) or task
        if task.status not in ("downloading", "uploading"):
            return False, f"#{task.code} 当前是 {task.status}，不需要暂停"
        self.db.update_task(task.id, paused=1)
        self._paused_synced.add(task.id)
        self._stall_since.pop(task.id, None)
        self._active_since.pop(task.id, None)
        self._no_source_since.pop(task.id, None)
        self._health_at.pop(task.id, None)
        if task.status == "downloading" and task.qb_hash:
            try:
                await self.qb.stop([task.qb_hash])
            except Exception as exc:
                # 失败要撤掉标记：否则 _keep_paused 看到 id 已在集合里会直接跳过，
                # qB 侧就永远没人补停了（与 _keep_paused 自己的重试语义保持一致）
                self._paused_synced.discard(task.id)
                LOG.warning("暂停 %s：qB stop 失败（下一轮自动补停）：%s", task.code, util.redact(str(exc)))
                return True, f"已暂停 #{task.code}（qB 侧停止失败，稍后会自动补停：{util.redact(str(exc))}）"
            return True, f"已暂停 #{task.code}（qB 已停止下载，进度保留）"
        # uploading：取消后台任务；uploader 捕获 CancelledError 直接退出，
        # 已传文件在 DB 里留有记录，继续时按 PROPFIND 幂等跳过
        self._cancel_upload_task(task.id)
        return True, f"已暂停 #{task.code} 的上传（已传文件保留，继续时会自动跳过）"

    async def resume_task(self, task: Task) -> tuple[bool, str]:
        task = self.db.get_task(task.id) or task
        if not task.paused:
            return False, f"#{task.code} 没有处于暂停状态"
        self.db.update_task(task.id, paused=0)
        self._paused_synced.discard(task.id)
        # 重新计时：暂停期间的"0 速度"不能算进停滞/无源超时
        self._stall_since.pop(task.id, None)
        self._active_since.pop(task.id, None)
        self._no_source_since.pop(task.id, None)
        self._health_at.pop(task.id, None)
        if task.status == "downloading" and task.qb_hash:
            try:
                await self.qb.start([task.qb_hash])
            except Exception as exc:
                LOG.warning("继续 %s：qB start 失败（下一轮会重试）：%s", task.code, util.redact(str(exc)))
                return False, f"继续 #{task.code} 失败：{util.redact(str(exc))}"
            return True, f"已继续下载 #{task.code}"
        if task.status == "uploading":
            return True, f"已继续上传 #{task.code}（稍后自动开始，已传文件会跳过）"
        return True, f"已继续 #{task.code}"

    async def cancel_task(self, task: Task, *, keep_files: bool) -> tuple[bool, str]:
        """取消任务。

        - keep_files=False：qB 条目 + 本地文件全删（原 /cancel 的行为）
        - keep_files=True 且下载中：转成"只上传已完成部分"（见 stop_and_upload_partial）
        - keep_files=True 且上传中/下载专用模式：保留本地文件，任务记为已取消
        """
        task = self.db.get_task(task.id) or task
        if task.status in ("done", "failed", "canceled"):
            return False, f"#{task.code} 已经是结束状态（{task.status}）"
        # 不管怎么取消，"只上传已完成部分"的清单都作废：留着会限制住之后
        # 任何路径的上传（甚至重下后的上传），只传上次完整的那几个文件
        self.db.delete_runtime(f"upload_only:{task.id}")
        if keep_files:
            if task.status == "downloading" and self.cfg.policy.upload_enabled:
                return await self.stop_and_upload_partial(task, reason="用户取消并保存已下载内容")
            self._cancel_upload_task(task.id)
            if task.qb_hash:
                try:
                    # deleteFiles=false：qB 条目删掉、磁盘文件留下
                    await self.qb.delete([task.qb_hash], delete_files=False)
                except Exception as exc:
                    LOG.warning("取消 %s：qB 删除失败（忽略）：%s", task.code, util.redact(str(exc)))
            canceled = self.db.set_status(
                task.id,
                FAILED if task.status == "uploading" else "canceled",
                error="已取消，本地文件保留（控制台可重试上传）" if task.status == "uploading" else "",
            )
            await self.notifier.event("canceled", canceled)
            await self.notifier.finalize(canceled)
            return True, (
                f"已取消 #{task.code} 的上传，本地文件保留"
                "（控制台可重试上传，远端已传的会自动跳过）"
                if task.status == "uploading"
                else f"已取消 #{task.code}，本地文件保留在 {task.dir or '—'}"
            )
        self._cancel_upload_task(task.id)
        if task.qb_hash:
            try:
                await self.qb.delete([task.qb_hash], delete_files=True)
            except Exception as exc:
                LOG.warning("取消 %s：qB 删除失败（忽略）：%s", task.code, util.redact(str(exc)))
        if task.dir:
            try:
                util.safe_rmtree(self.cfg.qbittorrent.save_path, task.dir)
            except Exception as exc:
                LOG.warning("取消 %s：本地清理失败（忽略）：%s", task.code, util.redact(str(exc)))
        if task.kind == KIND_TORRENT:
            util.remove_torrent_source(task.source, self.cfg.daemon.data_dir)
        canceled = self.db.set_status(task.id, "canceled")
        await self.notifier.event("canceled", canceled)
        await self.notifier.finalize(canceled)
        return True, f"已取消 #{task.code}，本地文件已清理"

    async def stop_and_upload_partial(self, task: Task, *, reason: str) -> tuple[bool, str]:
        """停在当前进度，只把**已经完整**的文件送去上传。

        现场问题（磁力 99% 卡死）的正解：最后几个分片全网没人做种时，qB 永远
        到不了 100%，任务也就永远进不了上传。这里按 qB 的文件清单挑出
        `progress≈1` 的文件（未完成的那些还有 `.!qB` 后缀或分片不全），
        停掉种子并只上传这些；其余文件留在本地，不阻塞任务收尾。

        单文件种子差最后几个分片时通常**一个完整文件都没有**——那就老实
        告诉用户"保存也传不上去"，让他决定继续等还是删除，别假装成功。
        """
        task = self.db.get_task(task.id) or task
        if task.status != "downloading" or not task.qb_hash:
            return False, f"#{task.code} 不在下载阶段，无法按当前进度保存"
        try:
            rows = await self.qb.torrent_files(task.qb_hash)
        except Exception as exc:
            return False, f"读取 qB 文件清单失败：{util.redact(str(exc))}"
        complete: list[tuple[int, dict]] = []
        for idx, row in enumerate(rows):
            try:
                prog = float(row.get("progress", 0.0) or 0.0)
            except (TypeError, ValueError):
                prog = 0.0
            if prog >= 0.9999 and int(row.get("priority", 1) or 0) != 0:
                complete.append((idx, row))
        if not complete:
            return False, (
                f"#{task.code} 目前没有任何完整文件（单文件种子只差最后几个分片），"
                "保存也传不上去。可以继续等有源，或直接删除。"
            )
        rels: list[str] = []
        total = 0
        for _idx, row in complete:
            name = str(row.get("name", "") or "").replace("\\", "/")
            if not name:
                continue
            rels.append(name)
            try:
                total += int(row.get("size", 0) or 0)
            except (TypeError, ValueError):
                pass
        if not rels:
            return False, f"#{task.code} 读取到的文件名为空，无法确定要上传什么"
        # 先停再落库：停不下来时 qB 还在写文件，上传会读到写了一半的内容
        try:
            await self.qb.stop([task.qb_hash])
        except Exception as exc:
            LOG.warning("按当前进度保存 %s：qB stop 失败（继续尝试上传）：%s", task.code, util.redact(str(exc)))
        self.db.update_task(task.id, paused=0)
        uploading = self.db.set_status(
            task.id,
            UPLOADING,
            expect=(DOWNLOADING,),
            total_bytes=total or task.total_bytes,
            name=task.name or "",
            error="",
        )
        if uploading.status != UPLOADING:
            return False, f"#{task.code} 状态已变为 {uploading.status}，未转入上传"
        # 清单在确认转入 uploading 之后再落库：写早了的话，撞上取消竞态
        # 会给非上传态的任务留下没人清理的孤儿键
        self.db.set_runtime(f"upload_only:{task.id}", json.dumps(rels, ensure_ascii=False))
        LOG.info(
            "任务 %s 按当前进度收尾（%s）：上传 %d 个完整文件，共 %s，跳过 %d 个未完成文件",
            task.code, reason, len(rels), util.fmt_bytes(total), len(rows) - len(rels),
        )
        await self.notifier.event("partial", uploading, extra=f"{len(rels)} 个文件，{util.fmt_bytes(total)}")
        return True, (
            f"已停在当前进度：上传 {len(rels)} 个完整文件（{util.fmt_bytes(total)}），"
            f"跳过 {len(rows) - len(rels)} 个未完成文件。"
        )

    def _cancel_upload_task(self, task_id: str) -> None:
        t = self._upload_tasks.get(task_id)
        if t is not None and not t.done():
            t.cancel()

    # ------------------------------------------------------------------ submit
    async def _submit_pending(self) -> None:
        now = time.monotonic()
        for task in self.db.list_tasks(statuses=(PENDING,), limit=0, newest_first=False):
            if self._submit_next.get(task.id, 0.0) > now:
                continue  # 退避中：qB 还没恢复，别每轮都打一次
            try:
                await self.submit(task)
                self._submit_fails.pop(task.id, None)
                self._submit_next.pop(task.id, None)
            except Exception as exc:
                # qB 重启/短暂不可达时不能让排队任务立刻判死：
                # 首次失败只警告并记时，超过宽限期才标 failed；
                # 期间按指数退避重试（3s tick 下不至于每 3 秒刷一条完整警告）
                first = self._submit_fails.setdefault(task.id, now)
                waited = now - first
                if waited <= SUBMIT_FAIL_GRACE_SEC:
                    delay = min(
                        SUBMIT_MAX_BACKOFF_SEC,
                        5.0 * (2 ** min(6, self._submit_attempts.get(task.id, 0))),
                    )
                    self._submit_attempts[task.id] = self._submit_attempts.get(task.id, 0) + 1
                    # 退避不能越过宽限期的终点：到点必须再试一次，好让"确实坏"的任务按时判死
                    self._submit_next[task.id] = min(now + delay, first + SUBMIT_FAIL_GRACE_SEC + 1)
                    LOG.warning(
                        "提交任务 %s 暂未成功（%.0fs 后重试，%.0fs 后仍失败才判失败）：%s",
                        task.code,
                        delay,
                        SUBMIT_FAIL_GRACE_SEC - waited,
                        util.redact(str(exc)),
                    )
                    continue
                LOG.error("提交任务 %s 失败：%s", task.code, util.redact(str(exc)))
                self._submit_fails.pop(task.id, None)
                self._submit_next.pop(task.id, None)
                self._submit_attempts.pop(task.id, None)
                failed = self.db.set_status(
                    task.id, FAILED, expect=(PENDING,), error=f"提交失败: {util.redact(str(exc))}"
                )
                if failed.status != FAILED:
                    continue
                await self.notifier.event("failed", failed)
                await self.notifier.finalize(failed)

    async def submit(self, task: Task) -> Task:
        """把任务交给 qB：每个任务一个独立 savepath（save_path/<短号>），
        保证上传扫描只看到本任务的文件，也让清理与迁移互不牵连。"""
        task_dir = task_dir_for(self.cfg, task)
        Path(task_dir).mkdir(parents=True, exist_ok=True)
        if task.kind == KIND_MAGNET:
            try:
                await self.qb.add_magnet(
                    task.source,
                    save_path=task_dir,
                    category=self.cfg.qbittorrent.category,
                    root_folder=True,
                )
            except QBRejected as exc:
                # 最常见原因：qB 里已经有这个种子（上次提交后进程被杀、或用户重复提交）。
                # 此时不该判失败——直接认领已有条目继续推进。
                want = magnet_hash(task.source)
                infos = await self.qb.torrents_info([want]) if want else []
                if not infos:
                    raise
                LOG.info("qB 已有该磁力（%s），复用现有条目继续", exc)
                return await self._adopt_existing(task, infos[0], task_dir)
        elif task.kind == KIND_URL:
            try:
                await self.qb.add_url(
                    task.source,
                    save_path=task_dir,
                    category=self.cfg.qbittorrent.category,
                    root_folder=True,
                )
            except QBRejected as exc:
                # 直链重复（崩溃后重跑）时 qB 也回 "Fails."，按独占 savepath 认出已有条目
                info = await self._find_by_task_dir(task_dir)
                if info is None:
                    raise
                LOG.info("qB 已有该直链任务（%s），复用现有条目继续", exc)
                return await self._adopt_existing(task, info, task_dir)
        elif task.kind == KIND_TORRENT:
            # source 里存种子文件的落盘路径（bot 收到文件时已写进 data_dir/torrents/）
            torrent_path = Path(task.source)
            if not torrent_path.is_file():
                raise QBError(f"种子文件不存在：{torrent_path}")
            raw = torrent_path.read_bytes()
            try:
                await self.qb.add_torrent_file(
                    raw,
                    torrent_path.name,
                    save_path=task_dir,
                    category=self.cfg.qbittorrent.category,
                )
            except QBRejected as exc:
                # 重复种子（崩溃后重跑/用户重发）：先用 infohash 查，再退回独占 savepath 认领
                want = torrent_infohash(raw)
                infos = await self.qb.torrents_info([want]) if want else []
                info = infos[0] if infos else await self._find_by_task_dir(task_dir)
                if info is None:
                    raise
                LOG.info("qB 已有该种子文件任务（%s），复用现有条目继续", exc)
                return await self._adopt_existing(task, info, task_dir)
        else:
            raise QBError(f"不支持的任务类型：{task.kind}")

        task = self.db.update_task(task.id, dir=task_dir)
        task = self.db.set_status(task.id, DOWNLOADING, expect=(PENDING,))
        if task.status != DOWNLOADING:
            LOG.info("任务 %s 提交期间被改为 %s，不再推进", task.code, task.status)
            return task
        await self.notifier.event("started", task)
        # hash 稍后在轮询里绑定（qB 添加后可能延迟出现）
        return task

    async def _adopt_existing(self, task: Task, info: TorrentInfo, task_dir: str) -> Task:
        """qB 里已存在该种子（重复提交 / 崩溃后重跑）：绑定它，按现有进度推进。"""
        patch: dict = {"dir": task_dir, "qb_hash": info.hash.lower()}
        if info.name and not task.name:
            patch["name"] = info.name
        if info.size:
            patch["total_bytes"] = info.size
        for other in self.db.list_tasks(limit=0):
            if (
                other.id != task.id
                and other.qb_hash
                and other.qb_hash.lower() == info.hash.lower()
            ):
                # 另一条记录已经认领了这个种子 → 这条直接失败，避免两任务抢同一个 savepath
                LOG.warning("任务 %s 的磁力已被任务 %s 占用", task.code, other.code)
                failed = self.db.set_status(
                    task.id,
                    FAILED,
                    expect=(PENDING,),
                    error=f"该链接已在任务 #{other.code} 中，请发 /menu 查看",
                )
                if failed.status != FAILED:
                    return failed
                await self.notifier.event("failed", failed)
                await self.notifier.finalize(failed)
                return failed
        task = self.db.update_task(task.id, **patch)
        task = self.db.set_status(task.id, DOWNLOADING, expect=(PENDING,))
        LOG.info("任务 %s 复用 qB 已有条目 %s（state=%s）", task.code, info.hash[:12], info.state)
        if task.status != DOWNLOADING:
            return task
        await self._align_save_path(info, task_dir)
        await self.notifier.event("started", task)
        return task

    async def _find_by_task_dir(self, task_dir: str) -> Optional[TorrentInfo]:
        """在 qB 里找 savepath 等于本任务独占目录的条目（.torrent/直链没有 hash 可查）。"""
        try:
            infos = await self.qb.torrents_info()
        except Exception as exc:
            LOG.debug("按 savepath 认领失败（读取 qB 状态异常）：%s", util.redact(str(exc)))
            return None
        norm = os.path.normpath(task_dir)
        for info in infos:
            if info.save_path and os.path.normpath(info.save_path) == norm:
                return info
        return None

    async def _align_save_path(self, info: TorrentInfo, task_dir: str) -> None:
        """认领的种子若存在旧 savepath（换机/迁移后路径变了），把 qB 的文件搬到本任务目录，
        否则文件落在别处、上传扫描会看到空目录。"""
        if not info.save_path:
            return
        if os.path.normpath(info.save_path) == os.path.normpath(task_dir):
            return
        LOG.info("对齐保存路径：%s → %s（hash=%s）", info.save_path, task_dir, info.hash[:12])
        try:
            await self.qb.set_location([info.hash], task_dir)
        except Exception as exc:
            LOG.warning("对齐保存路径失败（不影响后续，若上传扫描不到文件会自动重下）：%s",
                        util.redact(str(exc)))

    # ------------------------------------------------------------------ poll
    async def _poll_downloading(self) -> None:
        tasks = self.db.list_tasks(statuses=(DOWNLOADING,), limit=0, newest_first=False)
        if not tasks:
            return

        hashes = [t.qb_hash for t in tasks if t.qb_hash]
        try:
            # 有未绑定 hash 的任务时必须拉全表，否则它们永远匹配不上
            need_all = any(not t.qb_hash for t in tasks)
            infos = await self.qb.torrents_info(None if need_all else hashes)
        except Exception as exc:
            # qB 重启期间每 3s 打一条完整警告会刷满 journald：首条立即报，之后降频
            now = time.monotonic()
            silent_until = self._poll_warn_next
            if now >= silent_until:
                self._poll_warn_count += 1
                delay = min(600.0, 30.0 * (2 ** min(5, self._poll_warn_count - 1)))
                self._poll_warn_next = now + delay
                LOG.warning(
                    "qB 轮询失败（每 %.0fs 最多提示一次）：%s",
                    delay,
                    util.redact(str(exc)),
                )
            else:
                LOG.debug("qB 轮询失败（静默中）：%s", util.redact(str(exc)))
            return
        self._poll_warn_count = 0
        self._poll_warn_next = 0.0
        by_hash = {i.hash.lower(): i for i in infos}

        # 还没绑定 hash 的任务：按磁力 btih 或名字匹配
        unbound = [t for t in tasks if not t.qb_hash]
        if unbound:
            await self._bind_hashes(unbound, infos)

        refreshed = {t.id: t for t in self.db.list_tasks(statuses=(DOWNLOADING,), limit=0, newest_first=False)}
        for task in refreshed.values():
            if not task.qb_hash:
                continue
            info = by_hash.get(task.qb_hash.lower())
            if info is None:
                # qB 里没有：可能刚提交还没出现，也可能被人手动删了。
                # 给 60s 宽限（submit 后 qB 才建条目），超时就按 on_missing_files 处理。
                # 暂停的任务同样要查：qB 里的条目被人删了的话，"暂停"也保不住文件。
                since = self._missing_since.setdefault(task.id, time.monotonic())
                if time.monotonic() - since > MISSING_GRACE_SEC:
                    self._missing_since.pop(task.id, None)
                    await self._redownload(task, reason="qB 中找不到该任务")
                continue
            self._missing_since.pop(task.id, None)
            if task.paused:
                # 暂停中：不判停滞/不判无源/不推进状态，只保证 qB 侧确实是停的
                # （qB 重启/认领条目后可能偷偷恢复了下载）
                await self._keep_paused(task)
                continue
            await self._handle_info(task, info)

    async def _bind_hashes(self, tasks: list[Task], infos: list[TorrentInfo]) -> None:
        """把任务和 qB 里的种子对上：优先按磁力 btih，其次按任务的独立 savepath。

        （.torrent 文件没有 btih 可用，靠 savepath 唯一性识别——submit 时每个任务
        都有自己的 downloads/<短号> 目录。）
        """
        candidates = {i.hash.lower(): i for i in infos}
        known = {t.qb_hash.lower() for t in self.db.list_tasks(limit=0) if t.qb_hash}
        for task in tasks:
            info = None
            want = magnet_hash(task.source) if task.kind == KIND_MAGNET else ""
            if want:
                info = candidates.get(want)
            if info is None and task.dir:
                task_dir_norm = os.path.normpath(task.dir)
                for cand in infos:
                    if cand.hash.lower() in known:
                        continue
                    if cand.save_path and os.path.normpath(cand.save_path) == task_dir_norm:
                        info = cand
                        break
            if info is None:
                # 极新任务：qB 可能还没返回，下一轮再说
                continue
            self.db.update_task(task.id, qb_hash=info.hash.lower(), name=task.name or info.name)
            known.add(info.hash.lower())
            LOG.info("任务 %s 绑定 qB hash=%s（%s）", task.code, info.hash[:12], info.state)

    async def _keep_paused(self, task: Task) -> None:
        """暂停中的下载任务：确保 qB 侧也是停的，并清空所有超时计时。

        只在内存里记一个"已下发过"的集合，避免每 3s 打一次 qB；
        qB 重启后条目可能处于 running，这时补一次 stop。
        """
        self._stall_since.pop(task.id, None)
        self._active_since.pop(task.id, None)
        self._no_source_since.pop(task.id, None)
        if task.id in self._paused_synced:
            return
        self._paused_synced.add(task.id)
        try:
            await self.qb.stop([task.qb_hash])
        except Exception as exc:
            # 失败就把标记撤掉，下一轮再试（不抛，不影响其它任务）
            self._paused_synced.discard(task.id)
            LOG.debug("暂停任务 %s 同步 qB stop 失败（下一轮重试）：%s", task.code, util.redact(str(exc)))

    async def _handle_info(self, task: Task, info: TorrentInfo) -> None:
        # 记下名字与磁盘上的真实目录
        patch: dict = {}
        if not task.name and info.name:
            patch["name"] = info.name
        if info.size and not task.total_bytes:
            patch["total_bytes"] = info.size
        # 目录永远由 submit 决定（save_path/<短号>），qB 只在这个目录下建子目录，
        # 所以不根据 content_path 覆盖 task.dir（否则会漏掉单文件种子的根层文件）。
        if patch:
            task = self.db.update_task(task.id, **patch)

        if info.errored:
            LOG.error("任务 %s qB 状态异常：%s", task.code, info.state)
            failed = self.db.set_status(
                task.id, FAILED, expect=(DOWNLOADING,), error=f"下载失败（qB 状态 {info.state}）"
            )
            if failed.status == FAILED:
                await self.notifier.event("failed", failed)
                await self.notifier.finalize(failed)
                await self._safe_delete_qb(task)
            return

        # 磁力元数据阶段超时止损
        if info.meta_stalled:
            since = self._active_since.setdefault(task.id, time.monotonic())
            if time.monotonic() - since > self.cfg.policy.magnet_timeout_sec:
                LOG.warning("任务 %s 磁力 %ss 无元数据，自动止损", task.code, self.cfg.policy.magnet_timeout_sec)
                failed = self.db.set_status(
                    task.id,
                    FAILED,
                    expect=(DOWNLOADING,),
                    error=f"磁力无源：{self.cfg.policy.magnet_timeout_sec}s 内未获取到元数据",
                )
                if failed.status == FAILED:
                    await self.notifier.event("failed", failed)
                    await self.notifier.finalize(failed)
                    await self._safe_delete_qb(task)
            return
        self._active_since.pop(task.id, None)

        # 进度通知
        if info.size:
            await self.notifier.push_progress(
                task,
                done_bytes=max(0, info.size - info.amount_left),
                total_bytes=info.size,
                speed=info.dlspeed,
                eta=info.eta,
            )

        # 停滞止损：冷门种子常年 0 速度会永久占着 active 名额（并挡住后续任务）
        if await self._check_stall(task, info):
            return

        # 已经下完：直接收尾，不必再体检（否则会在完成前多发一条"已下载完成"的体检消息）
        if info.completed:
            await self._finish_download(task, info)
            return

        # 种子体检：提交后做一次，之后只在"没速度"时按 5 分钟复查
        if await self._maybe_health(task, info):
            return

    # ------------------------------------------------------------------ health
    async def _maybe_health(self, task: Task, info: TorrentInfo) -> bool:
        """按需做种子体检；返回是否已因"确实无资源"被判失败。

        时机：首次在提交后 HEALTH_FIRST_SEC 做一次（qB 得先 announce 才拿得到做种数），
        结果直接推给用户——这就是"提交种子后看看有没有做种"；之后只在**没速度**时
        按 HEALTH_INTERVAL_SEC 复查，避免每轮 tick 都拉一次 trackers（额外往返 + 可能
        上百行 JSON）。
        """
        now = time.monotonic()
        if task.id not in self._health:
            # 首次：锚定时间，等 qB announce 回来再判（否则一定是"0 做种"的误报）
            anchor = self._health_at.setdefault(task.id, now)
            if now - anchor < HEALTH_FIRST_SEC:
                return False
        else:
            stuck = info.dlspeed == 0 and not info.completed and not info.queued
            if not stuck or now - self._health_at.get(task.id, 0.0) < HEALTH_INTERVAL_SEC:
                return False

        report = await self._health_of(task, info)
        self._health_at[task.id] = now
        self._health[task.id] = report

        prev = self._health_verdict.get(task.id)
        if prev != report.verdict:
            # 首检必发；之后只在结论变化时再发（含"恢复了"），最多 5 分钟一条，不会刷屏
            self._health_verdict[task.id] = report.verdict
            await self.notifier.event("health", task, health=report.format(code=task.code))

        # 一次性补齐公共 tracker + 重新 announce（种子自带的 tracker 不动）
        if (
            self.cfg.policy.tracker_autofix
            and task.id not in self._trackers_fixed
            and report.verdict in (V_METADATA, V_UNREACHABLE, V_TRACKER_DEAD, V_NO_SOURCE)
        ):
            self._trackers_fixed.add(task.id)
            await self._autofix_trackers(task, report)

        # "确实没资源"提前止损：默认 15 分钟，比 stall_timeout_sec(24h) 快得多
        limit = self.cfg.policy.no_source_timeout_sec
        if report.definitive_dead and limit and report.progress < 0.001:
            since = self._no_source_since.setdefault(task.id, now)
            if now - since >= limit:
                self._no_source_since.pop(task.id, None)
                LOG.warning("任务 %s %ss 持续无做种者，自动判失败", task.code, limit)
                failed = self.db.set_status(
                    task.id,
                    FAILED,
                    expect=(DOWNLOADING,),
                    error=f"{format_no_speed_advice(report)}：{limit}s 内没有任何做种者，"
                    "换个来源或稍后重试",
                )
                if failed.status == FAILED:
                    await self.notifier.event("failed", failed)
                    await self.notifier.finalize(failed)
                    await self._safe_delete_qb(task)
                return True
        else:
            self._no_source_since.pop(task.id, None)
        return False

    async def _health_of(self, task: Task, info: TorrentInfo) -> HealthReport:
        """体检失败不能影响状态机：异常降级成一条"读不到"的报告。"""
        try:
            return await check_health(self.qb, task.qb_hash or info.hash)
        except Exception as exc:
            LOG.debug("种子体检失败（忽略）：%s", util.redact(str(exc)))
            report = HealthReport(qb_hash=task.qb_hash or info.hash, name=info.name, state=info.state)
            report.notes.append("体检失败：" + util.redact(str(exc)))
            return report

    async def _autofix_trackers(self, task: Task, report: HealthReport) -> None:
        try:
            extra = missing_trackers(report, PUBLIC_TRACKERS)
            if extra:
                await self.qb.add_trackers(task.qb_hash, extra)
                LOG.info("任务 %s 补 %d 个公共 tracker（原有 tracker 保留）", task.code, len(extra))
            await self.qb.reannounce([task.qb_hash])
            report.notes.append("已补公共 tracker 并重新 announce")
        except Exception as exc:
            LOG.debug("补 tracker 失败（忽略）：%s", util.redact(str(exc)))

    def health_of(self, task_id: str) -> Optional[HealthReport]:
        return self._health.get(task_id)

    async def _check_stall(self, task: Task, info: TorrentInfo) -> bool:
        """下载长时间无任何字节进展 → 判失败（0 = 不限）。返回是否已判死。"""
        limit = self.cfg.policy.stall_timeout_sec
        if not limit or info.completed:
            self._stall_since.pop(task.id, None)
            return False
        done = max(0, info.size - info.amount_left)
        now = time.monotonic()
        state = self._stall_since.get(task.id)
        if state is None or done > state[0]:
            self._stall_since[task.id] = (done, now)
            return False
        if now - state[1] < limit:
            return False
        self._stall_since.pop(task.id, None)
        LOG.warning(
            "任务 %s 下载停滞 %d 秒（%.1f%%，qB state=%s），自动判失败",
            task.code, limit, 100.0 * done / info.size if info.size else 0, info.state,
        )
        failed = self.db.set_status(
            task.id,
            FAILED,
            expect=(DOWNLOADING,),
            error=f"下载停滞：{limit}s 内没有新数据（当前 {util.pct(done, info.size)}）",
        )
        if failed.status == FAILED:
            await self.notifier.event("failed", failed)
            await self.notifier.finalize(failed)
            await self._safe_delete_qb(task)
        return True

    async def _finish_download(self, task: Task, info: TorrentInfo) -> None:
        try:
            await self.qb.stop([task.qb_hash])
        except Exception as exc:
            LOG.debug("停止做种失败（不影响上传）：%s", util.redact(str(exc)))

        if not self.cfg.policy.upload_enabled:
            # 上传链路整体关闭（网盘侧不可写时的过渡用法）：下载完就收尾，
            # 本地文件按"不删"处理——删了就没地方去了。
            done = self.db.set_status(
                task.id,
                DONE,
                expect=(DOWNLOADING,),
                total_bytes=info.size or task.total_bytes,
                name=task.name or info.name,
                error="",
            )
            if done.status != DONE:
                LOG.debug("任务 %s 下载完成时已被改为 %s", task.code, done.status)
                return
            LOG.info(
                "任务 %s 下载完成（%s），已按 policy.upload_enabled=false 收尾（本地保留在 %s）",
                task.code,
                util.fmt_bytes(done.total_bytes),
                task.dir or "—",
            )
            await self.notifier.event("download_only", done)
            await self.notifier.finalize(done)
            return

        # 用户可能在 stop 的 await 期间取消：条件写保证 canceled 不被覆盖
        task = self.db.set_status(
            task.id,
            UPLOADING,
            expect=(DOWNLOADING,),
            total_bytes=info.size or task.total_bytes,
            name=task.name or info.name,
        )
        if task.status != UPLOADING:
            LOG.debug("任务 %s 下载完成时已被改为 %s，不再转入上传", task.code, task.status)
            return
        LOG.info("任务 %s 下载完成（%s），转入上传", task.code, util.fmt_bytes(task.total_bytes))
        await self.notifier.event("download_done", task)

    # ------------------------------------------------------------------ upload
    async def _run_uploading(self) -> None:
        if not self.cfg.policy.upload_enabled:
            # 上传关闭时不该有任何任务卡在 uploading；真有（从启用状态迁移过来的）
            # 就按"下载已完成、本地保留"收尾，避免它们永远挂着。
            for task in self.db.list_tasks(statuses=(UPLOADING,), limit=0, newest_first=False):
                done = self.db.set_status(
                    task.id, DONE, expect=(UPLOADING,), error=""
                )
                if done.status == DONE:
                    LOG.info("任务 %s 上传已关闭，按完成收尾（本地保留）", done.code)
                    await self.notifier.event("download_only", done)
                    await self.notifier.finalize(done)
            return
        # 清理已结束的后台上传任务
        for tid in [k for k, t in self._upload_tasks.items() if t.done()]:
            t = self._upload_tasks.pop(tid)
            exc = t.exception() if not t.cancelled() else None
            if exc:
                LOG.error("后台上传任务异常：%s", util.redact(str(exc)))

        limit = max(1, self.cfg.policy.max_concurrent_uploads)
        # 每轮采样一次上传速度：面板取的是"两次采样之间的差分"，只在用户点按钮时
        # 顺带采样会让"传了 5 分钟"显示成 0B/s（第一次没有基线）
        self.upload_stats()
        for task in self.db.list_tasks(statuses=(UPLOADING,), limit=0, newest_first=False):
            if task.paused:
                # 暂停的上传：不推进、不计并发（继续时由 resume_task 起后台任务）
                if task.id in self._upload_tasks or task.id in self.uploader.running:
                    prog = self.uploader.progress.get(task.id)
                    if prog:
                        await self.notifier.push_progress(
                            task, done_bytes=prog[0], total_bytes=prog[1]
                        )
                continue
            prog = self.uploader.progress.get(task.id)
            if prog:
                # 上传阶段进度（节流由 Notifier 控制）；与下载阶段复用同一条进度消息
                await self.notifier.push_progress(
                    task, done_bytes=prog[0], total_bytes=prog[1]
                )
            if task.id in self._upload_tasks and not self._upload_tasks[task.id].done():
                continue
            if task.id in self.uploader.running:
                continue
            live = sum(1 for t in self._upload_tasks.values() if not t.done())
            if live >= limit:
                # 并发上传上限：其余任务留在 uploading，等有空位再起（不阻塞 tick）
                continue
            self._upload_tasks[task.id] = asyncio.create_task(
                # 只有存在上次上传留下的文件记录时才做幂等比对；
                # 首次上传不做逐文件 PROPFIND，省一轮往返
                self._upload_one(task, resume=bool(self.db.list_files(task.id))),
                name=f"upload:{task.code}",
            )

    def _maybe_prune(self) -> None:
        """常驻进程定期裁剪终态记录（默认每 20 分钟一次，按 ui.keep_terminal_tasks 保留）。"""
        keep = self.cfg.ui.keep_terminal_tasks
        if keep < 0:
            return
        now = time.monotonic()
        if now - self._last_prune < PRUNE_INTERVAL_SEC:
            return
        self._last_prune = now
        try:
            removed = self.db.prune_terminal(keep)
        except Exception as exc:
            LOG.warning("裁剪历史任务记录失败（忽略）：%s", util.redact(str(exc)))
            return
        if removed:
            LOG.info("已裁剪 %d 条历史任务记录（保留最近 %d 条）", removed, keep)
            # 体检缓存按 task_id 索引，任务记录被裁掉后这些键再也不会被访问
            live = {t.id for t in self.db.list_tasks(limit=0)}
            for cache in (
                self._health,
                self._health_at,
                self._health_verdict,
                self._no_source_since,
            ):
                for tid in [k for k in cache if k not in live]:
                    cache.pop(tid, None)
            self._trackers_fixed &= live
            self._paused_synced &= live
            for tid in [k for k in self._upload_rate if k not in live]:
                self._upload_rate.pop(tid, None)
        # 记录被删掉后，data_dir/torrents 下的种子副本可能成了孤儿
        try:
            sources = [t.source for t in self.db.list_tasks(limit=0) if t.kind == KIND_TORRENT]
            gone = util.sweep_torrent_sources(self.cfg.daemon.data_dir, sources)
            if gone:
                LOG.info("已清理 %d 个无人引用的种子副本", gone)
        except Exception as exc:
            LOG.warning("清理孤儿种子副本失败（忽略）：%s", util.redact(str(exc)))

    async def _notify_upload_started(self, task: Task) -> None:
        """上传流水线确定了远端目录之后调用：此时通知里才有真实的 → remote。"""
        current = self.db.get_task(task.id)
        await self.notifier.event("upload_started", current or task)

    async def _upload_one(self, task: Task, *, resume: bool) -> None:
        # 注意：这里不再发 upload_started——远端目录此刻还没确定，
        # 通知会显示 "→ —"。改由 uploader.on_remote_ready 在路径确定后发出。
        res = await self.uploader.run(task, resume=resume)
        if res.status == DONE:
            # 上传成功且本地已清理：把 qB 里的种子条目也删掉（文件已不存在，不勾 deleteFiles）
            if task.qb_hash:
                try:
                    await self.qb.delete([task.qb_hash], delete_files=False)
                except Exception as exc:
                    LOG.debug("清理 qB 条目失败（忽略）：%s", util.redact(str(exc)))
            if task.kind == KIND_TORRENT:
                util.remove_torrent_source(task.source, self.cfg.daemon.data_dir)
            await self.notifier.event("done", res)
        elif res.status == FAILED:
            await self.notifier.event("failed", res)
        if res.status in (DONE, FAILED):
            # 状态切换消息已发；再把进度消息收尾（否则留下停在 99% 的旧消息）
            await self.notifier.finalize(res)
            # "只上传已完成部分"的清单只在**传成功**后弃：失败要保留，重试仍按
            # "只传完整文件"收尾——否则重试走全量扫描，qB 不预分配时半截文件
            # 也叫原名、不带 .!qB，会被当完整文件传上云（终验只比大小，拦不住）
            if res.status == DONE:
                self.db.delete_runtime(f"upload_only:{task.id}")

    # ------------------------------------------------------------------ deletions
    async def _safe_delete_qb(self, task: Task) -> None:
        try:
            await self.qb.delete([task.qb_hash], delete_files=False)
            # 失败任务默认保留本地文件，供人工处理
        except Exception as exc:
            LOG.debug("qB 删除任务失败（忽略）：%s", util.redact(str(exc)))

    # ------------------------------------------------------------------ reconcile
    async def reconcile(self) -> None:
        """启动对账：与 qB 实际状态对齐，处理迁移/崩溃后的不一致。"""
        if not self.cfg.policy.upload_enabled:
            # 上传关闭时，"uploading 任务本地文件缺失"不该触发重下：
            # 这些任务要的是"下载完 → 保留本地"，与远端无关。
            # 先把残留的 uploading 收尾，再继续对账 qB（下载中的任务照常核对）。
            for task in self.db.list_tasks(statuses=(UPLOADING,), limit=0, newest_first=False):
                done = self.db.set_status(task.id, DONE, expect=(UPLOADING,), error="")
                if done.status == DONE:
                    LOG.info("任务 %s 上传已关闭，启动对账时按完成收尾", done.code)
                    await self.notifier.event("download_only", done)
                    await self.notifier.finalize(done)
        try:
            infos = await self.qb.torrents_info()
        except Exception as exc:
            # qB 可能还没起来（两个 unit 独立重启）：此时不能判定"qB 里没有任务"，
            # 否则每个下载中的任务都会被误判重下。直接跳过本轮对账。
            LOG.warning("启动对账跳过：读取 qB 状态失败：%s", util.redact(str(exc)))
            return
        by_hash = {i.hash.lower(): i for i in infos}

        for task in self.db.list_active():
            if task.status == DOWNLOADING:
                if task.qb_hash and task.qb_hash.lower() not in by_hash:
                    await self._redownload(task, reason="qB 中找不到该任务")
                elif not task.qb_hash:
                    # 磁力只解析一次：这里要与每个 qB 条目比较，info 多时重复解析很浪费
                    want = magnet_hash(task.source) if task.kind == KIND_MAGNET else ""
                    info = next((i for i in infos if want and i.hash.lower() == want), None)
                    if info:
                        self.db.update_task(task.id, qb_hash=info.hash.lower())
            elif task.status == UPLOADING:
                if not self.cfg.policy.upload_enabled:
                    continue  # 上一段已经收尾过
                if not task.dir or not Path(task.dir).exists():
                    if self.db.files_all_verified(task.id):
                        # "全部文件已校验 → 删本地 → 进程被杀于 mark done 之前"：
                        # 远端已经完整，重下整部片子是纯浪费。直接补完收尾。
                        LOG.info("任务 %s 本地已空但文件均已校验，直接收尾为 done", task.code)
                        done = self.db.set_status(
                            task.id, DONE, expect=(UPLOADING,), error=""
                        )
                        if done.status == DONE:
                            await self.notifier.event("done", done)
                            await self.notifier.finalize(done)
                        continue
                    await self._redownload(task, reason="迁移/崩溃后本地文件缺失")
        LOG.info("启动对账完成：%d 个活动任务", len(self.db.list_active()))

    async def _redownload(self, task: Task, *, reason: str) -> None:
        # 调用方手里的 Task 可能是几轮 tick 之前的快照（qb_hash/dir 已变）：
        # 一律按数据库里的最新状态判断，否则会漏删 qB 旧条目
        task = self.db.get_task(task.id) or task
        policy = self.cfg.policy.on_missing_files
        LOG.warning("任务 %s %s → on_missing_files=%s", task.code, reason, policy)
        if policy != "redownload":
            failed = self.db.set_status(
                task.id, FAILED, expect=ACTIVE_STATUSES, error=f"{reason}，请重新提交"
            )
            if failed.status != FAILED:
                return
            await self.notifier.event("failed", failed)
            await self.notifier.finalize(failed)
            return
        # 重新从磁力下载（清空 hash/dir/进度，状态回 pending 再提交）
        self.db.replace_files(task.id, [])
        # qB 里可能还留着上次的条目（例如上传阶段本地文件丢了，但 qB 条目是"已完成"）。
        # 不删掉的话重提交会被认领成"已完成"→ 立刻再进 uploading，然后再次因空目录失败，
        # 来回死循环；删掉（不删文件：目录本来就不在了）才能干净重下。
        if task.qb_hash:
            try:
                await self.qb.delete([task.qb_hash], delete_files=False)
            except Exception as exc:
                LOG.debug("重下前清理 qB 旧条目失败（忽略）：%s", util.redact(str(exc)))
        task = self.db.update_task(task.id, qb_hash="", dir="", upload_started_at=0)
        # 上一次提交失败的计时/退避不能带过来，否则重排的任务会被"旧宽限期"直接判死
        self._submit_fails.pop(task.id, None)
        self._submit_next.pop(task.id, None)
        self._submit_attempts.pop(task.id, None)
        self._stall_since.pop(task.id, None)
        self._missing_since.pop(task.id, None)
        self._active_since.pop(task.id, None)
        # 体检结论也要清：重下后的种子状态与上次完全不同，留着会误报/误判
        self._health.pop(task.id, None)
        self._health_at.pop(task.id, None)
        self._health_verdict.pop(task.id, None)
        self._trackers_fixed.discard(task.id)
        self._paused_synced.discard(task.id)
        self._no_source_since.pop(task.id, None)
        # 重下会重新走完整下载流程，旧的部分上传清单必须作废：否则重下完成后
        # 上传被旧清单限制成"只传上次完整的那几个文件"，其余文件静默不传
        self.db.delete_runtime(f"upload_only:{task.id}")
        task = self.db.set_status(
            task.id, PENDING, expect=ACTIVE_STATUSES, error=f"{reason}，已重新排队下载", clear_paused=True
        )
        if task.status != PENDING:
            return
        await self.notifier.event("started", task)


# ---------------------------------------------------------------- helpers


def task_dir_for(cfg: Config, task: Task) -> str:
    """任务下载目录：download_root/<短号>（submit 时创建，上传与清理都以此为准）。"""
    return str(Path(cfg.qbittorrent.save_path) / task.code)
