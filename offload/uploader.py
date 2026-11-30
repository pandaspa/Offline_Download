"""上传流水线（移植 download_downline/src/uploader.js 的实战语义）。

顺序不可反：
1. 扫描 task.dir（跳过 `.!qB`/`.part` 等临时文件）
2. 逐文件：PROPFIND 比大小 → 一致则 skipped（幂等续传）→ MKCOL → 流式 PUT（退避重试）
3. 终验：对非 skipped 文件逐个 PROPFIND 比大小，任一不等 → failed（本地保留）
4. 全过 → 先落库 verified → 再 safe_rmtree → mark done
   （反过来的话，"删完未落库就被杀"会让已完成任务在重启后误判为空目录失败）

失败一律不删任何文件；面板「重试」重新进入 uploading，远端已传文件自动跳过。
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import posixpath
import re
from pathlib import Path
from typing import Awaitable, Callable, Optional

from . import util
from .config import Config
from .db import DB, DOWNLOADING, DONE, FAILED, PENDING, UPLOADING, Task
from .webdav import WebDAVAuthError, WebDAV, upload_file

LOG = logging.getLogger("offload.uploader")


class UploadError(RuntimeError):
    pass


# ---------------------------------------------------------------- name helpers

_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]")
_FORBIDDEN = set('/\\:*?"<>|')


def sanitize_component(name: str, *, max_bytes: int = 200) -> str:
    """目录/文件名规整：去控制字符与危险符号，按字节截断并加 hash 后缀。"""
    clean = _CTRL_RE.sub("", name).replace("​", "")
    clean = "".join("_" if ch in _FORBIDDEN else ch for ch in clean)
    clean = clean.strip(" .")
    if not clean:
        clean = "untitled"
    if _byte_len(clean) <= max_bytes:
        return clean

    suffix = hashlib.sha1(clean.encode("utf-8", "surrogatepass")).hexdigest()[:6]
    budget = max_bytes - len(suffix) - 1
    out = ""
    for ch in clean:
        if _byte_len(out + ch) > budget:
            break
        out += ch
    return (out.rstrip(" .") or "untitled") + "_" + suffix


def _byte_len(text: str) -> int:
    return len(text.encode("utf-8", "surrogatepass"))


def render_remote_dir(template: str, *, date_str: str, name: str, code: str = "") -> str:
    """`{date}_{name}` → '2026-11-08_任务名'（逐段安全）。支持 {code} 消歧。"""
    out = (
        template.replace("{date}", date_str)
        .replace("{name}", name)
        .replace("{code}", code)
    )
    return sanitize_component(out)


def sanitize_rel(rel: str) -> str:
    """相对路径逐段规整（保留子目录结构）。"""
    return "/".join(sanitize_component(seg) if seg else seg for seg in rel.split("/"))


def _unique_remote_rels(files: list[tuple[str, str, int]]) -> list[tuple[str, str, int]]:
    """把本地相对路径规整成远端路径，并保证两两不同。

    `sanitize_rel` 会把 `:`、`\\`、控制字符换成 `_`，两个不同的本地路径可能撞成同一个
    远端路径（例如 `a:b` 与 `a_b`）—— 直接上传会互相覆盖，DB 的 files 表也会只剩一条。
    冲突时给后来的加短 hash 后缀（保留扩展名），宁可改名也不丢文件。
    """
    seen: set[str] = set()
    out: list[tuple[str, str, int]] = []
    for abs_p, rel, size in files:
        remote_rel = sanitize_rel(rel)
        if remote_rel in seen:
            digest = hashlib.sha1(rel.encode("utf-8", "surrogatepass")).hexdigest()[:6]
            base, dot, ext = remote_rel.partition(".")
            remote_rel = f"{base}_{digest}" + (f".{ext}" if dot else "")
        seen.add(remote_rel)
        out.append((abs_p, remote_rel, size))
    return out


def today_str(display_tz: str = "Asia/Shanghai") -> str:
    from datetime import datetime

    try:
        from zoneinfo import ZoneInfo

        return datetime.now(ZoneInfo(display_tz)).strftime("%Y-%m-%d")
    except Exception:
        return datetime.utcnow().strftime("%Y-%m-%d")


def _rel_matches(rel: str, wanted: list[str]) -> bool:
    """本地相对路径是否在"只上传这些"清单里。

    qB 的 `files[].name` 与磁盘上的相对路径在同一种子下应当完全一致；
    但根目录被剥掉/换了名字时整条清单就全不匹配，所以再按**后半段/文件名**兜底一次
    （宁可多传一个文件，也不要因为路径差异把任务卡在 uploading）。
    """
    rel = rel.replace("\\", "/")
    for want in wanted:
        if not want:
            continue
        if rel == want or rel.endswith("/" + want) or want.endswith("/" + rel):
            return True
        if rel.rsplit("/", 1)[-1] == want.rsplit("/", 1)[-1]:
            return True
    return False


# ---------------------------------------------------------------- uploader


class Uploader:
    # 上传心跳间隔（秒）。慢链路传大文件时日志长期只有"开始上传"一行，
    # 出故障时无法区分"还在传"与"挂死了"；每隔这么久打一行进度。
    HEARTBEAT_INTERVAL = 60.0

    def __init__(self, cfg: Config, db: DB, dav: WebDAV) -> None:
        self.cfg = cfg
        self.db = db
        self.dav = dav
        # 任务级进度（内存态，供控制台上传面板显示）：task_id → (done_bytes, total_bytes)
        self.progress: dict[str, tuple[int, int]] = {}
        self._running: set[str] = set()
        # 远端目录确定后的回调（worker 用它发"开始上传"通知：那时才知道 remote_path，
        # 否则通知里永远是 "→ —"）
        self.on_remote_ready: Optional[Callable[[Task], Awaitable[None]]] = None

    @property
    def running(self) -> set[str]:
        return self._running

    # -------------------------------------------------- entry
    async def run(self, task: Task, *, resume: bool = False) -> Task:
        """上传一个已完成下载的任务。异常一律转为 failed 状态。"""
        if task.id in self._running:
            return self.db.get_task(task.id) or task
        if task.status not in ("downloading", "uploading", "failed", "pending"):
            return task
        self._running.add(task.id)
        try:
            return await self._run_inner(task, resume=resume)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # 兜底：任何异常都只标失败，不删文件
            current = self.db.get_task(task.id)
            if current is not None and current.status == "canceled":
                # 取消与上传竞态：用户取消优先，不要用 FAILED 覆盖 CANCELED
                LOG.info("任务 %s 已取消，忽略上传异常：%s", task.code, util.redact(str(exc)))
                return current
            msg = self._failure_message(task, exc)
            LOG.error("任务 %s %s（本地文件保留）", task.code, msg)
            # 条件写：这期间用户若点了「取消」，不能把 canceled 覆盖成 failed
            return self.db.set_status(task.id, FAILED, expect=(UPLOADING,), error=msg)
        finally:
            self._running.discard(task.id)
            self.progress.pop(task.id, None)

    def _failure_message(self, task: Task, exc: BaseException) -> str:
        """失败通知第一行必须回答"传了多少、还要补多少"。

        2026-11-30 的教训：54 个文件里只有 1 个 mp4 撞上服务端 500，通知却只写了
        `上传失败: PUT … → HTTP 500 <html>…`。用户看不出另外 53 个早已传好、重试也只
        补传这 1 个，以为整批都白传了，还把同一个任务反复重跑。
        """
        detail = util.redact(str(exc))
        try:
            done, _verified, total = self.db.file_progress(task.id)
        except Exception:  # DB 异常不该把原始错误盖掉
            done = total = 0
        if total <= 0 or done <= 0:
            # 一个都没传成（鉴权/连接/首个文件就失败）：进度前缀只是噪音
            return f"上传失败：{detail}"
        if done >= total:
            # 全部文件 PUT 成功 → 失败发生在终验/清理阶段（例如远端大小不一致）
            head = f"上传失败：{total} 个文件都已传完，后续校验/清理出错"
        else:
            left = total - done
            head = (
                f"上传失败：{done}/{total} 个文件已成功，仅剩 {left} 个未传"
                f"（重试只补传这些，已传的按远端大小自动跳过）"
            )
        return f"{head}\n{detail}"

    async def _run_inner(self, task: Task, *, resume: bool) -> Task:
        if task.status != UPLOADING:
            # 条件写：把 pending/failed 拉进 uploading，但不能把 canceled 拉回来
            task = self.db.set_status(task.id, UPLOADING, expect=(PENDING, FAILED, DOWNLOADING))
            if task.status != UPLOADING:
                LOG.info("任务 %s 已是 %s，跳过本次上传", task.code, task.status)
                return task
            task = self.db.update_task(task.id, error="")

        local_root = self.cfg.qbittorrent.save_path
        if not task.dir:
            raise UploadError("任务目录未设置（任务记录异常，请重新提交）")
        task_dir = Path(task.dir)
        files = util.walk_files(task_dir)
        # "取消时保存已下载内容"：worker 把 qB 里**完整**的文件清单写进 runtime，
        # 这里只上传这些文件。清单为空或一个都对不上时退回全量扫描，
        # 免得因为路径规整差异把整部片子又传一遍（宁可多传，不能卡死）。
        only = self._upload_only(task)
        if only:
            files = [f for f in files if _rel_matches(f[1], only)]
            LOG.info(
                "任务 %s 按已下载内容收尾：%d 个完整文件（清单 %d 项）",
                task.code, len(files), len(only),
            )
            if not files:
                LOG.warning("任务 %s 的已下载清单与本地文件对不上，改传全部本地文件", task.code)
                files = util.walk_files(task_dir)

        if not files:
            # "校验成功 → 删除 → 未落库"窗口：目录空但记录全都 verified → 直接完成
            rows = self.db.list_files(task.id)
            if rows and all(r.verified or r.skipped for r in rows):
                LOG.info("任务 %s 目录已空且文件均已校验，直接标记完成", task.code)
                return self.db.set_status(task.id, DONE, expect=(UPLOADING,))
            raise UploadError("下载目录为空（未产出任何文件）")
        if not task.remote_path:
            remote_dirname = render_remote_dir(
                self.cfg.policy.remote_path_template,
                date_str=today_str(self.cfg.ui.display_tz),
                name=task.name or task.code,
                code=task.code,
            )
            if self.db.remote_path_taken(remote_dirname, exclude_id=task.id):
                # 同一天提交两个同名磁力 → 目录撞车，会把两个任务的文件混在一起并互相覆盖。
                # 自动追加短号消歧（模板里已经写了 {code} 时不会走到这里）。
                alt = sanitize_component(f"{remote_dirname}_{task.code}")
                LOG.warning(
                    "任务 %s 的远端目录 %s 已被其他任务占用，改用 %s",
                    task.code, remote_dirname, alt,
                )
                remote_dirname = alt
            task = self.db.update_task(task.id, remote_path=remote_dirname)

        self._check_file_count(task, len(files))
        self._check_file_size(files)
        # 先规整远端相对路径并消歧：两个不同的本地路径可能被 sanitize 成同一个远端路径
        files = _unique_remote_rels(files)
        self.db.replace_files(task.id, [(f[1], f[2]) for f in files])

        if self.on_remote_ready is not None:
            # 此刻 remote_path 才确定：让 worker 发出带真实远端目录的"开始上传"通知
            try:
                await self.on_remote_ready(task)
            except Exception as exc:  # 通知失败绝不能影响上传
                LOG.warning("上传开始通知失败（忽略）：%s", util.redact(str(exc)))

        total = sum(f[2] for f in files)
        self.progress[task.id] = (0, total)
        LOG.info(
            "任务 %s 开始上传：%d 个文件，共 %s → %s/%s/",
            task.code,
            len(files),
            util.fmt_bytes(total),
            self.cfg.webdav.remote_dir or "/",
            task.remote_path,
        )

        remote_prefix = "/" + task.remote_path
        ensured: set[str] = set()
        done_bytes = 0
        inflight: dict[str, int] = {}
        concurrency = max(1, self.cfg.webdav.upload_concurrency)
        sem = asyncio.Semaphore(concurrency)

        def report() -> None:
            # 已完成文件 + 在途文件的已发送字节：大文件上传时进度也会动
            current = done_bytes + sum(inflight.values())
            self.progress[task.id] = (min(current, total), total)

        async def one(idx: int, abs_p: str, rel: str, size: int) -> str:
            nonlocal done_bytes
            async with sem:
                if self._cancelled(task.id):
                    raise asyncio.CancelledError()
                # rel 已在 _run_inner 里规整并消歧；不要再 sanitize（二次处理会再截断/改名）
                remote_rel = rel

                def on_sent(sent: int, _tot: int, key: str = remote_rel) -> None:
                    inflight[key] = sent
                    report()

                outcome = await self._upload_one(
                    task.id,
                    abs_p,
                    remote_prefix + "/" + remote_rel,
                    size,
                    ensured,
                    resume=resume,
                    on_progress=on_sent,
                )
                inflight.pop(remote_rel, None)
                done_bytes += size
                report()
                # 注意：PUT 成功只说明"传过了"，不代表远端完整。
                # verified 一律留给后面的 PROPFIND 终验阶段再置位。
                self.db.mark_file(
                    task.id,
                    remote_rel,
                    uploaded=True,
                    verified=False,
                    skipped=(outcome == "skipped"),
                )
                return outcome

        upload_tasks = [
            asyncio.create_task(one(i, f[0], f[1], f[2]), name=f"put:{sanitize_rel(f[1])}")
            for i, f in enumerate(files)
        ]
        # 心跳：慢链路上传一个大文件可能几十分钟没有任何"事件"级日志，出问题时
        # 光看 /tmp/offload.log 分不清"还在传"和"挂死了"（2026-11-30 现场：
        # 11:33 之后再无一行，实际是 PUT 静默卡住）。每 60s 打一行进度，
        # 让日志本身能证明"还在动"。看门狗负责掐断，心跳负责让人看见。
        heartbeat = asyncio.create_task(
            self._heartbeat(task, total, lambda: done_bytes + sum(inflight.values()), inflight),
            name=f"heartbeat:{task.code}",
        )
        try:
            await asyncio.gather(*upload_tasks)
        except BaseException:
            # 任一文件失败：取消其余在途 PUT，避免"任务已标 failed 但仍在写远端"
            for t in upload_tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*upload_tasks, return_exceptions=True)
            raise
        finally:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)

        # 终验（跳过本次因远端已存在而跳过的不再重复问）
        await self._verify(task, files, ensure_dir=remote_prefix, ensured=ensured)

        # 先落库（每个文件的 verified 已在 mark_file 时写入；这里再做一次总体落盘语义）
        for row in self.db.list_files(task.id):
            if not (row.verified or row.skipped):
                # 只有 verify_after_upload=false 才会走到这里
                self.db.mark_file(task.id, row.rel, verified=True)
        task = self.db.get_task(task.id)
        if task is None:
            raise UploadError("任务记录消失")

        if task.status == "canceled":
            return task

        if not self.cfg.policy.delete_after_upload:
            LOG.warning("任务 %s 上传完成，按配置保留本地文件", task.code)
            return self.db.set_status(task.id, DONE, expect=(UPLOADING,))

        try:
            util.safe_rmtree(local_root, task_dir)
        except Exception as exc:
            LOG.warning("任务 %s 本地清理失败（远端已校验通过，请手动清理）：%s", task.code, exc)

        cleaned = not task_dir.exists()
        LOG.info(
            "任务 %s 上传完成%s（%d 个文件，%s）",
            task.code,
            "并已清理本地文件" if cleaned else "（本地清理失败，请手动清理）",
            len(files),
            util.fmt_bytes(total),
        )
        # 再查一次：清理期间被取消的话不能把状态改成 done
        return self.db.set_status(task.id, DONE, expect=(UPLOADING,))

    # -------------------------------------------------- pieces
    def _upload_only(self, task: Task) -> list[str]:
        """worker 写入的"只上传这些相对路径"清单（取消时保存已下载内容）。"""
        import json

        raw = self.db.get_runtime(f"upload_only:{task.id}")
        if not raw:
            return []
        try:
            data = json.loads(raw)
        except ValueError:
            LOG.warning("任务 %s 的已下载清单损坏，忽略", task.code)
            return []
        return [str(x).replace("\\", "/") for x in data] if isinstance(data, list) else []

    def _check_file_count(self, task: Task, count: int) -> None:
        limit = self.cfg.policy.max_files_per_torrent
        if limit and count > limit:
            raise UploadError(
                f"文件数 {count} 超过上限 {limit}（大种子保护，可在配置 max_files_per_torrent 调整）"
            )

    def _check_file_size(self, files: list[tuple[str, str, int]]) -> None:
        limit_mb = self.cfg.policy.max_file_size_mb
        if not limit_mb:
            return
        limit = limit_mb * 1024 * 1024
        for _abs_p, rel, size in files:
            if size > limit:
                raise UploadError(
                    f"文件 {rel} 为 {util.fmt_bytes(size)}，超过单文件上限 {limit_mb}MB"
                    "（policy.max_file_size_mb，0 = 不限）。\n"
                    "WebDAV 的 PUT 不支持分片续传：超大文件断线要整文件重传，"
                    "确认网盘和网络能撑住再调大上限。"
                )

    def _cancelled(self, task_id: str) -> bool:
        task = self.db.get_task(task_id)
        return bool(task and task.status == "canceled")

    async def _upload_one(
        self,
        task_id: str,
        abs_p: str,
        remote_path: str,
        size: int,
        ensured: set[str],
        *,
        resume: bool,
        on_progress: Optional[Callable[[int, int], None]] = None,
    ) -> str:
        """返回 'uploaded' 或 'skipped'。"""
        if resume:
            try:
                remote_size = await self.dav.remote_size(remote_path)
            except WebDAVAuthError:
                # 鉴权失败不能当成"远端没有这个文件"（否则会对着 401 白传一遍再失败）
                raise
            except Exception as exc:
                LOG.warning("PROPFIND %s 失败（按不存在处理）：%s", remote_path, exc)
                remote_size = None
            if remote_size is not None and remote_size == size:
                LOG.info("文件已存在于远端且大小一致，跳过：%s", remote_path)
                return "skipped"

        await self.dav.mkdirs(posixpath.dirname(remote_path), ensured)
        await upload_file(
            self.dav,
            abs_p,
            remote_path,
            retries=self.cfg.webdav.retries,
            chunk_size=max(64, self.cfg.webdav.chunk_size_kb) * 1024,
            on_progress=on_progress or (lambda sent, total: None),
            # 用户取消之后立刻掐断在途 PUT，而不是把整部电影继续写到远端
            should_abort=lambda: self._cancelled(task_id),
        )
        return "uploaded"

    async def _heartbeat(
        self,
        task: Task,
        total: int,
        sent_now: Callable[[], int],
        inflight: dict[str, int],
    ) -> None:
        """每 HEARTBEAT_INTERVAL 秒打一行上传进度，直到被取消。

        与看门狗分工：看门狗（WebDAVStallError）负责"掐断死链"，心跳负责"让人看见
        还活着"。没有心跳时，慢链路传 20GB 的日志只有开头一行，故障现场无法判断
        是慢还是挂——这正是 2026-11-30 排查时最费时间的地方。
        """
        last_sent = -1
        last_at = asyncio.get_running_loop().time()
        while True:
            await asyncio.sleep(self.HEARTBEAT_INTERVAL)
            now = asyncio.get_running_loop().time()
            sent = sent_now()
            speed = (sent - last_sent) / max(1e-6, now - last_at) if last_sent >= 0 else 0.0
            last_sent, last_at = sent, now
            active = len(inflight)
            tail = ""
            if active:
                # 只报最大的那个在途文件：并发 4 时把 4 个路径都打出来日志会很难读
                rel, part = max(inflight.items(), key=lambda kv: kv[1])
                tail = f"，在途 {active} 个（最大 {rel} {util.fmt_bytes(part)}）"
            LOG.info(
                "任务 %s 上传中：%s/%s %s，%s/s%s",
                task.code,
                util.fmt_bytes(sent),
                util.fmt_bytes(total),
                util.pct(sent, total),
                util.fmt_speed(int(speed)),
                tail,
            )

    async def _verify(self, task: Task, files, *, ensure_dir: str, ensured: set[str]) -> None:
        if not self.cfg.webdav.verify_after_upload:
            LOG.warning("任务 %s 跳过上传后终验（verify_after_upload=false）", task.code)
            return
        rows = {r.rel: r for r in self.db.list_files(task.id)}
        failures: list[tuple[str, int, Optional[int]]] = []
        concurrency = max(1, self.cfg.webdav.verify_concurrency)
        sem = asyncio.Semaphore(concurrency)

        async def check(remote_rel: str, size: int) -> Optional[int]:
            async with sem:
                try:
                    return await self.dav.remote_size(ensure_dir + "/" + remote_rel)
                except WebDAVAuthError:
                    # 凭据问题是全局的：报"校验失败"会让人去查文件，而根因在配置
                    raise
                except Exception as exc:
                    LOG.warning("终验 PROPFIND 失败（按不一致处理）：%s：%s", remote_rel, util.redact(str(exc)))
                    return None

        todo = []
        for _abs_p, rel, size in files:
            remote_rel = rel  # 已在 _run_inner 规整过
            row = rows.get(remote_rel)
            if row is not None and row.skipped:
                continue  # 上传前已比过大小，且本次没重传
            todo.append((remote_rel, size))

        results = await asyncio.gather(*(check(rel, size) for rel, size in todo))
        for (remote_rel, size), remote_size in zip(todo, results):
            if remote_size != size:
                failures.append((remote_rel, size, remote_size))
            else:
                self.db.mark_file(task.id, remote_rel, verified=True)

        if failures:
            # 一次报出全部不一致，避免逐个重试时反复踩同一个网盘问题
            first_rel, size, remote_size = failures[0]
            more = f" 等 {len(failures)} 个文件" if len(failures) > 1 else ""
            raise UploadError(
                f"校验失败：{first_rel}（远端 {remote_size}B ≠ 本地 {size}B）{more}"
            )


async def upload_task(cfg: Config, db: DB, dav: WebDAV, task: Task, *, resume: bool = False) -> Task:
    return await Uploader(cfg, db, dav).run(task, resume=resume)
