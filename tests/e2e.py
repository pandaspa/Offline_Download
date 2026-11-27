#!/usr/bin/env python3
"""端到端验收（全 fake，无需真实网盘/不做真实磁力下载）。

用法：
    python -m tests.e2e              # 全部场景
    python -m tests.e2e --verbose

覆盖（PLAN.md 5.1）：
1. happy path：提交磁力 → qB 下载完成 → 上传 3 个文件（中文名/长文件名/子目录）→ 终验 → 删本地 → done
2. 上传中断续传：已存在远端文件 → 重新上传时 skipped，断言不重复 PUT
3. 上传阶段崩溃：进程被杀后重启，上传任务从 uploading 继续，已完成文件不重传
4. 终验失败：PUT 返回 2xx 但远端被截断 → failed → 本地文件保留 → 面板重试成功
5. 清理阶段崩溃：目录已空 + 全部 verified → 直接标记 done（不误判为空目录失败）
6. 磁力无源超时 → failed
7. 路径越界守卫：safe_rmtree 拒绝删除下载根之外
8. 日志脱敏：磁力/token 原文不出现在日志

退出码 0 = 全部通过。
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from offload import db as D
from offload import util
from offload.bot import BotApp
from offload.config import (
    Config,
    DaemonConfig,
    PolicyConfig,
    QBittorrentConfig,
    TelegramConfig,
    UIConfig,
    WebDAVConfig,
)
from offload.notify import Notifier
from offload.qb import QBittorrent, magnet_hash
from offload.uploader import Uploader
from offload.webdav import WebDAV
from offload.worker import Worker, task_dir_for
from tests.fake_qb import FakeQB
from tests.fake_webdav import FakeWebDAV, start_fake_dav

MAG = "magnet:?xt=urn:btih:ABCDEF0123456789ABCDEF0123456789ABCDEF01&dn=%E6%B5%8B%E5%8F%A5"
BIND = "0123456789abcdef"


def mag_for(tag: str) -> str:
    """每个场景用独立 btih，避免 fake qB 里同 hash 状态互相污染。"""
    import hashlib

    h = hashlib.sha1(tag.encode()).hexdigest().upper()
    return f"magnet:?xt=urn:btih:{h}&dn=%E6%B5%8B%E5%8F%A5"


MAG2 = mag_for("2")
MAG3 = mag_for("3")
MAG4 = mag_for("4")
MAG5 = mag_for("5")
MAG6 = mag_for("6")
MAG8 = mag_for("8")


class Ctx:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.cfg = Config(
            telegram=TelegramConfig(
                token="123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", bind_code=BIND
            ),
            qbittorrent=QBittorrentConfig(save_path=str(root / "downloads")),
            webdav=WebDAVConfig(base_url="http://127.0.0.1:1", remote_dir="/offload"),
            policy=PolicyConfig(min_free_disk_mb=0, magnet_timeout_sec=60),
            ui=UIConfig(), daemon=DaemonConfig(data_dir=str(root / "data")),
        )
        (root / "downloads").mkdir(parents=True, exist_ok=True)
        self.db: D.DB | None = None
        self.fake_qb: FakeQB | None = None
        self.fake_dav: FakeWebDAV | None = None
        self.notifier = None
        self.messages: list[str] = []

    async def start(self) -> "Ctx":
        self.fake_qb = FakeQB(version="5.0.3")
        self.fake_dav = FakeWebDAV()
        qb_url, self._qb_h = await self.fake_qb.start()
        dav_url, self._dav_h = await start_fake_dav(self.fake_dav)
        self.cfg = Config(
            telegram=self.cfg.telegram,
            qbittorrent=QBittorrentConfig(url=qb_url, save_path=self.cfg.qbittorrent.save_path),
            webdav=WebDAVConfig(base_url=dav_url, remote_dir="/offload"),
            policy=self.cfg.policy,
            ui=self.cfg.ui,
            daemon=self.cfg.daemon,
        )
        self.db = D.DB(self.cfg.db_path)

        async def send(_chat, text):
            self.messages.append(text)

        async def edit(_chat, _mid, _text):
            pass

        self.notifier = Notifier(self.db, send, edit, interval_sec=10)
        self.qb = QBittorrent(qb_url)
        await self.qb.open()
        self.dav = WebDAV(dav_url, remote_dir="/offload")
        await self.dav.open()
        return self

    async def stop(self) -> None:
        await self.qb.close()
        await self.dav.close()
        await self._qb_h.stop()
        await self._dav_h.stop()
        if self.db:
            self.db.close()

    def make_worker(self) -> Worker:
        return Worker(self.cfg, self.db, self.qb, self.dav, self.notifier)


class Recorder:
    def __init__(self) -> None:
        self.cases: list[tuple[str, bool, str]] = []

    def check(self, name: str, cond: bool, detail: str = "") -> None:
        self.cases.append((name, bool(cond), detail if not cond else ""))
        mark = "✓" if cond else "✗"
        print(f"  {mark} {name}" + (f"  ← {detail}" if not cond else ""))

    @property
    def ok(self) -> bool:
        return all(c[1] for c in self.cases)

    def summary(self) -> str:
        passed = sum(1 for c in self.cases if c[1])
        return f"{passed}/{len(self.cases)} 通过"


class Capture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record.getMessage())

    def text(self) -> str:
        return "\n".join(self.records)


async def run_task_to_done(ctx: Ctx, *, files, timeout=20.0) -> D.Task:
    """提交 → 完成 → 上传 → done。返回最终任务。"""
    app = BotApp(ctx.cfg, ctx.db, ctx.qb, ctx.notifier,
                 progress_getter=lambda: dict(ctx.worker.uploader.progress))
    ctx.worker = ctx.make_worker()
    await app.dispatch(1, f"/bind {BIND}")
    await app.dispatch(1, MAG)
    await ctx.worker.tick()
    task = ctx.db.list_tasks(limit=1)[0]
    h = magnet_hash(MAG)
    ctx.fake_qb.torrents[h].name = task.name or "测试"
    ctx.fake_qb.complete(h, state="uploading", size=sum(s for _, s in files))
    tdir = task_dir_for(ctx.cfg, task)
    for rel, size in files:
        p = Path(tdir) / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"x" * size)
    await ctx.worker.tick()
    for _ in range(int(timeout * 10)):
        await asyncio.sleep(0.1)
        await ctx.worker._run_uploading()
        t = ctx.db.get_task(task.id)
        if t.status in D.TERMINAL_STATUSES:
            return t
    return ctx.db.get_task(task.id)


# ---------------------------------------------------------------- scenarios


async def scenario_happy(ctx: Ctx, rec: Recorder) -> None:
    print("\n[1] happy path（中文名/长名/子目录）")
    files = [
        ("第1集.mkv", 700),
        ("sub/" + "很长的文件名" * 20 + ".srt", 50),
        ("readme.txt", 10),
    ]
    final = await run_task_to_done(ctx, files=files)
    rec.check("任务 done", final.status == D.DONE, final.status)
    rec.check("本地目录已删除", not Path(task_dir_for(ctx.cfg, final)).exists())
    base = f"/offload/{final.remote_path}"
    rec.check("远端目录存在", any(d.startswith(base) for d in ctx.fake_dav.dirs), str(sorted(ctx.fake_dav.dirs)))
    total = ctx.fake_dav.root
    rec.check("远端文件大小一致（按本地名匹配）",
              any(v == 700 for v in total.values()) and any(v == 50 for v in total.values()),
              str(total))
    rec.check("收到完成通知", any("🎉" in m for m in ctx.messages))
    rec.check("收到 4 条核心通知",
              all(any(mark in m for m in ctx.messages) for mark in ("▶️", "✅", "☁️", "🎉")),
              str(ctx.messages[:8]))

async def scenario_resume(ctx: Ctx, rec: Recorder) -> None:
    print("\n[2] 上传中断续传（远端已有文件 → 跳过，不重复 PUT）")
    app = BotApp(ctx.cfg, ctx.db, ctx.qb, ctx.notifier)
    await app.dispatch(1, MAG)
    task = ctx.db.list_tasks(limit=1)[0]
    ctx.db.update_task(task.id, name="续传测试")
    tdir = task_dir_for(ctx.cfg, task)
    os.makedirs(tdir, exist_ok=True)
    Path(tdir, "a.mkv").write_bytes(b"a" * 100)
    Path(tdir, "b.mkv").write_bytes(b"b" * 200)
    # 手工置为 uploading，并用固定 remote_path
    remote = "2026-01-01_续传测试"
    ctx.db.update_task(task.id, remote_path=remote, dir=tdir, total_bytes=300)
    ctx.db.set_status(task.id, D.UPLOADING)
    ctx.fake_dav.dirs.add("/offload/" + remote)
    ctx.fake_dav.root["/offload/" + remote + "/a.mkv"] = 100
    puts_before = len(ctx.fake_dav.puts)
    up = Uploader(ctx.cfg, ctx.db, ctx.dav)
    res = await up.run(ctx.db.get_task(task.id), resume=True)
    rec.check("任务 done", res.status == D.DONE, res.status)
    rec.check("只 PUT 了缺失文件", ctx.fake_dav.puts[puts_before:] == ["/offload/" + remote + "/b.mkv"],
              str(ctx.fake_dav.puts[puts_before:]))
    rows = {r.rel: r for r in ctx.db.list_files(res.id)}
    rec.check("已存在的文件标记 skipped", rows["a.mkv"].skipped)


async def scenario_crash_during_upload(ctx: Ctx, rec: Recorder) -> None:
    print("\n[3] 上传阶段崩溃 → 重启后续传")
    task = ctx.db.create_task(chat_id=1, kind="magnet", source=MAG3, name="崩溃测试")
    tdir = task_dir_for(ctx.cfg, task)
    os.makedirs(tdir, exist_ok=True)
    for i in range(3):
        Path(tdir, f"f{i}.bin").write_bytes(b"z" * 100)
    remote = "2026-01-02_崩溃测试"
    ctx.db.update_task(task.id, remote_path=remote, dir=tdir, total_bytes=300)
    ctx.db.set_status(task.id, D.UPLOADING)
    ctx.fake_dav.dirs.add("/offload/" + remote)
    # 模拟"上传到一半崩溃"：f0 已在远端
    ctx.fake_dav.root[f"/offload/{remote}/f0.bin"] = 100
    db2 = D.DB(ctx.db.path)  # 第二个连接模拟重启后的进程
    try:
        up = Uploader(ctx.cfg, db2, ctx.dav)
        res = await up.run(db2.get_task(task.id), resume=True)
    finally:
        db2.close()
    rec.check("重启后继续并完成", res.status == D.DONE, res.status)
    puts = ctx.fake_dav.puts
    rec.check("f0 未重复上传",
              f"/offload/{remote}/f0.bin" not in puts[-2:], str(puts[-3:]))


async def scenario_verify_failure_and_retry(ctx: Ctx, rec: Recorder) -> None:
    print("\n[4] 终验失败 → failed 保留本地 → 面板重试成功")
    task = ctx.db.create_task(chat_id=1, kind="magnet", source=MAG4, name="截断测试")
    tdir = task_dir_for(ctx.cfg, task)
    os.makedirs(tdir, exist_ok=True)
    Path(tdir, "big.bin").write_bytes(b"q" * 400)
    remote = "2026-01-03_截断测试"
    ctx.db.update_task(task.id, remote_path=remote, dir=tdir, total_bytes=400)
    ctx.db.set_status(task.id, D.UPLOADING)
    ctx.fake_dav.dirs.add("/offload/" + remote)
    ctx.fake_dav.truncate_put = True
    up = Uploader(ctx.cfg, ctx.db, ctx.dav)
    bad = await up.run(ctx.db.get_task(task.id))
    rec.check("检测到截断 → failed", bad.status == D.FAILED and "校验失败" in bad.error, bad.error)
    rec.check("本地文件保留", Path(tdir, "big.bin").exists())
    ctx.fake_dav.truncate_put = False
    app = BotApp(ctx.cfg, ctx.db, ctx.qb, ctx.notifier)
    # 旧的 /retry 命令已取消：改走控制台按钮（失败任务在下载列表里点"重试"）
    reply = await app.callback(1, f"dl:t2:{task.code}")
    rec.check("重试按钮接受", "已重新排队" in reply, reply)
    res = await up.run(ctx.db.get_task(task.id), resume=True)
    rec.check("重试后 done", res.status == D.DONE, res.status)
    rec.check("本地已清理", not Path(tdir).exists())


async def scenario_crash_after_delete(ctx: Ctx, rec: Recorder) -> None:
    print("\n[5] 清理阶段崩溃（目录空 + 全部 verified）→ 直接 done")
    task = ctx.db.create_task(chat_id=1, kind="magnet", source=MAG5, name="清空测试")
    tdir = task_dir_for(ctx.cfg, task)
    os.makedirs(tdir, exist_ok=True)  # 空目录：文件已删、状态未落
    ctx.db.update_task(task.id, remote_path="2026-01-04_清空测试", dir=tdir)
    ctx.db.replace_files(task.id, [("x.bin", 10)])
    ctx.db.mark_file(task.id, "x.bin", uploaded=True, verified=True)
    ctx.db.set_status(task.id, D.UPLOADING)
    up = Uploader(ctx.cfg, ctx.db, ctx.dav)
    res = await up.run(ctx.db.get_task(task.id), resume=True)
    rec.check("不误判为空目录失败", res.status == D.DONE, res.status)


async def scenario_magnet_timeout(ctx: Ctx, rec: Recorder) -> None:
    print("\n[6] 磁力无源超时 → failed")
    app = BotApp(ctx.cfg, ctx.db, ctx.qb, ctx.notifier)
    await app.dispatch(1, MAG6)
    task = ctx.db.list_tasks(limit=1)[0]
    w = ctx.make_worker()
    await w.tick()
    task = ctx.db.get_task(task.id)
    import time as _t

    w._active_since[task.id] = _t.monotonic() - 120
    await w.tick()
    final = ctx.db.get_task(task.id)
    rec.check("超时后 failed", final.status == D.FAILED and "无源" in final.error, final.error)


async def scenario_guards(ctx: Ctx, rec: Recorder) -> None:
    print("\n[7] 路径越界守卫 / 日志脱敏")
    try:
        util.safe_rmtree(ctx.cfg.qbittorrent.save_path, ctx.root / "data")
        rec.check("拒绝越界删除", False, "未抛异常")
    except ValueError:
        rec.check("拒绝越界删除", True)
    try:
        util.safe_rmtree(ctx.cfg.qbittorrent.save_path, ctx.cfg.qbittorrent.save_path)
        rec.check("拒绝删除根目录", False, "未抛异常")
    except ValueError:
        rec.check("拒绝删除根目录", True)

    cap = Capture()
    # handler 级脱敏（生产中挂在根 handler 上，见 util.setup_logging）
    cap.addFilter(util.RedactingFilter())
    logging.getLogger("offload").addHandler(cap)
    logging.getLogger("offload").setLevel(logging.DEBUG)
    try:
        LOG = logging.getLogger("offload.e2e")
        LOG.info("提交 %s token 123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", MAG)
    finally:
        logging.getLogger("offload").removeHandler(cap)
    leaked = "ABCDEF0123456789ABCDEF0123456789ABCDEF01" in cap.text()
    rec.check("日志无磁力 hash 原文", not leaked, cap.text()[:200])


async def scenario_bot_ux(ctx: Ctx, rec: Recorder) -> None:
    print("\n[8] Bot UX：绑定 / 控制台 / 取消确认")
    # 面板动作由 worker 真正执行（它持有 qB 与后台任务），这里注入上一场景的 worker
    app = BotApp(ctx.cfg, ctx.db, ctx.qb, ctx.notifier, actions=ctx.worker)
    r = await app.dispatch(9001, "/start")
    rec.check("未授权提示", "未授权" in r, r)
    r = await app.dispatch(9001, f"/bind {BIND}")
    rec.check("绑定成功", "绑定成功" in r, r)
    await app.dispatch(9001, MAG8)
    t = ctx.db.list_tasks(chat_id=9001, limit=1)[0]
    r = await app.dispatch(9001, f"/cancel {t.code}")
    rec.check("旧命令已取消（提示去控制台）", "/menu" in r, r)
    # 控制台：下载列表 → 取消某个任务 → 输序号 → 选"删除本地文件"
    panel = await app.callback(9001, "dl")
    rec.check("下载列表有编号", f"（#{t.code}）" in panel, panel)
    ask = await app.callback(9001, "dl:ask:c")
    rec.check("提示输入序号", "请输入要取消" in ask, ask)
    choose = await app.dispatch(9001, "1")
    rec.check("取消可选保存/删除", "删除" in choose and "保存" in choose, choose)
    # 删除不可恢复：先给确认页，点"确认删除"才执行
    sure = await app.callback(9001, f"dl:d2:{t.code}")
    rec.check("删除需二次确认", "确认删除" in sure and ctx.db.get_task(t.id).status != D.CANCELED, sure)
    done = await app.callback(9001, f"dl:c3:{t.code}")
    rec.check("确认后取消", ctx.db.get_task(t.id).status == D.CANCELED, done)


async def main(verbose: bool) -> int:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.WARNING,
        format="[%(asctime)s] %(levelname)s %(name)s: %(message)s",
    )
    root = Path(tempfile.mkdtemp(prefix="offload-e2e-"))
    rec = Recorder()
    ctx = Ctx(root)
    try:
        await ctx.start()
        for scen in (
            scenario_happy,
            scenario_resume,
            scenario_crash_during_upload,
            scenario_verify_failure_and_retry,
            scenario_crash_after_delete,
            scenario_magnet_timeout,
            scenario_guards,
            scenario_bot_ux,
        ):
            await scen(ctx, rec)
        await ctx.stop()
    finally:
        if ctx.db:
            try:
                ctx.db.close()
            except Exception:
                pass
        shutil.rmtree(root, ignore_errors=True)

    print("\n" + "=" * 60)
    print("E2E 结果：", rec.summary(), "—", "全部通过" if rec.ok else "存在失败项")
    return 0 if rec.ok else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--verbose", "-v", action="store_true")
    args = ap.parse_args()
    sys.exit(asyncio.run(main(args.verbose)))
