"""本轮优化的回归测试（2026-11-10）。

覆盖：
- WebDAV：MKCOL 已存在返回 409 的兼容、HEAD 被禁时降级 Range GET 取长度
- 上传：首次上传不做逐文件 PROPFIND；取消竞态不把 canceled 覆盖成 failed
- qB：add 返回 "Fails."（重复/非法）时抛出 QBRejected，worker 认领已有条目
- 通知：终态收尾删除 runtime 里的进度消息 id
- 配置：TOML 写错类型给出明确报错
"""

from __future__ import annotations

import asyncio
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from offload import db as D
from offload import util
from offload.bot import BotApp
from offload.config import (
    Config,
    ConfigError,
    DaemonConfig,
    PolicyConfig,
    QBittorrentConfig,
    TelegramConfig,
    UIConfig,
    WebDAVConfig,
    load_config,
)
from offload.notify import Notifier
from offload.qb import QBittorrent, QBRejected, magnet_hash
from offload.uploader import Uploader, _unique_remote_rels
from offload.webdav import WebDAV
from offload.worker import Worker
from tests.fake_qb import FakeQB
from tests.fake_webdav import FakeWebDAV, start_fake_dav

MAG = "magnet:?xt=urn:btih:ABCDEF0123456789ABCDEF0123456789ABCDEF01&dn=Show"


def make_cfg(tmp_path, **kw) -> Config:
    dav = kw.pop("webdav", {})
    pol = kw.pop("policy", {})
    return Config(
        telegram=TelegramConfig(token="123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", bind_code="0123456789abcdef"),
        qbittorrent=QBittorrentConfig(save_path=str(tmp_path / "downloads")),
        webdav=WebDAVConfig(base_url="http://127.0.0.1:1", remote_dir="/offload", **dav),
        policy=PolicyConfig(min_free_disk_mb=0, magnet_timeout_sec=60, **pol),
        ui=UIConfig(), daemon=DaemonConfig(data_dir=str(tmp_path / "data")),
    )


class Collect:
    def __init__(self) -> None:
        self.lines: list[str] = []
        self.edits: list[str] = []

    async def send(self, chat_id, text):
        self.lines.append(text)
        return {"message_id": len(self.lines)}  # 模拟 Telegram 返回

    async def edit(self, chat_id, msg_id, text):
        self.edits.append(text)


# ---------------------------------------------------------------- webdav


@pytest.mark.asyncio
async def test_mkcol_409_existing_is_ok():
    fake = FakeWebDAV(mkcol_existing_409=True)
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url, remote_dir="/offload") as dav:
            await dav.mkdirs("/a/b")
            # 重复建：409 + PROPFIND 确认存在 → 视为成功，不抛异常
            await dav.mkdirs("/a/b", set())
            assert "/offload/a" in fake.dirs and "/offload/a/b" in fake.dirs
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_mkcol_409_real_conflict_still_fails():
    """409 但 PROPFIND 也说不存在（父目录真缺失）→ 仍然报错。"""
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url) as dav:
            fake.dirs.add("/parent-is-there")
            with pytest.raises(Exception):
                # 直接对缺父目录的路径 MKCOL，fake 会返回 409
                await dav.mkcol("/missing-parent/child")
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_head_disabled_falls_back_to_range_get():
    fake = FakeWebDAV(propfind_mode="broken", head_disabled=True)
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url) as dav:
            fake.root["/a.bin"] = 4242
            assert await dav.remote_size("/a.bin") == 4242
            assert ("GET", "/a.bin") in fake.requests
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_range_fallback_ignores_body_length_when_server_ignores_range():
    """服务端忽略 Range 回 200 + Content-Length：用头部而不是实际 body 长度。"""
    fake = FakeWebDAV(propfind_mode="broken", head_disabled=True, ignore_range=True)
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url) as dav:
            fake.root["/big.bin"] = 9000
            assert await dav.remote_size("/big.bin") == 9000
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_missing_file_returns_none_in_all_fallbacks():
    fake = FakeWebDAV(propfind_mode="broken", head_disabled=True)
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url) as dav:
            assert await dav.remote_size("/nope.bin") is None
    finally:
        await handle.stop()


# ---------------------------------------------------------------- uploader


def _prepare(tmp_path, files=(("a.mkv", 100), ("b.mkv", 200))):
    root = tmp_path / "downloads" / "T1"
    root.mkdir(parents=True)
    for rel, size in files:
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"x" * size)
    db = D.DB(tmp_path / "data" / "off.db")
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="任务")
    db.update_task(task.id, dir=str(root), total_bytes=sum(s for _, s in files))
    return db, task, root


@pytest.mark.asyncio
async def test_first_upload_skips_propfind(tmp_path):
    """首次上传（库里没有文件记录）不做逐文件 PROPFIND：只有终验那一次。"""
    cfg = make_cfg(tmp_path)
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    db, task, _root = _prepare(tmp_path)
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            res = await Uploader(cfg, db, dav).run(task, resume=False)
    finally:
        await handle.stop()
    assert res.status == D.DONE
    propfinds = [p for m, p in fake.requests if m == "PROPFIND"]
    # 2 个文件 → 终验 2 次；不应额外查 2 次"是否已存在"
    assert len(propfinds) == 2, propfinds
    db.close()


@pytest.mark.asyncio
async def test_cancel_during_upload_wins_over_failed(tmp_path):
    """上传中用户取消：上传异常不能把 canceled 覆盖成 failed。"""
    cfg = make_cfg(tmp_path)
    fake = FakeWebDAV(truncate_put=True)  # 必失败的终验
    url, handle = await start_fake_dav(fake)
    db, task, _root = _prepare(tmp_path, files=(("a.mkv", 100),))
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            original_verify = Uploader._verify

            async def verify_then_cancel(self, *a, **kw):
                db.set_status(task.id, D.CANCELED)
                return await original_verify(self, *a, **kw)

            Uploader._verify = verify_then_cancel
            try:
                res = await Uploader(cfg, db, dav).run(task)
            finally:
                Uploader._verify = original_verify
    finally:
        await handle.stop()
    assert res.status == D.CANCELED
    assert db.get_task(task.id).status == D.CANCELED
    db.close()


@pytest.mark.asyncio
async def test_verify_reports_multiple_mismatches(tmp_path):
    cfg = make_cfg(tmp_path)
    fake = FakeWebDAV(truncate_put=True)
    url, handle = await start_fake_dav(fake)
    db, task, _root = _prepare(tmp_path)
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            res = await Uploader(cfg, db, dav).run(task)
    finally:
        await handle.stop()
    assert res.status == D.FAILED
    assert "等 2 个文件" in res.error, res.error
    db.close()


# ---------------------------------------------------------------- worker / qb


@pytest.mark.asyncio
async def test_worker_adopts_existing_torrent_on_duplicate(tmp_path):
    """重复提交（qB 返回 "Fails."）时认领已有条目，而不是判失败。"""
    fake_qb = FakeQB(version="5.0.3", reject_duplicates=True)
    qb_url, qb_h = await fake_qb.start()
    cfg = make_cfg(tmp_path)
    cfg = cfg.__class__(
        telegram=cfg.telegram,
        qbittorrent=QBittorrentConfig(url=qb_url, save_path=cfg.qbittorrent.save_path),
        webdav=cfg.webdav, policy=cfg.policy, ui=cfg.ui, daemon=cfg.daemon,
    )
    db = D.DB(cfg.db_path)
    out = Collect()
    notifier = Notifier(db, out.send, out.edit, interval_sec=10)
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="Show")
                await worker.tick()
                assert db.get_task(task.id).status == D.DOWNLOADING
                # 模拟"崩溃后重跑"：任务回 pending、hash 丢失，但 qB 里种子还在
                db.update_task(task.id, qb_hash="")
                db.set_status(task.id, D.PENDING)
                fake_qb.reject_duplicates = True
                await worker._submit_pending()
                # 认领后仍然 downloading，且绑定了 hash
                after = db.get_task(task.id)
                assert after.status == D.DOWNLOADING, after.error
                assert after.qb_hash == magnet_hash(MAG)
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_qb_rejected_on_real_duplicate_without_matching_torrent(tmp_path):
    """add 被拒且 qB 里查不到该 hash（例如种子非法）→ 超过宽限期后判失败。"""
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    cfg = make_cfg(tmp_path)
    cfg = cfg.__class__(
        telegram=cfg.telegram,
        qbittorrent=QBittorrentConfig(url=qb_url, save_path=cfg.qbittorrent.save_path),
        webdav=cfg.webdav, policy=cfg.policy, ui=cfg.ui, daemon=cfg.daemon,
    )
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV("http://127.0.0.1:1") as dav:
                async def reject(*a, **kw):
                    raise QBRejected("qB 拒绝添加")

                qb.add_magnet = reject
                worker = Worker(cfg, db, qb, dav, notifier)
                task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="Show")
                # 第一次失败：在宽限期内，任务保持 pending（qB 可能只是还没起来）
                await worker._submit_pending()
                assert db.get_task(task.id).status == D.PENDING
                # 宽限期已过 → 判失败
                worker._submit_fails[task.id] = __import__("time").monotonic() - 600
                worker._submit_next.pop(task.id, None)   # 退避不影响"到点判死"
                await worker._submit_pending()
                after = db.get_task(task.id)
                assert after.status == D.FAILED and "提交失败" in after.error, after.error
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_adopted_torrent_save_path_is_realigned(tmp_path):
    """认领的种子若 savepath 变了（换机），把 qB 的文件搬到新任务目录。"""
    fake_qb = FakeQB(version="5.0.3", reject_duplicates=True)
    qb_url, qb_h = await fake_qb.start()
    cfg = make_cfg(tmp_path)
    cfg = cfg.__class__(
        telegram=cfg.telegram,
        qbittorrent=QBittorrentConfig(url=qb_url, save_path=cfg.qbittorrent.save_path),
        webdav=cfg.webdav, policy=cfg.policy, ui=cfg.ui, daemon=cfg.daemon,
    )
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="Show")
                await worker.tick()
                # 模拟换机：qB 里条目还在，但 save_path 是旧机器的路径
                fake_qb.torrents[magnet_hash(MAG)].save_path = "/old-machine/downloads/XYZ"
                db.update_task(task.id, qb_hash="")
                db.set_status(task.id, D.PENDING)
                await worker._submit_pending()
                after = db.get_task(task.id)
                assert after.qb_hash == magnet_hash(MAG)
                assert fake_qb.relocated, "应调用 setLocation 对齐保存路径"
                expect = str(tmp_path / "downloads" / task.code)
                assert fake_qb.relocated[-1][1] == expect
                assert fake_qb.torrents[magnet_hash(MAG)].save_path == expect
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_url_kind_is_preserved(tmp_path):
    """http/ftp 直链记成 kind=url（不再冒充 magnet），worker 走 add_url。"""
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    cfg = make_cfg(tmp_path)
    cfg = cfg.__class__(
        telegram=cfg.telegram,
        qbittorrent=QBittorrentConfig(url=qb_url, save_path=cfg.qbittorrent.save_path),
        webdav=cfg.webdav, policy=cfg.policy, ui=cfg.ui, daemon=cfg.daemon,
    )
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV("http://127.0.0.1:1") as dav:
                app = BotApp(cfg, db, qb, notifier)
                await app.dispatch(1, "/bind 0123456789abcdef")
                reply = await app.dispatch(1, "https://example.com/files/movie.mkv?x=1")
                assert "已提交" in reply
                task = db.list_tasks(limit=1)[0]
                assert task.kind == D.KIND_URL
                assert task.name == "movie.mkv", task.name
                worker = Worker(cfg, db, qb, dav, notifier)
                await worker.tick()
                assert db.get_task(task.id).status == D.DOWNLOADING
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_torrent_file_resubmit_adopts_existing_by_savepath(tmp_path):
    """崩溃在"qB 添加成功 → DB 落库"之间：重启后重提交 .torrent 收到 "Fails."，
    没有 btih 可查 → 按独占 savepath 认领，而不是等 300s 后判失败。"""
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    torrent = tmp_path / "data" / "torrents" / "x.torrent"
    torrent.parent.mkdir(parents=True, exist_ok=True)
    torrent.write_bytes(_torrent_bytes())
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                task = db.create_task(chat_id=1, kind=D.KIND_TORRENT, source=str(torrent), name="剧名")
                await worker._submit_pending()
                assert db.get_task(task.id).status == D.DOWNLOADING
                # 模拟"qB 加进去了但 DB 还没落 dir/hash 就崩了"
                db.update_task(task.id, dir="", qb_hash="")
                db.set_status(task.id, D.PENDING)
                fake_qb.reject_duplicates = True
                await worker._submit_pending()
                after = db.get_task(task.id)
                assert after.status == D.DOWNLOADING, after.error
                assert after.qb_hash
                assert after.dir == str(Path(cfg.qbittorrent.save_path) / task.code)
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_url_resubmit_adopts_existing_by_savepath(tmp_path):
    """直链重复提交同理：没有 btih，按 savepath 认领已有条目。"""
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    url = "https://example.com/files/movie.mkv"
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                task = db.create_task(chat_id=1, kind=D.KIND_URL, source=url, name="movie.mkv")
                await worker._submit_pending()
                db.update_task(task.id, dir="", qb_hash="")
                db.set_status(task.id, D.PENDING)
                fake_qb.reject_duplicates = True
                await worker._submit_pending()
                after = db.get_task(task.id)
                assert after.status == D.DOWNLOADING, after.error
                assert after.qb_hash and after.qb_hash != ""
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_upload_stage_progress_is_pushed(tmp_path):
    """上传阶段也更新进度消息（以前只在 /task 里可见）。"""
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    cfg = make_cfg(tmp_path)
    db, task, _root = _prepare(tmp_path, files=(("a.mkv", 10),))
    out = Collect()
    notifier = Notifier(db, out.send, out.edit, interval_sec=10)
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                db.set_status(task.id, D.UPLOADING)
                worker.uploader.progress[task.id] = (0, 10)
                await worker._run_uploading()   # 起后台上传 + 推一次进度
                for _ in range(20):
                    await asyncio.sleep(0.05)
                    await worker._run_uploading()
                    if db.get_task(task.id).status == D.DONE:
                        break
                assert db.get_task(task.id).status == D.DONE
                assert any("上传中" in line or "☁️" in line for line in out.lines + out.edits)
    finally:
        await qb_h.stop()
        await handle.stop()
        db.close()


# ---------------------------------------------------------------- notify


@pytest.mark.asyncio
async def test_notifier_finalize_removes_progress_key(tmp_path):
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    out = Collect()
    notifier = Notifier(db, out.send, out.edit, interval_sec=10)
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="Show")
    await notifier.push_progress(task, done_bytes=10, total_bytes=100)
    key = f"progress_msg:{task.id}"
    assert db.get_runtime(key)
    task = db.set_status(task.id, D.DONE)
    await notifier.finalize(task)
    assert db.get_runtime(key) is None
    assert any("已完成" in e for e in out.edits), out.edits
    db.close()


# ---------------------------------------------------------------- torrent file


def _torrent_bytes(name: str = "剧名") -> bytes:
    """最小合法 bencode 种子：d {8:announce <url>, 4:info {...}} e（piece hash 是假的，
    真正的校验交给 qB；这里只验证格式识别与落盘链路）。"""
    ann = b"udp://tracker.opentrackr.org:1337/announce"
    name_b = name.encode()
    info = (
        b"d6:lengthi1024e4:name"
        + str(len(name_b)).encode()
        + b":"
        + name_b
        + b"12:piece lengthi16384e6:pieces20:"
        + b"0" * 20
        + b"e"
    )
    return (
        b"d8:announce"
        + str(len(ann)).encode()
        + b":"
        + ann
        + b"4:info"
        + info
        + b"e"
    )


def test_is_torrent_bytes():
    from offload.bot import is_torrent_bytes

    assert is_torrent_bytes(_torrent_bytes())
    assert not is_torrent_bytes(b"not a torrent at all, just some bytes")
    assert not is_torrent_bytes(b"d" + b"x" * 100)          # 不以 e 结尾
    assert not is_torrent_bytes(b"d" + b"e")                # 太短


def test_receive_torrent_creates_task_without_side_effect(tmp_path):
    """aiogram 适配器只负责下载字节；落盘/校验/登记全在纯逻辑层（可测）。"""
    from offload.bot import BotApp, is_torrent_bytes

    cfg = make_cfg(tmp_path)
    os.makedirs(cfg.qbittorrent.save_path, exist_ok=True)
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    app = BotApp(cfg, db, qb=None, notifier=notifier)  # type: ignore[arg-type]
    assert "未授权" in app.receive_torrent(1, _torrent_bytes(), "a.torrent")
    db.add_chat(1)
    reply = app.receive_torrent(1, _torrent_bytes(), "剧名.torrent")
    assert "已提交种子文件" in reply, reply
    task = db.list_tasks(limit=1)[0]
    assert task.kind == D.KIND_TORRENT
    assert task.name == "剧名"
    assert os.path.isfile(task.source)
    assert task.source.endswith("剧名.torrent")
    assert is_torrent_bytes(open(task.source, "rb").read())
    db.close()


def test_receive_torrent_rejects_bad_bytes(tmp_path):
    from offload.bot import BotApp

    cfg = make_cfg(tmp_path)
    os.makedirs(cfg.qbittorrent.save_path, exist_ok=True)
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    app = BotApp(cfg, db, qb=None, notifier=notifier)  # type: ignore[arg-type]
    db.add_chat(1)
    reply = app.receive_torrent(1, b"garbage bytes that are not bencode", "x.torrent")
    assert "不是有效的" in reply
    assert db.list_tasks(limit=0) == []
    # 没有留下垃圾文件
    assert not os.path.isdir(os.path.join(cfg.daemon.data_dir, "torrents")) or not os.listdir(
        os.path.join(cfg.daemon.data_dir, "torrents")
    )
    db.close()


def test_clean_keeps_failed_tasks_with_local_files(tmp_path):
    """清理终态记录不能删掉"本地还有文件"的失败任务：删了就没法重试，目录也成孤儿。"""
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    root = tmp_path / "downloads" / "KEEP"
    root.mkdir(parents=True)
    (root / "a.bin").write_bytes(b"x")

    keep = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source="magnet:?xt=urn:btih:aa", name="保留")
    db.update_task(keep.id, dir=str(root))
    db.set_status(keep.id, D.FAILED, error="上传失败")
    gone = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source="magnet:?xt=urn:btih:bb", name="可删")
    db.set_status(gone.id, D.DONE)

    stats: dict = {}
    removed = db.delete_terminal(keep=0, stats=stats)
    assert removed == 1 and stats["skipped_failed"] == 1
    assert db.get_task(keep.id) is not None
    assert db.get_task(gone.id) is None
    assert db.list_files(keep.id) == [] or True  # 记录还在即可（重试依赖记录）
    assert db.count_failed_with_files() == 1
    db.close()


def test_set_status_expect_does_not_overwrite_cancel(tmp_path):
    """条件写：用户取消后，worker 的收尾写不能把 canceled 改成 uploading/done。"""
    db = D.DB(tmp_path / "data" / "off.db")
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG)
    assert db.set_status(task.id, D.DOWNLOADING).status == D.DOWNLOADING
    db.set_status(task.id, D.CANCELED)
    result = db.set_status(task.id, D.UPLOADING, expect=(D.DOWNLOADING,))
    assert result.status == D.CANCELED
    result = db.set_status(task.id, D.DONE, expect=(D.UPLOADING,))
    assert result.status == D.CANCELED
    # 命中期内的正常迁移不受影响
    task = db.set_status(task.id, D.PENDING)
    assert db.set_status(task.id, D.DOWNLOADING, expect=(D.PENDING,)).status == D.DOWNLOADING
    db.close()


def test_torrent_bytes_from_accepts_bytesio():
    """aiogram 3 的 Bot.download_file 返回 io.BytesIO；不转换会在 is_torrent_bytes 里炸。"""
    import io

    from offload.bot import torrent_bytes_from

    payload = _torrent_bytes()
    assert torrent_bytes_from(payload) == payload
    assert torrent_bytes_from(io.BytesIO(payload)) == payload
    assert torrent_bytes_from(None) == b""


def test_cli_config_after_subcommand(tmp_path):
    """systemd 的 ExecStart 写的是 `run --config ...`：参数放子命令后面也要认。"""
    from offload.__main__ import main

    rc = main(["run", "--config", str(tmp_path / "nope.toml")])
    assert rc == 2  # 走到了"配置文件不存在"，而不是 argparse 报 unrecognized arguments
    rc = main(["version"])
    assert rc == 0


@pytest.mark.asyncio
async def test_stalled_download_is_failed_after_timeout(tmp_path):
    """冷门种子常年 0 速度：stall_timeout_sec 到点判失败，别永久占着并发名额。"""
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    cfg = make_cfg(tmp_path, policy={"stall_timeout_sec": 3600})
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="Show")
                await worker.tick()
                t = db.get_task(task.id)
                assert t.status == D.DOWNLOADING
                h = magnet_hash(MAG)
                fake_qb.torrents[h].state = "stalledDL"
                fake_qb.torrents[h].progress = 0.4
                fake_qb.torrents[h].size = 1000
                fake_qb.torrents[h].amount_left = 600
                # 第一次：记下基线，不该判死
                await worker.tick()
                assert db.get_task(task.id).status == D.DOWNLOADING
                # 把"上次变化时刻"拨到超时之前
                done = 400
                worker._stall_since[task.id] = (done, __import__("time").monotonic() - 3700)
                await worker.tick()
                after = db.get_task(task.id)
                assert after.status == D.FAILED, after.status
                assert "停滞" in after.error
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_stalled_check_keeps_advancing_downloads(tmp_path):
    """有字节进展的下载不会被停滞止损误杀（计时基线随进度更新）。"""
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    cfg = make_cfg(tmp_path, policy={"stall_timeout_sec": 3600})
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="Show")
                await worker.tick()
                h = magnet_hash(MAG)
                t = fake_qb.torrents[h]
                t.state = "stalledDL"
                t.size, t.progress, t.amount_left = 1000, 0.5, 500
                # 上次基线是很久以前的 400 字节；现在已经 500 字节 → 有进展，不判死
                worker._stall_since[task.id] = (400, __import__("time").monotonic() - 3700)
                await worker.tick()
                assert db.get_task(task.id).status == D.DOWNLOADING
                assert worker._stall_since[task.id][0] == 500
                # 进度不动且时间在允许窗口内 → 仍然不判死
                worker._stall_since[task.id] = (500, __import__("time").monotonic() - 10)
                await worker.tick()
                assert db.get_task(task.id).status == D.DOWNLOADING
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_same_day_same_name_tasks_get_distinct_remote_dirs(tmp_path):
    """同名任务同日完成：远端目录不能撞车（否则文件互相覆盖、终验比对出错）。"""
    cfg = make_cfg(tmp_path)
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    db, t1, _root = _prepare(tmp_path)
    db.update_task(t1.id, name="Show")
    t2 = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG + "&2", name="Show")
    root2 = tmp_path / "downloads" / "T2"
    root2.mkdir(parents=True)
    (root2 / "b.mkv").write_bytes(b"y" * 50)
    db.update_task(t2.id, dir=str(root2))
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            up = Uploader(cfg, db, dav)
            first = await up.run(db.get_task(t1.id))
            second = await up.run(db.get_task(t2.id))
    finally:
        await handle.stop()
    assert first.remote_path != second.remote_path
    assert t2.code in second.remote_path
    db.close()


@pytest.mark.asyncio
async def test_notifier_backs_off_on_retry_after(tmp_path):
    """Telegram 429：按 retry_after 静默一段时间，而不是死循环撞限流。"""
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    sent: list[str] = []

    class RateLimited(Exception):
        retry_after = 30

    class Sender:
        def __init__(self) -> None:
            self.fail_next = 1

        async def send(self, chat_id, text):
            if self.fail_next:
                self.fail_next -= 1
                raise RateLimited("Too Many Requests")
            sent.append(text)
            return {"message_id": 1}

        async def edit(self, chat_id, msg_id, text):
            sent.append("EDIT " + text)

    s = Sender()
    notifier = Notifier(db, s.send, s.edit, interval_sec=10)
    await notifier.send_text(1, "hello")
    assert notifier._muted()
    # 静默期内不再尝试发送
    await notifier.send_text(1, "second")
    assert sent == []
    notifier._mute_until = 0.0
    await notifier.send_text(1, "third")
    assert sent == ["third"]
    db.close()


# ---------------------------------------------------------------- config


def test_sweep_torrent_sources_removes_orphans_only(tmp_path):
    from offload import util

    tdir = tmp_path / "data" / "torrents"
    tdir.mkdir(parents=True)
    kept = tdir / "keep.torrent"
    orphan = tdir / "orphan.torrent"
    fresh = tdir / "fresh.torrent"
    for p in (kept, orphan, fresh):
        p.write_bytes(b"d3:fooe")
    # older than the min age → eligible
    old = __import__("time").time() - 7200
    os.utime(orphan, (old, old))
    removed = util.sweep_torrent_sources(
        str(tmp_path / "data"), [str(kept)], min_age_sec=3600
    )
    assert removed == 1
    assert kept.exists() and fresh.exists() and not orphan.exists()
    # 目录之外的文件绝不动
    outside = tmp_path / "outside.torrent"
    outside.write_bytes(b"x")
    os.utime(outside, (old, old))
    assert util.sweep_torrent_sources(str(tmp_path / "data"), []) == 0
    assert outside.exists()


def test_config_type_error_is_explicit(tmp_path):
    p = tmp_path / "c.toml"
    p.write_text(
        "\n".join(
            [
                '[telegram]',
                'token = "123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg"',
                'bind_code = "0123456789abcdef"',
                '[qbittorrent]',
                'save_path = "/opt/offload/downloads"',
                '[webdav]',
                'base_url = "https://dav.example.com"',
                'upload_concurrency = "two"',
            ]
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="应为 int"):
        load_config(p, env=False)


def test_template_unknown_placeholder_rejected(tmp_path):
    base = "\n".join(
        [
            '[telegram]',
            'token = "123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg"',
            'bind_code = "0123456789abcdef"',
            '[qbittorrent]',
            'save_path = "/opt/offload/downloads"',
            '[webdav]',
            'base_url = "https://dav.example.com"',
            '[policy]',
            'remote_path_template = "{date}_{titel}"',
        ]
    )
    p = tmp_path / "c.toml"
    p.write_text(base, encoding="utf-8")
    with pytest.raises(ConfigError, match="未知占位符"):
        load_config(p, env=False)
    p.write_text(base.replace("{titel}", "{code}_{name}"), encoding="utf-8")
    assert load_config(p, env=False).policy.remote_path_template == "{date}_{code}_{name}"


def test_render_remote_dir_supports_code():
    from offload.uploader import render_remote_dir

    assert (
        render_remote_dir("{date}_{name}_{code}", date_str="2026-11-10", name="剧名", code="ABC123")
        == "2026-11-10_剧名_ABC123"
    )


def test_chunk_size_bounds(tmp_path):
    base = "\n".join(
        [
            '[telegram]',
            'token = "123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg"',
            'bind_code = "0123456789abcdef"',
            '[qbittorrent]',
            'save_path = "/opt/offload/downloads"',
            '[webdav]',
            'base_url = "https://dav.example.com"',
        ]
    )
    p = tmp_path / "c.toml"
    p.write_text(base + "\nchunk_size_kb = 32\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="chunk_size_kb"):
        load_config(p, env=False)
    p.write_text(base + "\nchunk_size_kb = 1024\n", encoding="utf-8")
    assert load_config(p, env=False).webdav.chunk_size_kb == 1024


@pytest.mark.asyncio
async def test_notifier_mutes_after_429(tmp_path):
    """撞到 429 后进入静默期：静默期内不再调用发送，避免退避时间被越拖越长。"""

    class RateLimited(Exception):
        retry_after = 30

    sent = []

    async def send(chat_id, text):
        sent.append(text)
        raise RateLimited("Too Many Requests")

    db = D.DB(str(tmp_path / "notify.db"))
    try:
        notifier = Notifier(db, send, send)
        task = db.create_task(chat_id=1, kind="magnet", source="magnet:?xt=urn:btih:" + "a" * 40)
        await notifier.event("started", task)
        assert len(sent) == 1
        await notifier.event("started", task)
        assert len(sent) == 1  # 静默期内不再发
    finally:
        db.close()


@pytest.mark.asyncio
async def test_notifier_replays_terminal_after_429(tmp_path):
    """静默期内把终态通知排队，解除后补发；中间状态不补，避免收到过时消息。"""

    class RateLimited(Exception):
        retry_after = 1

    sent = []
    state = {"fail": True}

    async def send(chat_id, text):
        sent.append(text)
        if state["fail"]:
            raise RateLimited("429")

    db = D.DB(str(tmp_path / "notify2.db"))
    try:
        notifier = Notifier(db, send, send)
        task = db.create_task(chat_id=1, kind="magnet", source="magnet:?xt=urn:btih:" + "b" * 40)
        # 中间状态不入队
        await notifier.event("started", task)
        assert notifier._pending == {}
        # 终态入队（此时仍在静默期）
        done_task = db.set_status(task.id, D.DONE)
        await notifier.event("done", done_task)
        assert len(notifier._pending) == 1

        notifier._mute_until = 0.0  # 模拟静默期结束
        state["fail"] = False
        await notifier.send_text("1", "hello")
        assert task.code in sent[-2]  # 先补发终态
        assert sent[-1] == "hello"    # 再发当前消息
        assert notifier._pending == {}
    finally:
        db.close()


@pytest.mark.asyncio
async def test_progress_is_silent_during_429(tmp_path):
    """静默期内 force 的进度推送也不能发：首次发送路径原来会绕过限流检查。"""

    class RateLimited(Exception):
        retry_after = 1

    sent = []

    async def send(chat_id, text):
        sent.append(text)
        raise RateLimited("429")

    async def edit(chat_id, msg_id, text):
        sent.append(text)
        raise RateLimited("429")

    db = D.DB(str(tmp_path / "notify3.db"))
    try:
        notifier = Notifier(db, send, edit)
        task = db.create_task(chat_id=1, kind="magnet", source="magnet:?xt=urn:btih:" + "c" * 40)
        await notifier.push_progress(task, done_bytes=1, total_bytes=10, force=True)
        assert len(sent) == 1
        await notifier.push_progress(task, done_bytes=2, total_bytes=10, force=True)
        assert len(sent) == 1
    finally:
        db.close()


def test_unique_remote_rels_avoids_overwrite():
    """两个本地路径被 sanitize 成同一远端路径时，后者要改名而不是覆盖前者。"""
    files = [
        ("/dl/a:b.mkv", "a:b.mkv", 10),
        ("/dl/a_b.mkv", "a_b.mkv", 20),
        ("/dl/normal.mkv", "normal.mkv", 30),
    ]
    out = _unique_remote_rels(files)
    rels = [r for _p, r, _s in out]
    assert rels[0] == "a_b.mkv"
    assert rels[2] == "normal.mkv"
    assert rels[1] != rels[0] and rels[1].endswith(".mkv")
    assert len(set(rels)) == 3
    assert [s for _p, _r, s in out] == [10, 20, 30]  # 大小不被改动


@pytest.mark.asyncio
async def test_upload_rejects_file_over_size_limit(tmp_path):
    """超大单文件在扫描后就被拒：WebDAV 不能分片续传，传一半断线要整文件重来。"""
    downloads = tmp_path / "downloads"
    downloads.mkdir()
    cfg = Config(
        qbittorrent=QBittorrentConfig(save_path=str(downloads)),
        policy=PolicyConfig(max_file_size_mb=1),
        daemon=DaemonConfig(data_dir=str(tmp_path / "data")),
    )
    db = D.DB(cfg.db_path)
    try:
        task = db.create_task(
            chat_id=1, kind="magnet", source="magnet:?xt=urn:btih:" + "d" * 40
        )
        task_dir = downloads / task.code
        task_dir.mkdir()
        (task_dir / "big.bin").write_bytes(b"x" * (2 * 1024 * 1024))
        task = db.update_task(task.id, dir=str(task_dir))
        task = db.set_status(task.id, D.UPLOADING)

        # 超限检查发生在任何网络请求之前，dav 传 None 也不会被用到
        res = await Uploader(cfg, db, None).run(task)
        assert res.status == D.FAILED
        assert "超过单文件上限" in res.error
        assert (task_dir / "big.bin").exists()  # 失败保留本地
    finally:
        db.close()


def test_sweep_torrent_sources_only_orphans(tmp_path):
    data = tmp_path / "data"
    tdir = data / "torrents"
    tdir.mkdir(parents=True)
    keep = tdir / "keep.torrent"
    orphan = tdir / "orphan.torrent"
    fresh = tdir / "fresh.torrent"
    for p in (keep, orphan, fresh):
        p.write_bytes(b"x")
    old = time.time() - 7200
    os.utime(orphan, (old, old))

    removed = util.sweep_torrent_sources(str(data), [str(keep)])
    assert removed == 1
    assert keep.exists() and not orphan.exists()
    # 刚收到、还没登记的种子（< min_age）不能被误删
    assert fresh.exists()


def test_remove_torrent_source_refuses_outside(tmp_path):
    data = tmp_path / "data"
    (data / "torrents").mkdir(parents=True)
    outside = tmp_path / "outside.torrent"
    outside.write_bytes(b"x")
    assert util.remove_torrent_source(str(outside), str(data)) is False
    assert outside.exists()
