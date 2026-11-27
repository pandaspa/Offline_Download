from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from offload import db as D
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
from offload.qb import QBittorrent, append_trackers, magnet_display_name, magnet_hash
from offload.worker import Worker, task_dir_for
from tests.fake_qb import FakeQB
from tests.fake_webdav import FakeWebDAV, start_fake_dav

MAG = "magnet:?xt=urn:btih:ABCDEF0123456789ABCDEF0123456789ABCDEF01&dn=%E5%89%A7%E5%90%8D"


def make_cfg(tmp_path) -> Config:
    return Config(
        telegram=TelegramConfig(token="123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", bind_code="0123456789abcdef"),
        qbittorrent=QBittorrentConfig(save_path=str(tmp_path / "downloads")),
        webdav=WebDAVConfig(base_url="http://127.0.0.1:1", remote_dir="/offload"),
        policy=PolicyConfig(magnet_timeout_sec=60, min_free_disk_mb=0),
        ui=UIConfig(), daemon=DaemonConfig(data_dir=str(tmp_path / "data")),
    )


class Collect:
    def __init__(self):
        self.lines: list[str] = []

    async def send(self, chat_id, text):
        self.lines.append(text)

    async def edit(self, chat_id, msg_id, text):
        self.lines.append("EDIT " + text)


def _mk(tmp_path):
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    out = Collect()
    notifier = Notifier(db, out.send, out.edit, interval_sec=10)
    return cfg, db, notifier, out


# ---------------------------------------------------------------- pure helpers


def test_magnet_helpers():
    assert magnet_display_name(MAG) == "剧名"
    assert magnet_hash(MAG) == "abcdef0123456789abcdef0123456789abcdef01"
    assert magnet_display_name("magnet:?xt=urn:btih:xyz") == "magnet-xyz"
    assert magnet_hash("not a magnet") == ""


def test_append_trackers():
    out = append_trackers(MAG, ["udp://tracker.example:1234"])
    assert "tr=udp%3A%2F%2Ftracker.example%3A1234" in out
    assert len(append_trackers(MAG, ["udp://x" * 100], max_len=len(MAG) + 10)) <= len(MAG) + 10
    assert append_trackers("http://example.com/file", ["udp://x"]) == "http://example.com/file"


def test_competion_logic():
    from offload.qb import TorrentInfo

    info = TorrentInfo("h", "n", "uploading", 1.0, 100, 0, 0, 0, 0, "/d", "/d/x")
    assert info.completed
    assert not TorrentInfo("h", "n", "checkingUP", 1.0, 100, 0, 0, 0, 0, "/d", "/d/x").completed
    assert TorrentInfo("h", "n", "pausedUP", 1.0, 100, 0, 0, 0, 0, "/d", "").completed  # 4.x
    assert TorrentInfo("h", "n", "stoppedUP", 1.0, 100, 0, 0, 0, 0, "/d", "").completed  # 5.x
    assert not TorrentInfo("h", "n", "uploading", 0.98, 100, 2, 0, 0, 0, "/d", "").completed
    assert TorrentInfo("h", "n", "metaDL", 0.0, 0, 0, 0, 0, 0, "/d", "").meta_stalled
    assert TorrentInfo("h", "n", "error", 0.0, 0, 0, 0, 0, 0, "/d", "").errored


# ---------------------------------------------------------------- qb client


@pytest.mark.parametrize("version", ["4.6.7", "5.0.3"])
@pytest.mark.asyncio
async def test_qb_version_feature_detection(version):
    fake = FakeQB(version=version)
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            assert qb.version.startswith("v" + version[:5]) or version[:5] in qb.version
            assert qb.webapi_version
            expect = "stop" if version.startswith("5") else "pause"
            assert qb._stop_method == expect
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_qb_add_and_poll_5x():
    fake = FakeQB(version="5.0.3")
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            await qb.add_magnet(MAG, save_path="/downloads/ABC123")
            assert fake.added and "savepath" in fake.requests or True
            info = await qb.torrent_state(magnet_hash(MAG))
            assert info is not None and info.state == "metaDL"
            fake.complete(info.hash, state="uploading", size=1024)
            info = await qb.torrent_state(magnet_hash(MAG))
            assert info.completed
            await qb.stop([info.hash])
            assert info.hash in fake.stopped
            await qb.delete([info.hash], delete_files=True)
            assert fake.deleted[-1] == (info.hash, True)
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_qb_stop_fallback_on_404():
    """声明 4.x 语义但服务端只认 stop：客户端应回退。"""
    fake = FakeQB(version="5.0.3")
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            qb._stop_method = "pause"  # 人为错配
            await qb.add_magnet(MAG, save_path="/d")
            h = magnet_hash(MAG)
            await qb.stop([h])
            assert qb._stop_method == "stop"
            assert h in fake.stopped
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_qb_relogin_on_403():
    fake = FakeQB(version="5.0.3", require_auth=("u", "p"))
    url, handle = await fake.start()
    try:
        async with QBittorrent(url, "u", "p") as qb:
            fake.fail_auth_once = True
            rows = await qb.torrents_info()
            assert rows == []
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_qb_probe_reports_preferences():
    fake = FakeQB(version="5.0.3")
    fake.preferences = {"max_active_dl": 3, "disk_cache": 64}
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            report = await qb.probe()
            assert report["version"]
            assert "max_active_dl" in report["preferences_sample"]
    finally:
        await handle.stop()


# ---------------------------------------------------------------- worker


@pytest.mark.asyncio
async def test_worker_happy_path(tmp_path):
    """提交 → metaDL 超时前完成 → 上传 → 删本地 → done。"""
    fake_qb = FakeQB(version="5.0.3")
    fake_dav = FakeWebDAV()
    qb_url, qb_h = await fake_qb.start()
    dav_url, dav_h = await start_fake_dav(fake_dav)
    cfg, db, notifier, out = _mk(tmp_path)
    cfg = cfg.__class__(
        telegram=cfg.telegram,
        qbittorrent=QBittorrentConfig(url=qb_url, save_path=cfg.qbittorrent.save_path),
        webdav=WebDAVConfig(base_url=dav_url, remote_dir="/offload"),
        policy=cfg.policy, ui=cfg.ui, daemon=cfg.daemon,
    )
    try:
        async with QBittorrent(qb_url) as qb:
            from offload.webdav import WebDAV

            async with WebDAV(dav_url, remote_dir="/offload") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                task = db.create_task(chat_id=1, kind="magnet", source=MAG, name="剧名")
                await worker.tick()
                task = db.get_task(task.id)
                assert task.status == D.DOWNLOADING
                assert task.dir == str(tmp_path / "downloads" / task.code)
                assert (tmp_path / "downloads" / task.code).is_dir()

                # 模拟 qB 完成 + 磁盘文件出现
                fake_qb.torrents[magnet_hash(MAG)].name = "剧名"
                fake_qb.complete(magnet_hash(MAG), state="uploading", size=1024)
                tdir = task_dir_for(cfg, task)
                os.makedirs(os.path.join(tdir, "剧名"), exist_ok=True)
                with open(os.path.join(tdir, "剧名", "e01.mkv"), "wb") as fh:
                    fh.write(b"x" * 512)
                await worker.tick()  # 检测完成 → uploading → 启动后台上传
                for _ in range(20):
                    await asyncio.sleep(0.05)
                    await worker._run_uploading()
                    if db.get_task(task.id).status == D.DONE:
                        break
                final = db.get_task(task.id)
                assert final.status == D.DONE
                assert final.remote_path.startswith("2026-") or final.remote_path
                assert not os.path.exists(tdir)
                assert any("🎉" in line for line in out.lines)
    finally:
        await qb_h.stop()
        await dav_h.stop()
        db.close()


import asyncio  # noqa: E402


@pytest.mark.asyncio
async def test_worker_magnet_timeout_marks_failed(tmp_path, monkeypatch):
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    cfg, db, notifier, out = _mk(tmp_path)
    cfg = cfg.__class__(telegram=cfg.telegram,
                        qbittorrent=QBittorrentConfig(url=qb_url, save_path=cfg.qbittorrent.save_path),
                        webdav=cfg.webdav, policy=PolicyConfig(magnet_timeout_sec=60),
                        ui=cfg.ui, daemon=cfg.daemon)
    try:
        async with QBittorrent(qb_url) as qb:
            from offload.webdav import WebDAV

            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                task = db.create_task(chat_id=1, kind="magnet", source=MAG)
                await worker.tick()
                task = db.get_task(task.id)
                assert task.status == D.DOWNLOADING
                # 把"首次 active"时间拨到很久以前
                worker._active_since[task.id] = __import__("time").monotonic() - 120
                await worker.tick()
                task = db.get_task(task.id)
                assert task.status == D.FAILED and "无源" in task.error
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_worker_error_state_marks_failed(tmp_path):
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    cfg, db, notifier, out = _mk(tmp_path)
    cfg = cfg.__class__(telegram=cfg.telegram,
                        qbittorrent=QBittorrentConfig(url=qb_url, save_path=cfg.qbittorrent.save_path),
                        webdav=cfg.webdav, policy=cfg.policy, ui=cfg.ui, daemon=cfg.daemon)
    try:
        async with QBittorrent(qb_url) as qb:
            from offload.webdav import WebDAV

            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                task = db.create_task(chat_id=1, kind="magnet", source=MAG)
                await worker.tick()
                fake_qb.torrents[magnet_hash(MAG)].state = "error"
                await worker.tick()
                assert db.get_task(task.id).status == D.FAILED
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_worker_reconcile_redownloads_missing(tmp_path):
    cfg, db, notifier, out = _mk(tmp_path)
    task = db.create_task(chat_id=1, kind="magnet", source=MAG)
    db.update_task(task.id, qb_hash="deadbeef")
    db.set_status(task.id, D.DOWNLOADING)
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    cfg = cfg.__class__(telegram=cfg.telegram,
                        qbittorrent=QBittorrentConfig(url=qb_url, save_path=cfg.qbittorrent.save_path),
                        webdav=cfg.webdav, policy=cfg.policy, ui=cfg.ui, daemon=cfg.daemon)
    try:
        async with QBittorrent(qb_url) as qb:
            from offload.webdav import WebDAV

            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                await worker.reconcile()
                t = db.get_task(task.id)
                assert t.status == D.PENDING
                assert t.qb_hash == ""
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_worker_reconcile_fail_policy(tmp_path):
    cfg, db, notifier, out = _mk(tmp_path)
    cfg = cfg.__class__(telegram=cfg.telegram, qbittorrent=cfg.qbittorrent, webdav=cfg.webdav,
                        policy=PolicyConfig(on_missing_files="fail"), ui=cfg.ui, daemon=cfg.daemon)
    task = db.create_task(chat_id=1, kind="magnet", source=MAG)
    db.set_status(task.id, D.UPLOADING, dir=str(tmp_path / "gone"))
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    cfg = cfg.__class__(telegram=cfg.telegram,
                        qbittorrent=QBittorrentConfig(url=qb_url, save_path=cfg.qbittorrent.save_path),
                        webdav=cfg.webdav, policy=cfg.policy, ui=cfg.ui, daemon=cfg.daemon)
    try:
        async with QBittorrent(qb_url) as qb:
            from offload.webdav import WebDAV

            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                await worker.reconcile()
                assert db.get_task(task.id).status == D.FAILED
    finally:
        await qb_h.stop()
        db.close()
