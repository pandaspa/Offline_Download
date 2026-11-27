"""policy.upload_enabled=false：整条上传链路关闭，下载完成即收尾（本地文件保留）。

用途：网盘侧不可写（PUT 500）时先把下载跑通，也支持"只当下载机"的用法。
"""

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
    load_config,
    validate,
)
from offload.notify import Notifier
from offload.worker import Worker
from tests.fake_qb import FakeQB

MAG = "magnet:?xt=urn:btih:ABCDEF0123456789ABCDEF0123456789ABCDEF01&dn=demo"


class Collect:
    def __init__(self) -> None:
        self.lines: list[str] = []

    async def send(self, chat_id, text):
        self.lines.append(text)
        return {"message_id": len(self.lines)}

    async def edit(self, chat_id, msg_id, text):
        self.lines.append("EDIT " + text)


def make_cfg(tmp_path, *, upload_enabled: bool = False) -> Config:
    return Config(
        telegram=TelegramConfig(token="123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", bind_code="0123456789abcdef"),
        qbittorrent=QBittorrentConfig(save_path=str(tmp_path / "downloads")),
        # 故意给一个连不上的地址：上传关闭时根本不该被碰到
        webdav=WebDAVConfig(base_url="http://127.0.0.1:1", remote_dir="/offload"),
        policy=PolicyConfig(
            magnet_timeout_sec=60, min_free_disk_mb=0, upload_enabled=upload_enabled
        ),
        ui=UIConfig(),
        daemon=DaemonConfig(data_dir=str(tmp_path / "data")),
    )


def test_upload_disabled_allows_empty_base_url():
    """上传关闭时 base_url 可以不填（网盘不可写的过渡场景）。"""
    cfg = Config(
        telegram=TelegramConfig(token="123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", bind_code="0123456789abcdef"),
        qbittorrent=QBittorrentConfig(save_path="/tmp/x"),
        webdav=WebDAVConfig(base_url="", remote_dir="/offload"),
        policy=PolicyConfig(upload_enabled=False),
        ui=UIConfig(),
        daemon=DaemonConfig(data_dir="/tmp/offload-data"),
    )
    cfg2 = validate(cfg)
    assert cfg2.policy.upload_enabled is False
    assert cfg2.webdav.base_url == ""


def test_upload_enabled_still_requires_base_url():
    cfg = Config(
        telegram=TelegramConfig(token="123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", bind_code="0123456789abcdef"),
        qbittorrent=QBittorrentConfig(save_path="/tmp/x"),
        webdav=WebDAVConfig(base_url=""),
        policy=PolicyConfig(upload_enabled=True),
        ui=UIConfig(),
        daemon=DaemonConfig(data_dir="/tmp/offload-data"),
    )
    from offload.config import ConfigError

    with pytest.raises(ConfigError):
        validate(cfg)


@pytest.mark.asyncio
async def test_download_completes_without_upload(tmp_path):
    """下载完成 → 直接 done，不连 WebDAV，本地文件保留。"""
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    out = Collect()
    notifier = Notifier(db, out.send, out.edit, interval_sec=10)
    from offload.qb import QBittorrent

    qb = QBittorrent(qb_url)
    await qb.open()
    worker = Worker(cfg, db, qb, None, notifier)  # dav=None：上传关闭时不该用到
    try:
        task = db.create_task(chat_id="1", kind=D.KIND_MAGNET, source=MAG, name="demo")
        await worker.submit(task)
        task = db.get_task(task.id)
        assert task.status == D.DOWNLOADING

        # hash 在轮询里才绑定：先 tick 一次让 _bind_hashes 认领
        await worker.tick()
        task = db.get_task(task.id)
        h = task.qb_hash
        assert h, "提交后应能绑定 qB hash"
        fake_qb.complete(h, name="demo")
        # 造一个本地文件，验证"保留"而不是"删除"
        task_dir = tmp_path / "downloads" / task.code
        task_dir.mkdir(parents=True, exist_ok=True)
        (task_dir / "movie.mkv").write_bytes(b"x" * 4096)

        await worker.tick()
        task = db.get_task(task.id)
        assert task.status == D.DONE, task.status
        assert task.error == ""
        assert (task_dir / "movie.mkv").exists(), "上传关闭时必须保留本地文件"
        assert task.remote_path == "", "不该产生远端路径"
        assert fake_qb.stopped == [h], "仍然要停掉做种"
        joined = "\n".join(out.lines)
        assert "下载完成（已关闭上传" in joined, joined
    finally:
        await qb.close()
        db.close()
        await qb_h.stop()


@pytest.mark.asyncio
async def test_upload_disabled_worker_uses_nothing_from_webdav(tmp_path):
    """dav=None 时 tick 不炸：说明上传分支真的没有被走到。"""
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    from offload.qb import QBittorrent

    qb = QBittorrent(qb_url)
    await qb.open()
    worker = Worker(cfg, db, qb, None, notifier)
    try:
        # 造一条遗留的 uploading 任务（从启用状态迁移过来）：应被收尾为 done
        t = db.create_task(chat_id="1", kind=D.KIND_MAGNET, source=MAG, name="legacy")
        db.update_task(t.id, dir=str(tmp_path / "downloads" / t.code))
        db.set_status(t.id, D.UPLOADING)
        await worker.tick()
        assert db.get_task(t.id).status == D.DONE
    finally:
        await qb.close()
        db.close()
        await qb_h.stop()


def test_config_file_with_upload_disabled(tmp_path):
    p = tmp_path / "config.toml"
    p.write_text(
        """
[telegram]
token = "123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg"
bind_code = "0123456789abcdef"

[qbittorrent]
save_path = "/tmp/dl"

[webdav]
base_url = ""

[policy]
upload_enabled = false

[daemon]
data_dir = "/tmp/data"
""",
        encoding="utf-8",
    )
    cfg = load_config(p, env=False)
    assert cfg.policy.upload_enabled is False


def test_doctor_download_only_is_green(tmp_path, capsys):
    """上传关闭 + base_url 为空时，doctor 应整体绿（WebDAV 段标注跳过而非失败）。"""
    import asyncio
    import threading

    from offload.__main__ import main
    from tests.fake_qb import FakeQB
    from tests.fake_webdav import ServerHandle

    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    fake = FakeQB(version="5.0.3")
    url, handle = asyncio.run_coroutine_threadsafe(_served(fake, ServerHandle), loop).result(30)
    dl = tmp_path / "downloads"
    dl.mkdir()
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        f"""
[telegram]
token = "123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg"
bind_code = "0123456789abcdef"

[qbittorrent]
url = "{url}"
save_path = "{dl.as_posix()}"

[webdav]
base_url = ""

[policy]
min_free_disk_mb = 0
upload_enabled = false

[daemon]
data_dir = "{(tmp_path / 'data').as_posix()}"
""",
        encoding="utf-8",
    )
    try:
        rc = main(["--config", str(cfg_path), "doctor"])
        out = capsys.readouterr().out
    finally:
        asyncio.run_coroutine_threadsafe(handle.stop(), loop).result(30)
        loop.call_soon_threadsafe(loop.stop)
        thread.join(10)
    assert rc == 0, out
    assert "全部通过" in out, out
    assert "已跳过" in out and "上传" in out, out


async def _served(fake, handle_cls):
    handle = handle_cls(await fake.app())
    return await handle.start(), handle
