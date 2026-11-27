from __future__ import annotations

import os
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from offload import db as D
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
from offload.notify import Notifier, split_text
from offload.qb import QBittorrent

BIND = "0123456789abcdef"
MAG = "magnet:?xt=urn:btih:ABCDEF0123456789ABCDEF0123456789ABCDEF01&dn=Show"


def make_cfg(tmp_path) -> Config:
    return Config(
        telegram=TelegramConfig(token="123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", bind_code=BIND),
        qbittorrent=QBittorrentConfig(save_path=str(tmp_path / "downloads")),
        webdav=WebDAVConfig(base_url="http://127.0.0.1:1", remote_dir="/offload"),
        policy=PolicyConfig(min_free_disk_mb=0),
        ui=UIConfig(), daemon=DaemonConfig(data_dir=str(tmp_path / "data")),
    )


class Collect2:
    def __init__(self):
        self.lines = []

    async def send(self, chat_id, text):
        self.lines.append(text)

    async def edit(self, chat_id, msg_id, text):
        pass


@pytest.fixture()
async def env(tmp_path):
    from tests.fake_qb import FakeQB

    cfg = make_cfg(tmp_path)
    os.makedirs(cfg.qbittorrent.save_path, exist_ok=True)
    db = D.DB(cfg.db_path)
    fake = FakeQB(version="5.0.3")
    url, handle = await fake.start()
    async with QBittorrent(url) as qb:
        notifier = Notifier(db, Collect2().send, Collect2().edit)
        app = BotApp(cfg, db, qb, notifier)
        yield app, db, fake
    await handle.stop()
    db.close()


@pytest.mark.asyncio
async def test_bind_and_help(env):
    app, db, fake = env
    assert "未授权" in await app.dispatch(100, "/start")
    assert "口令不对" in await app.dispatch(100, "/bind wrong")
    assert "绑定成功" in await app.dispatch(100, f"/bind {BIND}")
    assert db.is_authorized(100)
    help_text = await app.dispatch(100, "/help")
    assert "离线下载机器人" in help_text
    # 帮助里不该再提已被移除的旧命令（用户明确要求删掉这句）
    assert "已移除" not in help_text and "/task" not in help_text
    # 帮助要能在 Telegram 一行里放得下（中文按 ~2 字符宽度估算，别撑爆手机屏）
    assert max(len(x) for x in help_text.splitlines()) <= 32


@pytest.mark.asyncio
async def test_unauthorized_rate_limit(env):
    app, _db, _fake = env
    first = await app.dispatch(200, "/tasks")
    assert "未授权" in first
    assert await app.dispatch(200, "/tasks") == ""


@pytest.mark.asyncio
async def test_submit_magnet_and_dedupe(env):
    app, db, _fake = env
    await app.dispatch(1, f"/bind {BIND}")
    reply = await app.dispatch(1, MAG)
    assert "已提交" in reply and "#" in reply
    task = db.list_tasks(limit=1)[0]
    assert task.kind == "magnet" and task.name == "Show" and task.status == D.PENDING
    again = await app.dispatch(1, MAG)
    assert "已在队列中" in again


@pytest.mark.asyncio
async def test_submit_rejects_garbage(env):
    app, db, _fake = env
    await app.dispatch(1, f"/bind {BIND}")
    assert "不是磁力链接" in await app.dispatch(1, "hello world")
    assert db.list_tasks(limit=0) == []


@pytest.mark.asyncio
async def test_task_detail_and_cancel(env):
    """旧命令已取消：/task 与 /cancel 现在只回"去控制台"。"""
    app, db, _fake = env
    await app.dispatch(1, f"/bind {BIND}")
    await app.dispatch(1, MAG)
    task = db.list_tasks(limit=1)[0]
    assert "/menu" in await app.dispatch(1, f"/task {task.code}")
    assert "/menu" in await app.dispatch(1, f"/cancel {task.code}")
    assert db.get_task(task.id).status == D.PENDING


@pytest.mark.asyncio
async def test_cancel_requires_confirm_token(env):
    app, db, _fake = env
    await app.dispatch(1, f"/bind {BIND}")
    await app.dispatch(1, MAG)
    task = db.list_tasks(limit=1)[0]
    assert "/menu" in await app.dispatch(1, "/cancel ABC123 confirm")
    assert db.get_task(task.id).status == D.PENDING


@pytest.mark.asyncio
async def test_retry_only_failed(env):
    """重试改到面板：/retry 文本命令已取消，失败任务在下载列表里点"重试"。"""
    app, db, _fake = env
    await app.dispatch(1, f"/bind {BIND}")
    await app.dispatch(1, MAG)
    task = db.list_tasks(limit=1)[0]
    assert "/menu" in await app.dispatch(1, f"/retry {task.code}")
    assert db.get_task(task.id).status == D.PENDING


@pytest.mark.asyncio
async def test_clean_and_stats(env):
    app, db, _fake = env
    await app.dispatch(1, f"/bind {BIND}")
    t = db.create_task(chat_id=1, kind="magnet", source=MAG)
    db.set_status(t.id, D.DONE)
    assert "/menu" in await app.dispatch(1, "/clean")
    assert db.get_task(t.id) is not None  # 命令已取消，记录没被删
    assert "/menu" in await app.dispatch(1, "/stats")


@pytest.mark.asyncio
async def test_unknown_command(env):
    app, _db, _fake = env
    await app.dispatch(1, f"/bind {BIND}")
    assert "/menu" in await app.dispatch(1, "/nope")
    assert "/menu" in await app.dispatch(1, "/task")


def test_split_text():
    assert split_text("abc") == ["abc"]
    long = "\n".join(f"line {i}" for i in range(1000))
    parts = split_text(long, 100)
    assert all(len(p) <= 100 for p in parts)
    assert "".join(parts).replace("\n", "") == long.replace("\n", "")


def test_torrent_file_name():
    from offload.bot import torrent_file_name

    assert torrent_file_name("movie.torrent") == "movie.torrent"
    # 某些客户端给的是 Windows 路径；Linux 上 basename 不认反斜杠
    assert torrent_file_name(r"C:\fakepath\movie.torrent") == "movie.torrent"
    assert torrent_file_name("/tmp/a/b.torrent") == "b.torrent"
    assert torrent_file_name("") == "upload.torrent"


@pytest.mark.asyncio
async def test_unauthorized_cache_is_bounded(env):
    """未授权限速表不能随 chat_id 无限增长（长期运行 + 陌生会话）。"""
    app, _db, _fake = env
    for i in range(1005):
        await app.dispatch(10_000 + i, "/tasks")
    assert len(app._unauth_last) <= 1000


@pytest.mark.asyncio
async def test_purge_command_is_removed(env):
    """/purge 已取消：失败任务的本地文件改在下载列表里"取消 → 删除"。"""
    app, db, _fake = env
    await app.dispatch(1, f"/bind {BIND}")
    task = db.create_task(chat_id=1, kind="magnet", source=MAG)
    task_dir = Path(app.cfg.qbittorrent.save_path) / task.code
    task_dir.mkdir(parents=True)
    (task_dir / "part.bin").write_bytes(b"x" * 1024)
    db.set_status(task.id, D.FAILED, error="boom")
    db.update_task(task.id, dir=str(task_dir), finished_at=int(time.time()) - 8 * 86400)

    assert "/menu" in await app.dispatch(1, "/purge 7")
    assert task_dir.exists()  # 命令没了，什么也不该删
    assert db.get_task(task.id).status == D.FAILED

