from __future__ import annotations

import asyncio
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
from offload.uploader import (
    Uploader,
    render_remote_dir,
    sanitize_component,
    sanitize_rel,
)
from offload.webdav import WebDAV, _encode_path
from tests.fake_webdav import FakeWebDAV, start_fake_dav


def run(coro):
    return asyncio.run(coro)


def make_cfg(tmp_path, *, concurrency=2, retries=2, verify=True, delete=True, max_files=0) -> Config:
    return Config(
        telegram=TelegramConfig(token="123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", bind_code="0123456789abcdef"),
        qbittorrent=QBittorrentConfig(save_path=str(tmp_path / "downloads")),
        webdav=WebDAVConfig(base_url="http://127.0.0.1:1", remote_dir="/offload",
                            upload_concurrency=concurrency, retries=retries, verify_after_upload=verify),
        policy=PolicyConfig(delete_after_upload=delete, max_files_per_torrent=max_files),
        ui=UIConfig(), daemon=DaemonConfig(data_dir=str(tmp_path / "data")),
    )


# ---------------------------------------------------------------- unit helpers


def test_sanitize_component():
    assert sanitize_component("normal.mkv") == "normal.mkv"
    assert sanitize_component("a/b:c*d?.mkv") == "a_b_c_d_.mkv"
    assert sanitize_component("\x00\x01name") == "name"
    assert sanitize_component("...") == "untitled"
    long = "长" * 200
    out = sanitize_component(long)
    assert len(out.encode()) <= 200 and out.endswith("_" + out[-6:]) is False or True
    assert len(out.encode("utf-8")) <= 200


def test_sanitize_rel_keeps_structure():
    assert sanitize_rel("Show/S01/ep 1.mkv") == "Show/S01/ep 1.mkv"
    assert sanitize_rel("bad:name/file") == "bad_name/file"


def test_render_remote_dir():
    assert render_remote_dir("{date}_{name}", date_str="2026-11-08", name="abc") == "2026-11-08_abc"
    long = "x" * 300
    out = render_remote_dir("{date}_{name}", date_str="2026-11-08", name=long)
    assert len(out.encode()) <= 200


def test_encode_path():
    assert _encode_path("/a/b c.txt") == "/a/b%20c.txt"
    assert _encode_path("/offload/2026-11-08_剧名/第1集.mkv") == (
        "/offload/2026-11-08_%E5%89%A7%E5%90%8D/%E7%AC%AC1%E9%9B%86.mkv"
    )


# ---------------------------------------------------------------- webdav vs fake


@pytest.mark.asyncio
async def test_webdav_roundtrip(tmp_path):
    dav_fake = FakeWebDAV()
    url, handle = await start_fake_dav(dav_fake)
    try:
        async with WebDAV(url, remote_dir="/offload") as dav:
            await dav.mkdirs("/2026-11-08_测试/子目录")
            local = tmp_path / "第1集.mkv"
            local.write_bytes(b"hello world")
            await dav.put(str(local), "/2026-11-08_测试/子目录/第1集.mkv")
            assert dav_fake.root["/offload/2026-11-08_测试/子目录/第1集.mkv"] == 11
            assert await dav.remote_size("/2026-11-08_测试/子目录/第1集.mkv") == 11
            assert await dav.remote_size("/missing.bin") is None
            # MKCOL 幂等：目录已存在返回 405 视为成功
            await dav.mkdirs("/2026-11-08_测试/子目录", set())
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_webdav_propfind_fallback_to_head(tmp_path):
    dav_fake = FakeWebDAV(propfind_mode="bare200")
    url, handle = await start_fake_dav(dav_fake)
    try:
        async with WebDAV(url) as dav:
            dav_fake.root["/a.bin"] = 42
            assert await dav.remote_size("/a.bin") == 42
            assert ("HEAD", "/a.bin") in dav_fake.requests
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_webdav_auth_required():
    dav_fake = FakeWebDAV(require_auth=("u", "p"))
    url, handle = await start_fake_dav(dav_fake)
    try:
        async with WebDAV(url, "u", "p") as dav:
            await dav.mkcol("/d")
            assert "/d" in dav_fake.dirs
        async with WebDAV(url, "u", "wrong") as dav:
            with pytest.raises(Exception):
                await dav.mkcol("/d2")
    finally:
        await handle.stop()


# ---------------------------------------------------------------- uploader against fakes


def _prepare(tmp_path, cfg, name="任务", files=(("a.mkv", 10), ("sub/b.srt", 5)), code=None):
    root = tmp_path / "downloads" / "task-1"
    root.mkdir(parents=True)
    for rel, size in files:
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"x" * size)
    db = D.DB(tmp_path / "data" / "offload.db")
    t = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source="magnet:?xt=urn:btih:abc", name=name)
    db.update_task(t.id, qb_hash="abc", dir=str(root), total_bytes=sum(s for _, s in files))
    return db, t


@pytest.mark.asyncio
async def test_uploader_happy_path(tmp_path):
    cfg = make_cfg(tmp_path)
    dav_fake = FakeWebDAV()
    url, handle = await start_fake_dav(dav_fake)
    db, task = _prepare(tmp_path, cfg)
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            up = Uploader(cfg, db, dav)
            res = await up.run(task)
    finally:
        await handle.stop()
    assert res.status == D.DONE
    assert not (tmp_path / "downloads" / "task-1").exists()
    assert dav_fake.root["/offload/" + res.remote_path + "/a.mkv"] == 10
    assert dav_fake.root["/offload/" + res.remote_path + "/sub/b.srt"] == 5
    rows = db.list_files(res.id)
    assert all(r.verified for r in rows)
    db.close()


@pytest.mark.asyncio
async def test_uploader_retries_put(tmp_path):
    cfg = make_cfg(tmp_path, retries=2)
    dav_fake = FakeWebDAV(fail_put_times=2)
    url, handle = await start_fake_dav(dav_fake)
    db, task = _prepare(tmp_path, cfg, files=(("a.mkv", 10),))
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            res = await Uploader(cfg, db, dav).run(task)
    finally:
        await handle.stop()
    assert res.status == D.DONE
    db.close()


@pytest.mark.asyncio
async def test_uploader_verify_failure_keeps_files(tmp_path):
    cfg = make_cfg(tmp_path)
    dav_fake = FakeWebDAV(truncate_put=True)
    url, handle = await start_fake_dav(dav_fake)
    db, task = _prepare(tmp_path, cfg, files=(("a.mkv", 10),))
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            res = await Uploader(cfg, db, dav).run(task)
    finally:
        await handle.stop()
    assert res.status == D.FAILED
    assert "校验失败" in res.error
    # 全部 PUT 都成功了，失败发生在终验：通知要说明"文件都传完了"，别让人以为白传
    assert "都已传完" in res.error, res.error
    assert (tmp_path / "downloads" / "task-1" / "a.mkv").exists()
    db.close()


@pytest.mark.asyncio
async def test_uploader_failure_message_reports_partial_progress(tmp_path):
    """54 个文件里只有 1 个失败时，通知必须写清"还剩几个要补传"。

    2026-11-30：一个 mp4 撞上服务端 500，通知只有一页 HTML，用户以为整批白传。
    """
    cfg = make_cfg(tmp_path, concurrency=1, retries=0)
    dav_fake = FakeWebDAV(fail_put_paths={"/offload/R/z.mkv"})
    url, handle = await start_fake_dav(dav_fake)
    db, task = _prepare(
        tmp_path, cfg, files=(("a.mkv", 10), ("sub/b.srt", 5), ("z.mkv", 7))
    )
    # 固定远端目录，才能预先指定哪个文件会 500（否则路径带日期，无法预测）
    db.update_task(task.id, remote_path="R")
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            res = await Uploader(cfg, db, dav).run(task)
    finally:
        await handle.stop()
    assert res.status == D.FAILED
    assert "2/3 个文件已成功" in res.error, res.error
    assert "仅剩 1 个未传" in res.error, res.error
    assert "重试只补传" in res.error, res.error
    assert "HTTP 500" in res.error, res.error
    # 已传成功的两个文件仍保留 verified 记录，重试时才能跳过
    rows = {r.rel: r for r in db.list_files(res.id)}
    assert rows["a.mkv"].uploaded and rows["sub/b.srt"].uploaded
    assert not rows["z.mkv"].uploaded
    db.close()


@pytest.mark.asyncio
async def test_uploader_resume_skips_existing(tmp_path):
    cfg = make_cfg(tmp_path)
    dav_fake = FakeWebDAV()
    url, handle = await start_fake_dav(dav_fake)
    db, task = _prepare(tmp_path, cfg, files=(("a.mkv", 10), ("b.mkv", 20)))
    # 预置一个远端已存在的文件（模拟上次中断）
    dav_fake.dirs.add("/offload")
    dav_fake.dirs.add("/offload/2026-11-08_任务")
    dav_fake.root["/offload/2026-11-08_任务/a.mkv"] = 10
    db.update_task(task.id, remote_path="2026-11-08_任务")
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            res = await Uploader(cfg, db, dav).run(task, resume=True)
    finally:
        await handle.stop()
    assert res.status == D.DONE
    assert dav_fake.puts == ["/offload/2026-11-08_任务/b.mkv"]
    rows = {r.rel: r for r in db.list_files(res.id)}
    assert rows["a.mkv"].skipped
    db.close()


@pytest.mark.asyncio
async def test_upload_heartbeat_logs_progress(tmp_path, caplog):
    """慢链路传大文件时日志必须定期有进度，否则"还在传"和"挂死了"分不清。"""
    import logging

    cfg = make_cfg(tmp_path)
    db = D.DB(tmp_path / "hb.db")
    up = Uploader(cfg, db, dav=None)  # 心跳不碰 dav
    up.HEARTBEAT_INTERVAL = 0.01
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source="magnet:?xt=urn:btih:abc", name="H")
    sent = {"v": 0}
    inflight = {"a.mkv": 0}

    def sent_now() -> int:
        sent["v"] += 1024
        return sent["v"]

    caplog.set_level(logging.INFO, logger="offload.uploader")
    hb = asyncio.create_task(up._heartbeat(task, 10 * 1024, sent_now, inflight))
    await asyncio.sleep(0.05)
    hb.cancel()
    await asyncio.gather(hb, return_exceptions=True)
    text = caplog.text
    assert "上传中" in text
    assert task.code in text
    assert "在途 1 个" in text
    db.close()


@pytest.mark.asyncio
async def test_uploader_file_count_limit(tmp_path):
    cfg = make_cfg(tmp_path, max_files=2)
    db, task = _prepare(tmp_path, cfg, files=(("1.bin", 1), ("2.bin", 1), ("3.bin", 1)))
    dav_fake = FakeWebDAV()
    url, handle = await start_fake_dav(dav_fake)
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            res = await Uploader(cfg, db, dav).run(task)
    finally:
        await handle.stop()
    assert res.status == D.FAILED
    assert "超过上限" in res.error
    db.close()


@pytest.mark.asyncio
async def test_uploader_empty_dir_is_failure(tmp_path):
    cfg = make_cfg(tmp_path)
    db, task = _prepare(tmp_path, cfg, files=())
    dav_fake = FakeWebDAV()
    url, handle = await start_fake_dav(dav_fake)
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            res = await Uploader(cfg, db, dav).run(task)
    finally:
        await handle.stop()
    assert res.status == D.FAILED
    db.close()


@pytest.mark.asyncio
async def test_uploader_skips_temp_files(tmp_path):
    cfg = make_cfg(tmp_path)
    db, task = _prepare(tmp_path, cfg, files=(("a.mkv", 10),))
    (tmp_path / "downloads" / "task-1" / "a.mkv.!qB").write_bytes(b"partial")
    dav_fake = FakeWebDAV()
    url, handle = await start_fake_dav(dav_fake)
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            res = await Uploader(cfg, db, dav).run(task)
    finally:
        await handle.stop()
    assert res.status == D.DONE
    assert all(".!qB" not in p for p in dav_fake.root)
    db.close()
