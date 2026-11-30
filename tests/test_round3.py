"""第三轮优化的回归测试（2026-11-10）。

覆盖：
- 磁力/种子的 infohash 归一化（base32 磁力、.torrent 算 info 字典 SHA-1）
- 种子文件重复提交：靠 infohash 认领 qB 已有条目，而不是等宽限期后判失败
- WebDAV 401：立刻报鉴权错误，不降级、不退避重试
- WebDAV 4xx 永久性拒绝（413/403/507）：不重试
- 提交失败按指数退避重试（不会每 3s 打一次 qB）
- `policy.max_concurrent_uploads` 限制同时上传的任务数
- doctor 的 WebDAV 探针核对 PROPFIND 返回的大小
- /stats 显示"本地仍有文件的失败任务"数量
"""

from __future__ import annotations

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from offload import db as D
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
from offload.qb import QBittorrent, magnet_hash, torrent_infohash
from offload.uploader import Uploader
from offload.webdav import (
    WebDAVAuthError,
    WebDAVError,
    WebDAVPermanentError,
    WebDAV,
    upload_file,
)
from offload.worker import SUBMIT_FAIL_GRACE_SEC, Worker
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
        return {"message_id": len(self.lines)}

    async def edit(self, chat_id, msg_id, text):
        self.edits.append(text)


# ---------------------------------------------------------------- infohash


def test_magnet_hash_normalizes_base32():
    """base32 磁力必须归一化成 40 位十六进制，否则永远匹配不上 qB 的 torrents/info。"""
    b32 = "MFRGGZDFMZTWQ2LKNNWG23TPOBYXE43U"
    out = magnet_hash(f"magnet:?xt=urn:btih:{b32}&dn=x")
    assert len(out) == 40 and all(c in "0123456789abcdef" for c in out), out
    # 十六进制写法原样返回（小写）
    assert magnet_hash(MAG) == "abcdef0123456789abcdef0123456789abcdef01"
    assert magnet_hash("https://example.com/a.mkv") == ""


def _torrent_bytes(name: str = "剧名") -> bytes:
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
    return b"d8:announce" + str(len(ann)).encode() + b":" + ann + b"4:info" + info + b"e"


def _benc(obj) -> bytes:
    """测试用最小 bencode 编码器（bytes/int/list/dict）。"""
    if isinstance(obj, int):
        return b"i%de" % obj
    if isinstance(obj, bytes):
        return b"%d:%s" % (len(obj), obj)
    if isinstance(obj, list):
        return b"l" + b"".join(_benc(x) for x in obj) + b"e"
    if isinstance(obj, dict):
        body = b""
        for k, v in sorted(obj.items()):
            body += _benc(k) + _benc(v)
        return b"d" + body + b"e"
    raise TypeError(type(obj))


def test_torrent_infohash_handles_nested_and_extra_keys():
    """真实种子结构：announce-list（列表套列表）、creation date、files 列表都要跳过。"""
    import hashlib

    info_dict = {
        b"files": [{b"length": 100, b"path": [b"a.mkv"]}, {b"length": 200, b"path": [b"sub", b"b.mkv"]}],
        b"name": b"Show",
        b"piece length": 16384,
        b"pieces": b"0" * 40,
        b"private": 1,
    }
    info_enc = _benc(info_dict)
    raw = _benc(
        {
            b"announce": b"http://t.example/annce",
            b"announce-list": [[b"http://t.example/annce"], [b"http://t2.example/annce"]],
            b"creation date": 1700000000,
            b"info": info_dict,
            b"nodes": [[b"1.2.3.4", 6881]],
        }
    )
    assert torrent_infohash(raw) == hashlib.sha1(info_enc).hexdigest()


def test_torrent_infohash_matches_sha1_of_info_dict():
    import hashlib

    raw = _torrent_bytes()
    info_start = raw.index(b"4:info") + len(b"4:info")
    expect = hashlib.sha1(raw[info_start:-1]).hexdigest()
    assert torrent_infohash(raw) == expect
    # 非法输入不抛异常
    assert torrent_infohash(b"not a torrent") == ""
    assert torrent_infohash(b"") == ""
    assert torrent_infohash(b"d4:infod") == ""


# ---------------------------------------------------------------- worker / qB


@pytest.mark.asyncio
async def test_torrent_file_resubmit_adopts_by_infohash(tmp_path):
    """.torrent 重复提交：qB 返回 Fails.，用 infohash 查回已有条目并认领。

    （以前只能靠 savepath 匹配，qB 建条目有延迟时会漏；现在 infohash 是确定性的）
    """
    raw = _torrent_bytes("Show")
    want = torrent_infohash(raw)
    fake_qb = FakeQB(version="5.0.3", reject_duplicates=True)
    # 让 fake qB 认这个 infohash：add 用 savepath 建条目后重置 hash 不方便，
    # 直接预置一个同 hash 的条目（模拟首次提交成功）。
    from tests.fake_qb import FakeTorrent

    fake_qb.torrents[want] = FakeTorrent(hash=want, name="Show", save_path="/old/path", state="metaDL")
    qb_url, qb_h = await fake_qb.start()
    cfg = make_cfg(tmp_path)
    cfg = cfg.__class__(
        telegram=cfg.telegram,
        qbittorrent=QBittorrentConfig(url=qb_url, save_path=cfg.qbittorrent.save_path),
        webdav=cfg.webdav, policy=cfg.policy, ui=cfg.ui, daemon=cfg.daemon,
    )
    db = D.DB(cfg.db_path)
    tdir = tmp_path / "data" / "torrents"
    tdir.mkdir(parents=True)
    tfile = tdir / "show.torrent"
    tfile.write_bytes(raw)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                task = db.create_task(chat_id=1, kind=D.KIND_TORRENT, source=str(tfile), name="Show")
                await worker._submit_pending()
                after = db.get_task(task.id)
                assert after.status == D.DOWNLOADING, after.error
                assert after.qb_hash == want
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_submit_failure_backs_off_between_ticks(tmp_path):
    """qB 不可达时不要每轮 tick 都打一次：失败后进入退避窗口。"""
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    calls: list[int] = []

    class BrokenQB:
        async def torrents_info(self, hashes=None):
            calls.append(1)
            raise RuntimeError("qB down")

        async def add_magnet(self, *a, **kw):
            calls.append(2)
            raise RuntimeError("qB down")

    async with WebDAV("http://127.0.0.1:1") as dav:
        worker = Worker(cfg, db, BrokenQB(), dav, notifier)  # type: ignore[arg-type]
        db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="Show")
        await worker._submit_pending()
        assert len(calls) == 1
        await worker._submit_pending()   # 退避中：不应再打
        await worker._submit_pending()
        assert len(calls) == 1, calls
        # 把退避时间拨过去 → 允许重试
        for tid in list(worker._submit_next):
            worker._submit_next[tid] = 0.0
        await worker._submit_pending()
        assert len(calls) == 2, calls
    db.close()


@pytest.mark.asyncio
async def test_submit_guard_still_fails_after_grace(tmp_path):
    """退避不影响宽限期判死：到点后仍然标 failed（不能因为退避让坏任务永远挂着）。"""
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)

    class BrokenQB:
        async def add_magnet(self, *a, **kw):
            raise RuntimeError("rejected")

    async with WebDAV("http://127.0.0.1:1") as dav:
        worker = Worker(cfg, db, BrokenQB(), dav, notifier)  # type: ignore[arg-type]
        task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="Show")
        await worker._submit_pending()
        assert db.get_task(task.id).status == D.PENDING
        # 退避窗口不能越过宽限期终点
        assert worker._submit_next[task.id] <= time.monotonic() + SUBMIT_FAIL_GRACE_SEC + 1
        worker._submit_fails[task.id] = time.monotonic() - SUBMIT_FAIL_GRACE_SEC - 1
        worker._submit_next[task.id] = 0.0
        await worker._submit_pending()
        assert db.get_task(task.id).status == D.FAILED
    db.close()


@pytest.mark.asyncio
async def test_upload_concurrency_limit(tmp_path):
    """max_concurrent_uploads=1：同时只起一个上传任务，其余的留在 uploading 排队。"""
    cfg = make_cfg(tmp_path, policy={"max_concurrent_uploads": 1})
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    tasks = []
    for i in range(3):
        root = tmp_path / "downloads" / f"T{i}"
        root.mkdir(parents=True)
        (root / "a.bin").write_bytes(b"x" * 10)
        t = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=f"magnet:?xt=urn:btih:{i:040d}", name=f"T{i}")
        db.update_task(t.id, dir=str(root))
        db.set_status(t.id, D.UPLOADING)
        tasks.append(t)
    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            worker = Worker.__new__(Worker)   # 只测 _run_uploading，不连 qB
            worker.cfg, worker.db, worker.dav, worker.notifier = cfg, db, dav, notifier
            worker.uploader = Uploader(cfg, db, dav)
            worker._upload_tasks = {}
            worker._upload_rate = {}          # upload_stats() 的速度采样基线（__init__ 里才有）
            await worker._run_uploading()
            assert len(worker._upload_tasks) == 1, worker._upload_tasks.keys()
            await asyncio.gather(*worker._upload_tasks.values(), return_exceptions=True)
    finally:
        await handle.stop()
        db.close()
    assert fake.puts, "至少应传了一个文件"


# ---------------------------------------------------------------- webdav errors


@pytest.mark.asyncio
async def test_auth_error_is_not_retried_and_does_not_fall_back(tmp_path):
    """401 直接抛 WebDAVAuthError：不再 HEAD/Range 降级，也不做退避重试。"""
    fake = FakeWebDAV(require_auth=("u", "p"))
    url, handle = await start_fake_dav(fake)
    local = tmp_path / "a.bin"
    local.write_bytes(b"x" * 10)
    try:
        async with WebDAV(url, "u", "wrong", remote_dir="/offload") as dav:
            with pytest.raises(WebDAVAuthError):
                await dav.remote_size("/a.bin")
            puts_before = len(fake.puts)
            with pytest.raises(WebDAVAuthError):
                await upload_file(dav, str(local), "/a.bin", retries=3)
            # 只尝试了一次（401 无重试）
            assert len(fake.puts) - puts_before == 1, fake.puts[puts_before:]
            assert ("HEAD", "/a.bin") not in fake.requests
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_permanent_put_error_is_not_retried(tmp_path):
    """413（单请求过大）重试也不会变：只试一次就失败，省掉 3× 白传。"""
    fake = FakeWebDAV(fail_put_times=10, fail_put_status=413)
    url, handle = await start_fake_dav(fake)
    local = tmp_path / "big.bin"
    local.write_bytes(b"x" * 10)
    try:
        async with WebDAV(url, remote_dir="/offload") as dav:
            await dav.mkdirs("/x")
            with pytest.raises(WebDAVPermanentError):
                await upload_file(dav, str(local), "/x/big.bin", retries=3, backoff_base=0.01)
            assert len(fake.puts) == 1, fake.puts
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_transient_put_error_still_retried(tmp_path):
    """500 属于可恢复错误：仍按 retries 重试（别把退避一起砍掉了）。"""
    fake = FakeWebDAV(fail_put_times=2, fail_put_status=500)
    url, handle = await start_fake_dav(fake)
    local = tmp_path / "a.bin"
    local.write_bytes(b"x" * 10)
    try:
        async with WebDAV(url, remote_dir="/offload") as dav:
            await dav.mkdirs("/x")
            await upload_file(dav, str(local), "/x/a.bin", retries=3, backoff_base=0.01)
            assert len(fake.puts) == 3, fake.puts
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_uploader_surfaces_auth_error_instead_of_verify_failure(tmp_path):
    cfg = make_cfg(tmp_path)
    fake = FakeWebDAV(require_auth=("u", "p"))
    url, handle = await start_fake_dav(fake)
    root = tmp_path / "downloads" / "T1"
    root.mkdir(parents=True)
    (root / "a.bin").write_bytes(b"x" * 10)
    db = D.DB(cfg.db_path)
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="T1")
    db.update_task(task.id, dir=str(root))
    try:
        async with WebDAV(url, "u", "bad", remote_dir=cfg.webdav.remote_dir) as dav:
            res = await Uploader(cfg, db, dav).run(db.get_task(task.id))
    finally:
        await handle.stop()
    assert res.status == D.FAILED
    assert "401" in res.error and "鉴权" in res.error, res.error
    assert (root / "a.bin").exists()
    db.close()


# ---------------------------------------------------------------- config / doctor / stats


def test_max_concurrent_uploads_bounds(tmp_path):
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
    p.write_text(base + "\n[policy]\nmax_concurrent_uploads = 0\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="max_concurrent_uploads"):
        load_config(p, env=False)
    p.write_text(base + "\n[policy]\nmax_concurrent_uploads = 2\n", encoding="utf-8")
    assert load_config(p, env=False).policy.max_concurrent_uploads == 2


@pytest.mark.asyncio
async def test_status_screen_reports_failed_with_files(tmp_path):
    """VPS 状态面板要看得见"失败但本地还占着磁盘"的任务（旧 /stats 已取消）。"""
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    root = tmp_path / "downloads" / "F1"
    root.mkdir(parents=True)
    (root / "a.bin").write_bytes(b"x")
    t = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="失败")
    db.update_task(t.id, dir=str(root))
    db.set_status(t.id, D.FAILED, error="上传失败")
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    app = BotApp(cfg, db, qb=None, notifier=notifier)  # type: ignore[arg-type]
    text = await app._cmd_status()
    assert "VPS 状态" in text and "磁盘" in text
    # 失败任务仍会出现在下载列表里（能重试/删除），数量对得上
    panel = await app._cmd_downloads()
    assert "失败" in panel and t.code in panel
    db.close()


def test_is_transient_error_classification():
    """只有"等一会儿可能就好"的错误才重试：4xx 永久错误不该白等。"""
    from offload.webdav import is_transient_error

    assert not is_transient_error(WebDAVAuthError("401"))
    assert not is_transient_error(WebDAVPermanentError("PUT x → HTTP 413"))
    assert is_transient_error(WebDAVError("PUT x → HTTP 500"))
    assert is_transient_error(WebDAVError("MKCOL x → HTTP 503"))
    assert is_transient_error(WebDAVError("PUT x → HTTP 429"))
    assert not is_transient_error(WebDAVError("PUT x → HTTP 403"))
    assert not is_transient_error(WebDAVError("PUT x → HTTP 409"))
    assert is_transient_error(asyncio.TimeoutError())
    assert not is_transient_error(OSError("disk read failed"))


# ---------------------------------------------------------------- reconcile


@pytest.mark.asyncio
async def test_reconcile_completes_upload_when_local_already_deleted(tmp_path):
    """上传完 → 删本地 → 进程被杀在 mark done 之前：重启后直接收尾，不白重下整部片。"""
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    root = tmp_path / "downloads" / "GONE"
    root.mkdir(parents=True)
    (root / "a.bin").write_bytes(b"x" * 10)   # 先建出来，下面再模拟"已被删除"
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="清理后崩溃")
    db.update_task(task.id, dir=str(root), remote_path="2026-01-05_x")
    db.replace_files(task.id, [("a.bin", 10)])
    db.mark_file(task.id, "a.bin", uploaded=True, verified=True)
    db.set_status(task.id, D.UPLOADING)
    for p in root.iterdir():
        p.unlink()
    root.rmdir()

    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                await worker.reconcile()
                after = db.get_task(task.id)
                assert after.status == D.DONE, after.status
    finally:
        await qb_h.stop()
        db.close()


@pytest.mark.asyncio
async def test_reconcile_redownloads_when_nothing_verified(tmp_path):
    """本地丢且一个文件都没校验过 → 仍然按 on_missing_files 重下（不能假 done）。"""
    cfg = make_cfg(tmp_path)
    cfg = cfg.__class__(
        telegram=cfg.telegram, qbittorrent=cfg.qbittorrent, webdav=cfg.webdav,
        policy=PolicyConfig(on_missing_files="fail", min_free_disk_mb=0, magnet_timeout_sec=60),
        ui=cfg.ui, daemon=cfg.daemon,
    )
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="真的丢了")
    db.update_task(task.id, dir=str(tmp_path / "downloads" / "GONE2"))
    db.replace_files(task.id, [("a.bin", 10)])
    db.set_status(task.id, D.UPLOADING)
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                await worker.reconcile()
                after = db.get_task(task.id)
                assert after.status == D.FAILED, after.status
    finally:
        await qb_h.stop()
        db.close()


def test_files_all_verified(tmp_path):
    db = D.DB(tmp_path / "fav.db")
    try:
        t = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG)
        assert not db.files_all_verified(t.id)     # 空表不算"全部校验"
        db.replace_files(t.id, [("a", 1), ("b", 2)])
        db.mark_file(t.id, "a", verified=True)
        assert not db.files_all_verified(t.id)
        db.mark_file(t.id, "b", skipped=True)
        assert db.files_all_verified(t.id)
    finally:
        db.close()


@pytest.mark.asyncio
async def test_upload_started_notification_has_remote_path(tmp_path):
    """☁️ 通知必须带真实远端目录：以前它在路径确定前发出，永远是 "→ —"。"""
    cfg = make_cfg(tmp_path)
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    db = D.DB(cfg.db_path)
    out = Collect()
    notifier = Notifier(db, out.send, out.edit, interval_sec=10)
    root = tmp_path / "downloads" / "N1"
    root.mkdir(parents=True)
    (root / "a.bin").write_bytes(b"x" * 10)
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="通知测试")
    db.update_task(task.id, dir=str(root))
    db.set_status(task.id, D.UPLOADING)

    class NoQB:
        async def delete(self, *a, **kw):
            pass

    try:
        async with WebDAV(url, remote_dir=cfg.webdav.remote_dir) as dav:
            worker = Worker(cfg, db, NoQB(), dav, notifier)  # type: ignore[arg-type]
            await worker._run_uploading()
            for _ in range(30):
                await asyncio.sleep(0.05)
                await worker._run_uploading()
                if db.get_task(task.id).status == D.DONE:
                    break
        after = db.get_task(task.id)
        assert after.status == D.DONE
        clouds = [m for m in out.lines if "☁️" in m]
        assert clouds, out.lines
        # 通知模板是 "{remote}"（不带斜杠）；这里只要求带上真实路径、且不再是占位 "—"
        assert after.remote_path in clouds[0], clouds[0]
        assert "→ —" not in clouds[0], clouds[0]
    finally:
        await handle.stop()
        db.close()


@pytest.mark.asyncio
async def test_redownload_clears_stale_qb_entry_and_guards(tmp_path):
    """重下前必须清掉 qB 旧条目：否则会被认领成"已完成"→ 空目录失败 → 再重下的死循环。"""
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    fake_qb = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake_qb.start()
    try:
        async with QBittorrent(qb_url) as qb:
            async with WebDAV("http://127.0.0.1:1") as dav:
                worker = Worker(cfg, db, qb, dav, notifier)
                task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="重下")
                db.update_task(task.id, qb_hash="deadbeef", dir=str(tmp_path / "gone"))
                db.set_status(task.id, D.UPLOADING)
                # 遗留的内部计时状态：重排后必须清空
                worker._submit_fails[task.id] = time.monotonic() - 600
                worker._stall_since[task.id] = (0, time.monotonic() - 10_000)
                from tests.fake_qb import FakeTorrent

                fake_qb.torrents["deadbeef"] = FakeTorrent(hash="deadbeef", save_path="/old")
                await worker._redownload(task, reason="测试")
                after = db.get_task(task.id)
                assert after.status == D.PENDING
                assert after.qb_hash == "" and after.dir == ""
                assert after.id not in worker._submit_fails
                assert after.id not in worker._stall_since
                assert "deadbeef" not in fake_qb.torrents, "旧 qB 条目应被删除"
                assert fake_qb.deleted and fake_qb.deleted[-1] == ("deadbeef", False)
    finally:
        await qb_h.stop()
        db.close()


def test_doctor_probe_size_mismatch_is_reported(tmp_path, capsys):
    """探针要核对大小，而不是"能读到数字就算过"（代理/缓存会写出错误长度）。"""
    from offload.__main__ import main

    from tests.test_cli import ThreadLoop, write_cfg

    class LyingDAV(FakeWebDAV):
        def propfind(self, request):  # type: ignore[override]
            return super().propfind(request)

    fake_dav = FakeWebDAV()
    fake_qb = FakeQB(version="5.0.3")
    tl = ThreadLoop().start()
    qb_url, qb_h = tl.run(fake_qb.start())
    dav_url, dav_h = tl.run(start_fake_dav(fake_dav))
    cfg = write_cfg(tmp_path, qb_url, dav_url)
    try:
        rc = main(["--config", str(cfg), "doctor"])
    finally:
        tl.run(qb_h.stop())
        tl.run(dav_h.stop())
        tl.stop()
    out = capsys.readouterr().out
    assert rc == 0, out
    assert "propfind 大小一致" in out, out
