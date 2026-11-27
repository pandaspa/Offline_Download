"""种子体检（torrent_check）与相关改动的回归测试。

覆盖
- 做种情况判定的九种结论（有资源 / 排队 / 端口不可达 / tracker 全挂 / 真无源 / 元数据未拿到…）
- tracker 明细的解析（真实 tracker 与 qB 合成的 `** [DHT] **`）
- /check 命令、提交后自动体检通知、公共 tracker 一次性补齐、无源提前止损
- qB 偏好下发：队列默认关闭、新旧键名都发、固定端口
"""

from __future__ import annotations

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from offload import db as D
from offload import torrent_check as tc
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
from offload.qb import PUBLIC_TRACKERS, QBittorrent
from offload.worker import Worker
from tests.fake_qb import FakeQB, FakeTorrent

MAG = "magnet:?xt=urn:btih:ABCDEF0123456789ABCDEF0123456789ABCDEF01&dn=Show"
HASH = "abcdef0123456789abcdef0123456789abcdef01"
BIND = "0123456789abcdef"


def make_cfg(tmp_path, **pol) -> Config:
    return Config(
        telegram=TelegramConfig(token="123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", bind_code=BIND),
        qbittorrent=QBittorrentConfig(save_path=str(tmp_path / "downloads")),
        webdav=WebDAVConfig(base_url="http://127.0.0.1:1", remote_dir="/offload"),
        policy=PolicyConfig(min_free_disk_mb=0, magnet_timeout_sec=60, **pol),
        ui=UIConfig(),
        daemon=DaemonConfig(data_dir=str(tmp_path / "data")),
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


def _healthy(qb, *, size=4096, num_seeds=8, num_complete=12, availability=3.0, state="downloading"):
    return FakeTorrent(
        hash=HASH,
        name="剧名",
        state=state,
        size=size,
        amount_left=size,
        num_seeds=num_seeds,
        num_complete=num_complete,
        num_leechs=2,
        num_incomplete=5,
        availability=availability,
    )


# ---------------------------------------------------------------- 判定逻辑


@pytest.mark.asyncio
async def test_verdict_ok_when_seeders_connected():
    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent)
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            rep = await tc.check(qb, HASH)
    finally:
        await handle.stop()
    assert rep.verdict == tc.V_OK
    assert rep.has_resource and not rep.definitive_dead
    assert rep.seeds_reported == 12 and rep.seeds_connected == 8
    assert "正常下载" in rep.title
    text = rep.format(code="ABC123")
    assert "做种者：tracker 报告 12　已连 8" in text
    assert "Tracker（" in text


@pytest.mark.asyncio
async def test_verdict_metadata_when_no_metadata_yet():
    """metaDL / size=0：这时做种情况无从判断，不能报"没资源"。"""
    fake = FakeQB()
    fake.torrents[HASH] = FakeTorrent(hash=HASH, name="x", state="metaDL", size=0, amount_left=0)
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            rep = await tc.check(qb, HASH)
    finally:
        await handle.stop()
    assert rep.verdict == tc.V_METADATA
    assert ".torrent" in rep.advice()  # 建议用种子文件绕过元数据阶段


@pytest.mark.asyncio
async def test_verdict_queued_is_not_no_source():
    """queuedDL 是 qB 队列上限，绝不能判成"没资源"。"""
    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent, num_seeds=0, num_complete=0, availability=0.0,
                                   state="queuedDL")
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            rep = await tc.check(qb, HASH)
    finally:
        await handle.stop()
    assert rep.verdict == tc.V_QUEUED
    assert not rep.definitive_dead
    assert "队列" in rep.title


@pytest.mark.asyncio
async def test_verdict_unreachable_when_reported_but_none_connected():
    """tracker 报了 20 个做种者，但本机一个都没连上 → 端口/网络，不是没资源。"""
    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent, num_seeds=0, num_complete=20, availability=0.0)
    fake.transfer = {"connection_status": "firewalled"}
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            rep = await tc.check(qb, HASH)
    finally:
        await handle.stop()
    assert rep.verdict == tc.V_UNREACHABLE
    assert rep.firewalled and not rep.definitive_dead
    assert "放行" in rep.advice()
    assert "firewalled" not in rep.title and rep.format().count("端口未放行") >= 1


def test_unreachable_advice_respects_connected_status():
    """端口明明是通的，就别让人去放行安全组。"""
    rep = tc.HealthReport(verdict=tc.V_UNREACHABLE, connection_status="connected")
    assert "端口是通的" in rep.advice()
    assert "放行" not in rep.advice()


@pytest.mark.asyncio
async def test_verdict_no_source_when_really_dead():
    """元数据有了、tracker 正常工作、报告 0 做种 → 确实没资源，可提前判死。"""
    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent, num_seeds=0, num_complete=0, availability=0.0,
                                   state="stalledDL")
    fake.trackers[HASH] = [
        {"url": "** [DHT] **", "status": 2, "num_peers": 0, "msg": ""},
        {"url": "udp://tracker.opentrackr.org:1337/announce", "status": 2,
         "num_seeds": 0, "num_leeches": 0, "num_peers": 0, "msg": ""},
    ]
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            rep = await tc.check(qb, HASH)
    finally:
        await handle.stop()
    assert rep.verdict == tc.V_NO_SOURCE
    assert rep.definitive_dead
    assert tc.format_no_speed_advice(rep).startswith("全网 0 做种者")
    assert any("stalledDL" in n for n in rep.notes)


@pytest.mark.asyncio
async def test_no_source_with_partial_pieces_is_not_definitive():
    """可用性 > 0：至少曾连到过做种者，慢但不该判死（哪怕 tracker 报 0 做种）。"""
    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent, num_seeds=0, num_complete=0, availability=0.4,
                                   state="stalledDL")
    fake.trackers[HASH] = [
        {"url": "** [DHT] **", "status": 2, "num_peers": 0, "msg": ""},
        {"url": "udp://a.example:1337/announce", "status": 2,
         "num_seeds": 0, "num_leeches": 0, "num_peers": 0, "msg": ""},
    ]
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            rep = await tc.check(qb, HASH)
    finally:
        await handle.stop()
    assert rep.verdict == tc.V_NO_SOURCE
    assert not rep.definitive_dead
    assert any("可用" in n for n in rep.notes)


@pytest.mark.asyncio
async def test_verdict_tracker_dead_when_all_fail_and_dht_down():
    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent, num_seeds=0, num_complete=0, availability=0.0)
    fake.trackers[HASH] = [
        {"url": "** [DHT] **", "status": 0, "num_peers": 0, "msg": "disabled"},
        {"url": "udp://dead.example:1337/announce", "status": 4, "msg": "Connection refused"},
    ]
    fake.transfer = {"dht_nodes": 0}
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            rep = await tc.check(qb, HASH)
    finally:
        await handle.stop()
    assert rep.verdict == tc.V_TRACKER_DEAD
    assert rep.trackers_real and rep.trackers_failed == 1
    assert not rep.dht_working
    assert "Connection refused" in rep.format()


@pytest.mark.asyncio
async def test_verdict_missing_and_bad_hash():
    fake = FakeQB()
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            rep = await tc.check(qb, "deadbeef" * 5)
            empty = await tc.check(qb, "")
    finally:
        await handle.stop()
    assert rep.verdict == tc.V_MISSING and "找不到" in rep.title
    assert empty.verdict == tc.V_MISSING


@pytest.mark.asyncio
async def test_verdict_completed_and_error():
    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent, state="uploading")
    fake.torrents[HASH].progress = 1.0
    fake.torrents[HASH].amount_left = 0
    other = "f" * 40
    fake.torrents[other] = FakeTorrent(hash=other, name="坏", state="error")
    url, handle = await fake.start()
    try:
        async with QBittorrent(url) as qb:
            done = await tc.check(qb, HASH)
            bad = await tc.check(qb, other)
    finally:
        await handle.stop()
    assert done.verdict == tc.V_COMPLETED
    assert bad.verdict == tc.V_ERROR


def test_missing_trackers_only_adds_unused():
    rep = tc.HealthReport(qb_hash=HASH)
    rep.trackers = [tc.TrackerLine(url=PUBLIC_TRACKERS[0]), tc.TrackerLine(url="** [DHT] **")]
    extra = tc.missing_trackers(rep, PUBLIC_TRACKERS)
    assert PUBLIC_TRACKERS[0] not in extra
    assert len(extra) == len(PUBLIC_TRACKERS) - 1


def test_public_trackers_include_http_and_known_live():
    """纯 UDP 列表在 UDP 被封的机器上等于没有 tracker；demonii 早已停运。"""
    assert any(u.startswith("https://") for u in PUBLIC_TRACKERS)
    assert all("demonii" not in u for u in PUBLIC_TRACKERS)


# ---------------------------------------------------------------- 面板"种子状态"

@pytest.mark.asyncio
async def test_panel_torrents_screen_shows_seeding(tmp_path):
    """旧 /check 命令已取消；种子状态改到控制台按钮（数据仍走 torrent_check）。"""
    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent)
    url, handle = await fake.start()
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    try:
        qb = QBittorrent(url)
        await qb.open()
        app = BotApp(cfg, db, qb, notifier)
        await app.dispatch(1, f"/bind {BIND}")
        task = db.create_task(chat_id="1", kind=D.KIND_MAGNET, source=MAG, name="剧名")
        db.update_task(task.id, qb_hash=HASH)
        db.set_status(task.id, D.DOWNLOADING)
        # 旧命令已取消：只提示去控制台
        assert "/menu" in await app.dispatch(1, f"/check {task.code}")
        # 控制台按钮：结论与明细都要在
        reply = await app.callback(1, "th")
        assert "种子状态" in reply
        assert "剧名" in reply and f"#{task.code}" in reply
        assert "正常下载" in reply, reply
        assert "做种者：" in reply
        # 未绑定 hash 的下载中任务：按磁力 btih 现查，不会整页失败
        t2 = db.create_task(chat_id="1", kind=D.KIND_MAGNET, source=MAG, name="剧名2")
        db.set_status(t2.id, D.DOWNLOADING)
        reply2 = await app.callback(1, "th")
        assert "剧名2" in reply2, reply2
        await qb.close()
    finally:
        db.close()
        await handle.stop()


@pytest.mark.asyncio
async def test_panel_torrents_empty_and_pending(tmp_path):
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    fake = FakeQB()
    url, handle = await fake.start()
    notifier = Notifier(db, Collect().send, Collect().edit, interval_sec=10)
    try:
        qb = QBittorrent(url)
        await qb.open()
        app = BotApp(cfg, db, qb, notifier)
        await app.dispatch(1, f"/bind {BIND}")
        reply = await app.callback(1, "th")
        assert "当前没有正在下载的种子" in reply, reply
        await qb.close()
    finally:
        db.close()
        await handle.stop()

# ---------------------------------------------------------------- worker 自动体检


async def _worker_with(tmp_path, fake: FakeQB, **pol):
    cfg = make_cfg(tmp_path, **pol)
    db = D.DB(cfg.db_path)
    out = Collect()
    notifier = Notifier(db, out.send, out.edit, interval_sec=10)
    url, handle = await fake.start()
    qb = QBittorrent(url)
    await qb.open()
    worker = Worker(cfg, db, qb, None, notifier)
    return cfg, db, out, notifier, qb, worker, handle


@pytest.mark.asyncio
async def test_worker_announces_health_once_and_autofixes_trackers(tmp_path):
    """提交后自动体检一次 → 发一条体检消息；无源时补公共 tracker 并 reannounce（只做一次）。"""
    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent, num_seeds=0, num_complete=0, availability=0.0,
                                   state="stalledDL")
    fake.trackers[HASH] = [
        {"url": "udp://only.example:1337/announce", "status": 2,
         "num_seeds": 0, "num_leeches": 0, "num_peers": 0, "msg": ""},
    ]
    cfg, db, out, _n, qb, worker, handle = await _worker_with(tmp_path, fake)
    try:
        task = db.create_task(chat_id="1", kind=D.KIND_MAGNET, source=MAG, name="剧名")
        db.update_task(task.id, qb_hash=HASH)
        db.set_status(task.id, D.DOWNLOADING)
        # 第一次 tick 只锚定时间
        worker._health_at[task.id] = time.monotonic() - 120
        await worker._poll_downloading()
        assert any("种子体检" in line for line in out.lines), out.lines
        assert "全网没有做种者" in "\n".join(out.lines)
        assert fake.added_trackers, "应该补公共 tracker"
        added = fake.added_trackers[0][1]
        assert "udp://only.example:1337/announce" not in added
        assert fake.reannounced == [HASH]
        # 再 tick 一次：不重复补、不重复发
        worker._health_at[task.id] = time.monotonic() - 600
        await worker._poll_downloading()
        assert len(fake.added_trackers) == 1
        assert sum("种子体检" in line for line in out.lines) == 1
        assert worker.health_of(task.id).verdict == tc.V_NO_SOURCE
        await qb.close()
    finally:
        db.close()
        await handle.stop()


@pytest.mark.asyncio
async def test_worker_no_source_timeout_fails_task(tmp_path):
    """确实无资源 → no_source_timeout_sec 到点判失败（不用等 stall_timeout_sec 24h）。"""
    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent, num_seeds=0, num_complete=0, availability=0.0,
                                   state="stalledDL")
    fake.trackers[HASH] = [
        {"url": "** [DHT] **", "status": 2, "num_peers": 0, "msg": ""},
        {"url": "udp://a.example:1337/announce", "status": 2,
         "num_seeds": 0, "num_leeches": 0, "num_peers": 0, "msg": ""},
    ]
    cfg, db, out, _n, qb, worker, handle = await _worker_with(
        tmp_path, fake, no_source_timeout_sec=120, tracker_autofix=False
    )
    try:
        task = db.create_task(chat_id="1", kind=D.KIND_MAGNET, source=MAG, name="剧名")
        db.update_task(task.id, qb_hash=HASH)
        db.set_status(task.id, D.DOWNLOADING)
        worker._health_at[task.id] = time.monotonic() - 120
        await worker._poll_downloading()   # 首检：记录 _no_source_since
        assert db.get_task(task.id).status == D.DOWNLOADING
        worker._no_source_since[task.id] = time.monotonic() - 130
        worker._health_at[task.id] = time.monotonic() - 600
        await worker._poll_downloading()
        final = db.get_task(task.id)
        assert final.status == D.FAILED, final.error
        assert "0 做种者" in final.error or "无资源" in final.error, final.error
        assert any("❌" in line for line in out.lines)
        await qb.close()
    finally:
        db.close()
        await handle.stop()


@pytest.mark.asyncio
async def test_worker_does_not_fail_when_queueing(tmp_path):
    """queuedDL：既不是停滞也不是无源，不能被提前判死；首检给出"排队"结论后不再复查。"""
    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent, num_seeds=0, num_complete=0, availability=0.0,
                                   state="queuedDL")
    cfg, db, out, _n, qb, worker, handle = await _worker_with(
        tmp_path, fake, no_source_timeout_sec=120, tracker_autofix=False
    )
    try:
        task = db.create_task(chat_id="1", kind=D.KIND_MAGNET, source=MAG)
        db.update_task(task.id, qb_hash=HASH)
        db.set_status(task.id, D.DOWNLOADING)
        worker._health_at[task.id] = time.monotonic() - 120
        worker._no_source_since[task.id] = time.monotonic() - 9999
        await worker._poll_downloading()
        assert db.get_task(task.id).status == D.DOWNLOADING
        assert worker._health[task.id].verdict == tc.V_QUEUED
        assert not worker._health[task.id].definitive_dead
        await qb.close()
    finally:
        db.close()
        await handle.stop()


# ---------------------------------------------------------------- qB 偏好


def test_qb_prefs_disable_queueing_and_send_both_key_names(tmp_path):
    from offload.__main__ import _qb_prefs

    cfg = make_cfg(tmp_path)
    prefs = _qb_prefs(cfg)
    assert prefs["queueing_enabled"] is False
    assert prefs["max_active_dl"] == prefs["max_active_downloads"] == 2
    assert prefs["dht"] and prefs["pex"] and prefs["lsd"]
    assert prefs["upnp"] is False
    assert "listen_port" not in prefs  # 默认不碰 qB 的端口

    cfg2 = make_cfg(tmp_path, qb_queueing=True, qb_listen_port=51413)
    prefs2 = _qb_prefs(cfg2)
    assert prefs2["queueing_enabled"] is True
    assert prefs2["listen_port"] == 51413


@pytest.mark.parametrize(
    "pol,needle",
    [
        ({"qb_listen_port": 70000}, "qb_listen_port"),
        ({"no_source_timeout_sec": 30}, "no_source_timeout_sec"),
    ],
)
def test_new_policy_validation(tmp_path, pol, needle):
    from offload.config import ConfigError, validate

    cfg = make_cfg(tmp_path)
    c = cfg.__class__(
        telegram=cfg.telegram,
        qbittorrent=cfg.qbittorrent,
        webdav=cfg.webdav,
        policy=PolicyConfig(**pol),
        ui=cfg.ui,
        daemon=cfg.daemon,
    )
    with pytest.raises(ConfigError, match=needle):
        validate(c)


# ---------------------------------------------------------------- diagnose


@pytest.mark.asyncio
async def test_diagnose_reports_firewall_and_seeders(tmp_path, capsys):
    """`diagnose` 要把"端口没放行"放在结论里，并列出每个种子的做种情况。"""
    from offload.__main__ import _diagnose

    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent, num_seeds=0, num_complete=30, availability=0.0)
    fake.transfer = {"connection_status": "firewalled", "dht_nodes": 0}
    fake.preferences = {"queueing_enabled": True, "max_active_downloads": 1, "listen_port": 6881}
    url, handle = await fake.start()
    cfg = make_cfg(tmp_path)
    dl = tmp_path / "downloads"
    dl.mkdir(exist_ok=True)
    cfg = cfg.__class__(
        telegram=cfg.telegram,
        qbittorrent=QBittorrentConfig(url=url, save_path=str(dl)),
        webdav=cfg.webdav,
        policy=cfg.policy,
        ui=cfg.ui,
        daemon=cfg.daemon,
    )
    try:
        rc = await _diagnose(cfg, as_json=False, only="")
        out = capsys.readouterr().out
    finally:
        await handle.stop()
    assert rc == 0, out
    assert "firewalled" in out
    assert "放行" in out
    assert "做种者：报告 30 / 已连 0" in out
    assert "有人做种，但本机一个都连不上" in out
    assert "结论：" in out


@pytest.mark.asyncio
async def test_diagnose_json(tmp_path, capsys):
    import json

    from offload.__main__ import _diagnose

    fake = FakeQB()
    fake.torrents[HASH] = _healthy(QBittorrent)
    fake.torrents[HASH].dlspeed = 200000  # 有速度 → 全局结论才是 ok
    url, handle = await fake.start()
    cfg = make_cfg(tmp_path)
    cfg = cfg.__class__(
        telegram=cfg.telegram,
        qbittorrent=QBittorrentConfig(url=url, save_path=cfg.qbittorrent.save_path),
        webdav=cfg.webdav,
        policy=cfg.policy,
        ui=cfg.ui,
        daemon=cfg.daemon,
    )
    try:
        rc = await _diagnose(cfg, as_json=True, only="")
        out = capsys.readouterr().out
    finally:
        await handle.stop()
    assert rc == 0
    data = json.loads(out)
    assert data["verdict"] == "ok"
    assert data["torrents"][0]["verdict"] == "ok"
    assert data["torrents"][0]["seeds_reported"] == 12
