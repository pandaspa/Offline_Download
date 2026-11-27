"""交互式面板 + "停在当前进度上传"（2026-11-12）。

现场背景：磁力下到 99.3% 后最后几个分片全网没人做种，qB 永远到不了 100%，
任务也就永远进不了上传。这里验证两条出路：

1. 取消时"保存已下载内容" → 只上传 qB 里 **progress≈1** 的文件（跳过未完成的）
2. 面板里的取消/暂停/继续是真的会改状态（qB stop/start、后台上传取消）

以及 ui 层的文案/按钮/回调协议。
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from offload import db as D
from offload import ui
from offload.bot import BotApp, Reply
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
from offload.worker import Worker
from tests.fake_qb import FakeQB
from tests.fake_webdav import FakeWebDAV, start_fake_dav

MAG = "magnet:?xt=urn:btih:ABCDEF0123456789ABCDEF0123456789ABCDEF01&dn=Show"
BIND = "0123456789abcdef"


class Collect:
    def __init__(self) -> None:
        self.lines: list[str] = []

    async def send(self, chat_id, text):
        self.lines.append(text)
        return {"message_id": len(self.lines)}

    async def edit(self, chat_id, msg_id, text):
        self.lines.append("EDIT " + text)


def make_cfg(tmp_path, **pol) -> Config:
    return Config(
        telegram=TelegramConfig(
            token="123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", bind_code=BIND
        ),
        qbittorrent=QBittorrentConfig(save_path=str(tmp_path / "downloads")),
        webdav=WebDAVConfig(base_url="http://127.0.0.1:1", remote_dir="/offload"),
        policy=PolicyConfig(min_free_disk_mb=0, magnet_timeout_sec=60, **pol),
        ui=UIConfig(),
        daemon=DaemonConfig(data_dir=str(tmp_path / "data")),
    )


# ---------------------------------------------------------------- ui 纯逻辑


def test_main_menu_has_four_sections():
    screen = ui.main_menu()
    data = [d for row in screen.keyboard for _t, d in row]
    assert data == ["st", "dl", "up", "th"]


def test_torrents_screen_shows_seeds_and_verdict():
    rows = [
        ui.TorrentRow(
            1, "ABC123", "剧名", qb_state="stalledDL", done_bytes=1100, total_bytes=1108,
            seeds_reported=12, seeds_connected=0, leechers=3, availability=0.99,
            verdict_title="有人做种，但本机一个都连不上",
            trackers_ok=1, trackers_total=2, advice="过几分钟再看，或换个来源。",
        )
    ]
    text = ui.torrents_screen(rows).text
    assert "种子状态" in text
    assert "1. 剧名（#ABC123）" in text
    assert "已停滞" in text          # qB 状态翻了中文
    assert "报告 12" in text and "已连 0" in text
    assert "Tracker：可用 1/2" in text
    assert "结论：" in text and "建议：" in text


def test_torrents_screen_degrades_with_note():
    text = ui.torrents_screen([ui.TorrentRow(1, "ABC123", "剧名", note="读取 qB 失败")]).text
    assert "读取 qB 失败" in text
    assert "建议：" not in text


def test_qb_state_label_covers_common_states():
    assert ui.qb_state_label("metaDL") == "获取元数据中"
    assert ui.qb_state_label("queuedDL") == "qB 队列中排队"
    assert ui.qb_state_label("") == "—"
    assert ui.qb_state_label("weirdState") == "weirdState"


def test_parse_callback():
    assert ui.parse_callback("") == ("menu", [])
    assert ui.parse_callback("dl") == ("dl", [])
    assert ui.parse_callback("dl:ask:c") == ("dl.ask", ["c"])
    assert ui.parse_callback("dl:c2:ABC123:keep") == ("dl.c2", ["ABC123", "keep"])
    assert ui.parse_callback("garbage") == ("menu", [])


def test_download_row_shows_elapsed_and_eta():
    rows = [
        ui.DownloadRow(
            1, "ABC123", "剧名", done_bytes=1100, total_bytes=1108, speed=70,
            eta=86400, elapsed=3600,
        )
    ]
    text = ui.downloads_screen(rows).text
    assert "1. ⬇️ 剧名（#ABC123）" in text
    assert "99.3%" in text
    assert "已下 1h00m" in text
    assert "剩余 1d" in text


def test_paused_and_pending_rows_are_distinguishable():
    rows = [
        ui.DownloadRow(1, "AAA111", "甲", paused=True, done_bytes=10, total_bytes=20),
        ui.DownloadRow(2, "BBB222", "乙", pending=True),
    ]
    text = ui.downloads_screen(rows).text
    assert "已暂停" in text and "排队中" in text


def test_cancel_download_confirm_offers_keep_only_with_complete_files():
    row = ui.DownloadRow(1, "ABC123", "剧名", done_bytes=100, total_bytes=200, elapsed=60)
    with_files = ui.cancel_download_confirm(row, has_files=True, upload_enabled=True).keyboard
    data = [d for r in with_files for _t, d in r]
    assert "dl:c2:ABC123:keep" in data
    assert "dl:d2:ABC123" in data  # 删除要再点一次确认

    # 没有任何完整文件时不能提供"保存"（否则用户以为保存了，云盘上什么都没有）
    without = ui.cancel_download_confirm(row, has_files=False, upload_enabled=True)
    data2 = [d for r in without.keyboard for _t, d in r]
    assert "dl:c2:ABC123:keep" not in data2
    assert "没有任何完整的文件" in without.text


def test_delete_confirm_is_explicit():
    row = ui.DownloadRow(1, "ABC123", "剧名", failed=True)
    screen = ui.delete_confirm(row, local_bytes=1024, has_qb=True)
    assert "确认删除" in screen.text
    assert "无法恢复" in screen.text
    assert "1.0KB" in screen.text
    data = [d for r in screen.keyboard for _t, d in r]
    assert "dl:c3:ABC123" in data


def test_upload_screen_shows_progress_and_queued():
    rows = [
        ui.UploadRow(1, "UP0001", "甲", done_bytes=1000, total_bytes=2000, speed=100, elapsed=10),
        ui.UploadRow(2, "UP0002", "乙", queued=True),
    ]
    text = ui.uploads_screen(rows).text
    assert "50.0%" in text and "↑100B/s" in text
    assert "排队中" in text


def test_ask_number_without_tasks_does_not_prompt():
    empty = ui.ask_number("dl", "取消", 0)
    assert "没有可取消的任务" in empty.text


# ---------------------------------------------------------------- worker 动作


@pytest.fixture()
async def env(tmp_path):
    cfg = make_cfg(tmp_path)
    os.makedirs(cfg.qbittorrent.save_path, exist_ok=True)
    db = D.DB(cfg.db_path)
    fake = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake.start()
    dav = FakeWebDAV()
    dav_url, dav_h = await start_fake_dav(dav)
    qb = QBittorrent(qb_url)
    await qb.open()
    out = Collect()
    notifier = Notifier(db, out.send, out.edit, interval_sec=10)
    worker = Worker(
        cfg, db, qb, None, notifier  # 下载侧动作不需要 WebDAV
    )
    yield cfg, db, fake, worker, qb, out
    await qb.close()
    await qb_h.stop()
    await dav_h.stop()
    db.close()


@pytest.mark.asyncio
async def test_pause_and_resume_download_stops_qb(env):
    cfg, db, fake, worker, qb, _out = env
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="剧名")
    await worker.submit(task)
    await worker.tick()  # hash 在首次轮询里绑定
    task = db.get_task(task.id)
    assert task.status == D.DOWNLOADING and task.qb_hash
    h = task.qb_hash

    ok, msg = await worker.pause_task(task)
    assert ok and "已暂停" in msg
    assert db.get_task(task.id).paused == 1
    assert h in fake.stopped

    # 暂停期间 tick 不能把它判死/推进（哪怕进度早就不动了）
    fake.torrents[h].state = "stalledDL"
    fake.torrents[h].progress = 0.993
    fake.torrents[h].size = 1100
    fake.torrents[h].amount_left = 8
    await worker.tick()
    assert db.get_task(task.id).status == D.DOWNLOADING
    assert db.get_task(task.id).paused == 1

    ok, msg = await worker.resume_task(db.get_task(task.id))
    assert ok and "已继续" in msg
    assert db.get_task(task.id).paused == 0
    assert h in fake.started


@pytest.mark.asyncio
async def test_keep_files_cancel_uploads_only_complete_files(env, tmp_path):
    """99% 卡死：保存 → 只上传 progress≈1 的那个文件，未完成的跳过。"""
    cfg, db, fake, worker, qb, out = env
    cfg = cfg.__class__(
        telegram=cfg.telegram,
        qbittorrent=QBQ(cfg),
        webdav=WebDAVConfig(base_url="http://127.0.0.1:1"),
        policy=PolicyConfig(min_free_disk_mb=0, magnet_timeout_sec=60),
        ui=cfg.ui,
        daemon=cfg.daemon,
    )
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="剧名")
    await worker.submit(task)
    await worker.tick()
    task = db.get_task(task.id)
    h = task.qb_hash
    fake.torrents[h].state = "stalledDL"
    fake.torrents[h].progress = 0.993
    fake.torrents[h].size = 1100
    fake.torrents[h].amount_left = 8
    fake.files[h] = [
        {"name": "剧名/e01.mkv", "size": 1000, "progress": 1.0, "priority": 1},
        {"name": "剧名/e02.mkv", "size": 100, "progress": 0.92, "priority": 1},
    ]
    # 本地：完整的那个 + 未完成的半截文件
    task_dir = tmp_path / "downloads" / task.code / "剧名"
    task_dir.mkdir(parents=True, exist_ok=True)
    (task_dir / "e01.mkv").write_bytes(b"x" * 1000)
    (task_dir / "e02.mkv.!qB").write_bytes(b"y" * 50)

    ok, msg = await worker.cancel_task(db.get_task(task.id), keep_files=True)
    assert ok, msg
    final = db.get_task(task.id)
    assert final.status == D.UPLOADING
    assert h in fake.stopped
    assert any("✂️" in line for line in out.lines), out.lines

    # 上传只看"完整的那个"：用 fake WebDAV 真跑一遍，确认只 PUT 了 e01
    from offload.uploader import Uploader

    dav = FakeWebDAV()
    url, handle = await start_fake_dav(dav)
    from offload.webdav import WebDAV

    webdav = WebDAV(url, remote_dir="/offload")
    await webdav.open()
    try:
        up = Uploader(cfg, db, webdav)
        res = await up.run(db.get_task(task.id))
    finally:
        await webdav.close()
        await handle.stop()
    assert res.status == D.DONE, res.error
    puts = dav.puts
    assert any("e01.mkv" in p for p in puts), puts
    assert not any("e02" in p for p in puts), puts


@pytest.mark.asyncio
async def test_keep_files_cancel_without_complete_file_is_refused(env):
    """单文件种子只差最后几个分片：如实告诉用户"保存也传不上去"。"""
    _cfg, db, fake, worker, _qb, _out = env
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="单文件")
    await worker.submit(task)
    await worker.tick()
    task = db.get_task(task.id)
    h = task.qb_hash
    fake.torrents[h].state = "stalledDL"
    fake.torrents[h].progress = 0.993
    fake.torrents[h].size = 1000
    fake.torrents[h].amount_left = 7
    fake.files[h] = [{"name": "movie.mkv", "size": 1000, "progress": 0.993, "priority": 1}]
    ok, msg = await worker.cancel_task(db.get_task(task.id), keep_files=True)
    assert not ok and "没有任何完整文件" in msg
    # 状态没被改动：用户还能继续等源，或再点删除
    assert db.get_task(task.id).status == D.DOWNLOADING


@pytest.mark.asyncio
async def test_destructive_cancel_deletes_files(env, tmp_path):
    _cfg, db, fake, worker, _qb, _out = env
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="剧名")
    await worker.submit(task)
    await worker.tick()
    task = db.get_task(task.id)
    tdir = tmp_path / "downloads" / task.code
    (tdir / "part.bin").write_bytes(b"z")
    ok, _msg = await worker.cancel_task(db.get_task(task.id), keep_files=False)
    assert ok
    assert db.get_task(task.id).status == D.CANCELED
    assert (task.qb_hash, True) in fake.deleted
    assert not tdir.exists()


@pytest.mark.asyncio
async def test_upload_stats_reports_speed(env):
    _cfg, db, fake, worker, _qb, _out = env
    t = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG)
    db.set_status(t.id, D.UPLOADING)
    worker.uploader.progress[t.id] = (0, 1000)
    worker.upload_stats()  # 建基线
    worker.uploader.progress[t.id] = (500, 1000)
    stats = worker.upload_stats()
    assert stats[t.id][0] == 500 and stats[t.id][1] == 1000
    assert stats[t.id][2] >= 0


# ---------------------------------------------------------------- bot 面板


@pytest.fixture()
async def botenv(tmp_path):
    cfg = make_cfg(tmp_path)
    os.makedirs(cfg.qbittorrent.save_path, exist_ok=True)
    db = D.DB(cfg.db_path)
    fake = FakeQB(version="5.0.3")
    qb_url, qb_h = await fake.start()
    outs = Collect()
    notifier = Notifier(db, outs.send, outs.edit, interval_sec=10)
    qb = QBittorrent(qb_url)
    await qb.open()
    worker = Worker(cfg, db, qb, None, notifier)
    app = BotApp(
        cfg, db, qb, notifier,
        progress_getter=lambda: dict(worker.uploader.progress),
        actions=worker,
    )
    await app.dispatch(1, f"/bind {BIND}")
    yield cfg, db, fake, worker, qb, app, outs
    await qb.close()
    await qb_h.stop()
    db.close()


@pytest.mark.asyncio
async def test_menu_and_status(botenv):
    _cfg, db, _fake, _worker, _qb, app, _out = botenv
    reply = await app.dispatch(1, "/menu")
    assert isinstance(reply, Reply) and reply.keyboard
    status = await app.callback(1, "st")
    assert "VPS 状态" in status and "磁盘" in status
    assert any(d == "menu" for row in status.keyboard for _t, d in row)


@pytest.mark.asyncio
async def test_download_panel_numbers_tasks_and_cancel_flow(botenv):
    _cfg, db, fake, worker, _qb, app, _out = botenv
    t1 = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="甲")
    t2 = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG + "&2", name="乙")
    await worker.submit(t1)
    await worker.submit(t2)
    await worker.tick()  # 绑定 hash
    fake.torrents[magnet_hash(MAG)].progress = 0.993
    fake.torrents[magnet_hash(MAG)].size = 1000
    fake.torrents[magnet_hash(MAG)].amount_left = 7

    panel = await app.callback(1, "dl")
    assert "1. ⬇️ 甲" in panel and "2. ⬇️ 乙" in panel
    assert any(d == "dl:ask:c" for row in panel.keyboard for _t, d in row)

    # 点"取消某个任务" → 提示输入序号
    ask = await app.callback(1, "dl:ask:c")
    assert "请输入要取消的任务序号" in ask

    # 用户回一个序号 → 变成"保存 / 删除"确认页
    choose = await app.dispatch(1, "1")
    assert "保存" in choose and "删除" in choose
    assert any("dl:" in d for row in choose.keyboard for _t, d in row)

    # "删除"按钮 → 二次确认 → 才真正执行（不可恢复的东西不要一次点击就删掉）
    code1 = db.get_task(t1.id).code
    confirm = await app.callback(1, f"dl:d2:{code1}")
    assert "确认删除" in confirm
    assert db.get_task(t1.id).status == D.DOWNLOADING  # 还没删

    result = await app.callback(1, f"dl:c3:{code1}")
    assert "已取消" in result or "已删除" in result
    assert db.get_task(t1.id).status == D.CANCELED
    # 结果页刷新成"只剩乙"
    assert "乙" in result and "甲" not in result


@pytest.mark.asyncio
async def test_legacy_c2_del_goes_through_confirm(botenv):
    """旧消息残留的 dl:c2:<code>:del 不再直接删盘，必须走 d2/c3 二次确认。"""
    _cfg, db, fake, worker, _qb, app, _out = botenv
    t = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="旧按钮")
    await worker.submit(t)
    await worker.tick()
    code = db.get_task(t.id).code
    # 老版本按钮直接发 del：现在应给确认页，而不是把任务删掉
    reply = await app.callback(1, f"dl:c2:{code}:del")
    assert "确认删除" in reply
    assert db.get_task(t.id).status == D.DOWNLOADING
    done = await app.callback(1, f"dl:c3:{code}")
    assert db.get_task(t.id).status == D.CANCELED
    assert "已取消" in done or "已删除" in done


@pytest.mark.asyncio
async def test_pause_button_pauses_and_list_shows_it(botenv):
    _cfg, db, fake, worker, _qb, app, _out = botenv
    t = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="甲")
    await worker.submit(t)
    await worker.tick()
    code = db.get_task(t.id).code
    res = await app.callback(1, f"dl:p:{code}")
    assert "已暂停" in res
    assert "已暂停" in res  # 结果页里也标着
    assert db.get_task(t.id).paused == 1
    again = await app.callback(1, f"dl:r:{code}")
    assert "已继续" in again
    assert db.get_task(t.id).paused == 0


@pytest.mark.asyncio
async def test_upload_panel_lists_and_cancels(botenv, tmp_path):
    _cfg, db, _fake, worker, _qb, app, _out = botenv
    t = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="甲")
    db.update_task(t.id, dir=str(tmp_path / "downloads" / t.code))
    db.set_status(t.id, D.UPLOADING)
    db.replace_files(t.id, [("a.mkv", 100)])
    panel = await app.callback(1, "up")
    assert "1. " in panel and "甲" in panel
    # 没有在跑的上传 → 标"排队中"；这正是不该让用户以为正在传的语义
    assert "排队中" in panel
    ask = await app.callback(1, "up:ask:c")
    assert "请输入要取消的任务序号" in ask
    confirm = await app.dispatch(1, "1")
    assert "的上传？" in confirm
    out2 = await app.callback(1, f"up:c2:{t.code}:keep")
    assert db.get_task(t.id).status == D.FAILED
    assert "上传" in out2


@pytest.mark.asyncio
async def test_upload_pause_resume(botenv, tmp_path):
    _cfg, db, _fake, worker, _qb, app, _out = botenv
    t = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="甲")
    db.update_task(t.id, dir=str(tmp_path / "downloads" / t.code))
    db.set_status(t.id, D.UPLOADING)
    res = await app.callback(1, f"up:p:{t.code}")
    assert db.get_task(t.id).paused == 1
    assert "已暂停" in res
    res = await app.callback(1, f"up:r:{t.code}")
    assert db.get_task(t.id).paused == 0
    assert "已继续" in res


@pytest.mark.asyncio
async def test_choice_times_out_and_commands_still_work(botenv):
    _cfg, db, _fake, _worker, _qb, app, _out = botenv
    await app.callback(1, "dl:ask:p")
    # 等待序号时发命令 → 放弃输入，按正常命令处理（不能把 /menu 当序号）
    reply = await app.dispatch(1, "/menu")
    assert "控制台" in reply


@pytest.mark.asyncio
async def test_unknown_command_hints_at_menu(botenv):
    _cfg, _db, _fake, _worker, _qb, app, _out = botenv
    reply = await app.dispatch(1, "/nope")
    assert "/menu" in reply


def QBQ(cfg: Config) -> QBittorrentConfig:
    """复用 cfg 里的 qB 设置（测试里只是把 cfg 换成带 WebDAV 的副本）。"""
    return cfg.qbittorrent


# ---------------------------------------------------- 2026-11-12 晚：审查修复回归


class _FakeQuery:
    """只带 callback_chat_id 需要的字段，模拟 aiogram CallbackQuery。"""

    def __init__(self, chat_id=None, user_id=None):
        self.data = "menu"
        self.message = None
        self.from_user = None
        if chat_id is not None:
            self.message = type("M", (), {"chat": type("C", (), {"id": chat_id})()})()
        if user_id is not None:
            self.from_user = type("U", (), {"id": user_id})()


def test_callback_chat_id_prefers_message_chat():
    from offload.bot import callback_chat_id

    # 群聊：按钮按"消息所在会话"鉴权（与文本命令口径一致），不看点按钮的人
    assert callback_chat_id(_FakeQuery(chat_id=200, user_id=999)) == 200
    # inline 模式拿不到 message：退回 from_user
    assert callback_chat_id(_FakeQuery(user_id=999)) == 999
    assert callback_chat_id(_FakeQuery()) == 0


@pytest.mark.asyncio
async def test_choice_timeout_still_passes_commands_through(botenv):
    """序号会话过期后，/menu / 磁力不能被"操作已超时"吞掉。"""
    _cfg, db, _fake, worker, _qb, app, _out = botenv
    t = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="剧名")
    await worker.submit(t)
    await worker.tick()
    await app.callback(1, "dl:ask:p")
    pending = app._choice["1"]
    app._choice["1"] = (pending[0], pending[1], 0.0, pending[3])  # deadline 设到过去
    reply = await app.dispatch(1, "/menu")
    assert "控制台" in reply
    assert "1" not in app._choice
    # 普通文本才回超时提示
    await app.callback(1, "dl:ask:p")
    pending = app._choice["1"]
    app._choice["1"] = (pending[0], pending[1], 0.0, pending[3])
    reply2 = await app.dispatch(1, "随便打的字")
    assert "超时" in reply2


@pytest.mark.asyncio
async def test_bare_c2_callback_defaults_to_keep_files(botenv, tmp_path):
    """裸 dl:c2:<code> / 未知尾参必须按"保留文件"处理，不能默认删盘。"""
    _cfg, db, _fake, worker, _qb, app, _out = botenv
    t = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="剧名")
    await worker.submit(t)
    await worker.tick()
    code = db.get_task(t.id).code
    tdir = os.path.join(_cfg.qbittorrent.save_path, code)
    os.makedirs(tdir, exist_ok=True)
    with open(os.path.join(tdir, "a.bin"), "wb") as f:
        f.write(b"x" * 10)
    db.set_status(t.id, D.UPLOADING, expect=(D.DOWNLOADING,))

    reply = await app.callback(1, f"dl:c2:{code}")  # 无尾参（畸形回调）
    final = db.get_task(t.id)
    assert final.status == D.FAILED  # 取消上传 = failed（可重试），不是删盘
    assert os.path.isdir(tdir) and os.path.isfile(os.path.join(tdir, "a.bin"))
    assert "保留" in reply
    # 未知尾参同样按保留处理
    t2id = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG + "&2", name="剧名2").id
    db.set_status(t2id, D.UPLOADING)
    code2 = db.get_task(t2id).code
    await app.callback(1, f"dl:c2:{code2}:xyz")
    assert db.get_task(t2id).status == D.FAILED


@pytest.mark.asyncio
async def test_canceled_with_files_visible_and_cleanable(botenv, tmp_path):
    """"取消但保留文件"后的任务不能从面板消失；终态确认页只给删除不给保存。"""
    _cfg, db, _fake, worker, _qb, app, _out = botenv
    t = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="剧名")
    await worker.submit(t)
    await worker.tick()
    code = db.get_task(t.id).code
    tdir = os.path.join(_cfg.qbittorrent.save_path, code)
    os.makedirs(tdir, exist_ok=True)
    with open(os.path.join(tdir, "a.bin"), "wb") as f:
        f.write(b"x" * 10)
    db.set_status(t.id, D.CANCELED)

    panel = await app.callback(1, "dl")
    assert code in panel and "🚫" in panel and "已取消" in panel
    # 终态任务的"取消"入口变成清理页：只有删除，没有💾保存（点了也会被拒）
    confirm = await app.callback(1, f"dl:c:{code}")
    assert "清理" in confirm and "删除" in confirm and "保存" not in confirm
    # failed 任务同理
    db.set_status(t.id, D.FAILED, error="上传失败")
    confirm2 = await app.callback(1, f"dl:c:{code}")
    assert "保存" not in confirm2 and "删除" in confirm2
    # 删除链路走得通：d2 → c3 → 目录没了 → 列表也不再显示
    await app.callback(1, f"dl:d2:{code}")
    await app.callback(1, f"dl:c3:{code}")
    assert not os.path.isdir(tdir)
    panel2 = await app.callback(1, "dl")
    assert code not in panel2


@pytest.mark.asyncio
async def test_upload_only_list_survives_failed_upload(env):
    """部分保存上传失败后清单必须保留：否则重试全量扫描会把半截文件传上云。"""
    _cfg, db, _fake, worker, _qb, _out = env
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="剧名")
    db.set_status(task.id, D.UPLOADING)
    db.set_runtime(f"upload_only:{task.id}", '["剧名/e01.mkv"]')

    class _StubUploader:
        def __init__(self, status: str) -> None:
            self._status = status

        async def run(self, t, resume=False):
            db.set_status(t.id, self._status, error="网络炸了" if self._status == D.FAILED else "")
            return db.get_task(t.id)

    key = f"upload_only:{task.id}"
    worker.uploader = _StubUploader(D.FAILED)
    await worker._upload_one(db.get_task(task.id), resume=False)
    assert db.get_runtime(key) == '["剧名/e01.mkv"]'

    worker.uploader = _StubUploader(D.DONE)
    await worker._upload_one(db.get_task(task.id), resume=False)
    assert db.get_runtime(key) is None


@pytest.mark.asyncio
async def test_pause_stop_failure_is_retried_by_keep_paused(env):
    """暂停时 qB stop 失败要撤掉标记，让 _keep_paused 下一轮补停（不能永不重试）。"""
    _cfg, db, fake, worker, qb, _out = env
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="剧名")
    await worker.submit(task)
    await worker.tick()
    task = db.get_task(task.id)
    h = task.qb_hash

    real_stop = qb.stop
    calls: list = []

    async def flaky_stop(hashes):
        calls.append(list(hashes))
        if len(calls) == 1:
            raise RuntimeError("qB 暂时炸了")
        return await real_stop(hashes)

    qb.stop = flaky_stop
    try:
        ok, msg = await worker.pause_task(task)
        assert ok and "补停" in msg
        assert task.id not in worker._paused_synced  # 失败必须撤标记
        await worker.tick()  # 轮询补停：_keep_paused 重试 stop
        assert len(calls) == 2
        assert h in fake.stopped
        assert task.id in worker._paused_synced
    finally:
        qb.stop = real_stop


@pytest.mark.asyncio
async def test_redownload_clears_stale_upload_only_list(env):
    """重下必须作废旧的部分上传清单：否则重下完成后上传被旧清单限制。"""
    _cfg, db, _fake, worker, _qb, _out = env
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="剧名")
    await worker.submit(task)
    await worker.tick()
    db.set_runtime(f"upload_only:{task.id}", '["旧/文件.mkv"]')
    await worker._redownload(db.get_task(task.id), reason="测试重下")
    assert db.get_runtime(f"upload_only:{task.id}") is None
    assert db.get_task(task.id).status == D.PENDING


@pytest.mark.asyncio
async def test_terminal_event_queued_when_first_send_hits_429(tmp_path):
    """静默期刚结束、首发就撞 429：终态通知不能直接丢，要进暂存等补发。"""
    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    sent: list[str] = []

    class RateLimited(Exception):
        retry_after = 30

    state = {"fail": True}

    async def send(chat_id, text):
        if state["fail"]:
            raise RateLimited("Too Many Requests")
        sent.append(text)
        return {"message_id": 1}

    async def edit(chat_id, msg_id, text):
        sent.append("EDIT " + text)

    notifier = Notifier(db, send, edit, interval_sec=10)
    task = db.create_task(chat_id=1, kind=D.KIND_MAGNET, source=MAG, name="剧名")
    cur = db.set_status(task.id, D.FAILED, error="上传失败")
    await notifier.event("failed", cur)
    assert notifier._muted()
    assert notifier._pending, "首发撞 429 的终态通知要进暂存"
    # 解除静默后补发
    state["fail"] = False
    notifier._mute_until = 0.0
    await notifier.send_text(1, "触发补发")
    assert any("剧名" in t for t in sent)
    db.close()
