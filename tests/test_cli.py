from __future__ import annotations

import asyncio
import json
import os
import sys
import threading

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from types import SimpleNamespace

from offload.__main__ import (
    _limit_warnings,
    _pick_global_verdict,
    _print_bbr_status,
    _supervise,
    main,
)
from tests.fake_qb import FakeQB
from tests.fake_webdav import FakeWebDAV, start_fake_dav


class ThreadLoop:
    """在后台线程跑一个事件循环，用于在同步测试里驱动 fake 服务器（CLI 会自己 asyncio.run）。"""

    def __init__(self) -> None:
        self.loop = None
        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self._ready.set()
        self.loop.run_forever()

    def start(self) -> "ThreadLoop":
        self._thread.start()
        self._ready.wait()
        return self

    def run(self, coro):
        fut = asyncio.run_coroutine_threadsafe(coro, self.loop)
        return fut.result(timeout=30)

    def stop(self) -> None:
        self.loop.call_soon_threadsafe(self.loop.stop)
        self._thread.join(timeout=10)


CONFIG_TMPL = """
[telegram]
token = "123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg"
bind_code = "0123456789abcdef"

[qbittorrent]
url = "{qb}"
save_path = "{dl}"

[webdav]
base_url = "{dav}"
remote_dir = "/offload"

[policy]
min_free_disk_mb = 0

[daemon]
data_dir = "{data}"
"""


def write_cfg(tmp_path, qb_url, dav_url):
    p = tmp_path / "config.toml"
    dl = tmp_path / "downloads"
    dl.mkdir(exist_ok=True)
    # Windows 路径含反斜杠，直接插进 TOML 会被当成 \UXXXXXXXX 转义而解析失败；
    # as_posix() 后仍是绝对路径（带盘符），Linux 上行为不变。
    p.write_text(
        CONFIG_TMPL.format(
            qb=qb_url, dav=dav_url, dl=dl.as_posix(), data=(tmp_path / "data").as_posix()
        ),
        encoding="utf-8",
    )
    return p


def test_cli_version():
    assert main(["version"]) == 0


def test_cli_probe(tmp_path, capsys):
    fake = FakeQB(version="5.0.3")
    fake.preferences = {"max_active_dl": 2}
    tl = ThreadLoop().start()
    url, handle = tl.run(fake.start())
    cfg = write_cfg(tmp_path, url, "http://127.0.0.1:1")
    try:
        rc = main(["--config", str(cfg), "probe", "--json"])
    finally:
        tl.run(handle.stop())
        tl.stop()
    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert report["webapi_version"]


def test_cli_doctor_all_green(tmp_path, capsys):
    fake_qb = FakeQB(version="5.0.3")
    fake_dav = FakeWebDAV()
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
    assert rc == 0, capsys.readouterr().out
    out = capsys.readouterr().out
    assert "全部通过" in out
    assert "propfind" in out
    # 慢速最容易被误判成"网盘慢"，doctor 必须把拥塞控制摆出来
    assert "拥塞控制（BBR）" in out


def test_cli_bad_config(tmp_path, capsys):
    p = tmp_path / "config.toml"
    p.write_text("[telegram]\ntoken = \"\"\n", encoding="utf-8")
    rc = main(["--config", str(p), "doctor"])
    assert rc == 2
    assert "配置错误" in capsys.readouterr().err


def test_bbr_status_reports_enabled(tmp_path, capsys):
    """BBR 开着时只打一行 ✓，不刷建议。"""
    cc = tmp_path / "cc"
    qd = tmp_path / "qd"
    cc.write_text("bbr\n", encoding="utf-8")
    qd.write_text("fq\n", encoding="utf-8")
    _print_bbr_status(str(cc), str(qd))
    out = capsys.readouterr().out
    assert "tcp_congestion_control=bbr" in out
    assert "default_qdisc=fq" in out
    assert "⚠" not in out


def test_bbr_status_warns_and_says_how_to_fix(tmp_path, capsys):
    """掉回 cubic（重启后 sysctl.d 丢了）时必须点明怎么配，否则慢速会被当成网盘问题。"""
    cc = tmp_path / "cc"
    qd = tmp_path / "qd"
    cc.write_text("cubic\n", encoding="utf-8")
    qd.write_text("fq_codel\n", encoding="utf-8")
    _print_bbr_status(str(cc), str(qd))
    out = capsys.readouterr().out
    assert "tcp_congestion_control=cubic" in out
    assert "⚠" in out
    assert "modules-load.d" in out and "tc qdisc replace" in out
    # 对端盒子的内核版本不是部署方的行动项，必须写清楚"不需要"
    assert "不需要" in out


def test_bbr_status_skips_without_proc(tmp_path, capsys):
    """非 Linux（或 /proc 不存在）不该报错，只跳过。"""
    _print_bbr_status(str(tmp_path / "nope"), str(tmp_path / "nope2"))
    assert "跳过" in capsys.readouterr().out


class _SuperviseWorker:
    def __init__(self) -> None:
        self.stopped = False

    async def shutdown(self) -> None:
        self.stopped = True


class _SuperviseDB:
    def __init__(self) -> None:
        self.pruned = None

    def prune_terminal(self, keep: int) -> None:
        self.pruned = keep


@pytest.mark.asyncio
async def test_supervise_cancels_peer_and_cleans_up():
    """一个协程异常退出：另一个要被取消，worker 要收尾，退出码为 1。"""

    async def boom():
        raise RuntimeError("worker crashed")

    async def forever():
        await asyncio.Event().wait()

    crashed = asyncio.create_task(boom())
    peer = asyncio.create_task(forever())
    worker, db = _SuperviseWorker(), _SuperviseDB()
    rc = await _supervise(
        crashed, peer, asyncio.Event(), worker=worker, db=db, keep_terminal=5
    )
    assert rc == 1
    assert peer.cancelled()
    assert worker.stopped is True
    assert db.pruned == 5


@pytest.mark.asyncio
async def test_supervise_graceful_stop_returns_zero():
    async def forever():
        await asyncio.Event().wait()

    a = asyncio.create_task(forever())
    b = asyncio.create_task(forever())
    stop = asyncio.Event()
    stop.set()
    worker, db = _SuperviseWorker(), _SuperviseDB()
    rc = await _supervise(a, b, stop, worker=worker, db=db, keep_terminal=0)
    assert rc == 0
    assert a.cancelled() and b.cancelled()
    assert worker.stopped is True


def _rep(verdict: str, dlspeed: int = 0):
    return SimpleNamespace(verdict=verdict, dlspeed=dlspeed)


def test_pick_global_verdict_partial_when_downloading():
    """有种子在动 + 另一个连不上 → partial，而不是自相矛盾的 ok。"""
    reps = [_rep("ok", 1000), _rep("unreachable", 0)]
    assert _pick_global_verdict([], reps) == "partial"
    assert _pick_global_verdict([], [_rep("ok", 1000)]) == "ok"


def test_pick_global_verdict_without_speed():
    assert _pick_global_verdict([], [_rep("unreachable", 0)]) == "unreachable"
    assert _pick_global_verdict([], [_rep("no_source", 0)]) == "dead"
    assert _pick_global_verdict([], [_rep("ok", 0)]) == "no_speed_but_ok"
    # 全局问题优先
    assert _pick_global_verdict(["firewalled"], [_rep("ok", 1000)]) == "firewalled"


def test_cli_lease_shows_holder_and_clears(tmp_path, capsys):
    """`offload lease`：先看持有者，`--clear` 后本机不再是"已被接管"。"""
    from offload import lease as L

    fake_dav = FakeWebDAV()
    tl = ThreadLoop().start()
    url, handle = tl.run(start_fake_dav(fake_dav))
    cfg = write_cfg(tmp_path, "http://127.0.0.1:1", url)
    data_dir = tmp_path / "data"
    try:
        # 先让另一台机器写上租约
        other = L.Lease(instance="other-machine", host="vps-b", started_at=1700000000.0)
        state_path = data_dir / "cluster.json"
        from offload.config import load_config
        from offload.webdav import WebDAV

        loaded = load_config(str(cfg))
        tl.run(_write_lease(url, L.ClusterLease(WebDAV(url), loaded.cluster.lease_path), other))
        # 本机标记为"已被接管"
        state = L.LocalState.load(state_path)
        state.mark_defeated(other)
        state.save(state_path)

        rc = main(["--config", str(cfg), "lease"])
        out = capsys.readouterr().out
        assert rc == 0
        assert "另一台机器" in out and "vps-b" in out
        assert "已被接管：是" in out

        rc = main(["--config", str(cfg), "lease", "--clear"])
        out = capsys.readouterr().out
        assert rc == 0 and "已解除" in out
        again = L.LocalState.load(state_path)
        assert again.defeated is False
        # 网盘租约被写成 {} → 下次启动当无租约
        stored = fake_dav.contents.get("/" + loaded.cluster.lease_path, b"")
        assert L.Lease.parse(stored) is None
    finally:
        tl.run(handle.stop())
        tl.stop()


async def _write_lease(url_, ctl, lease):
    from offload.webdav import WebDAV

    async with WebDAV(url_) as dav:
        ctl.dav = dav
        await ctl.write(lease)


def test_limit_warnings_alt_limit_needs_enable():
    """qB 默认会带 alt_dl_limit 的数值但没启用，不能报“存在全局限速”。"""
    only_info = _limit_warnings(
        {"alt_dl_limit": 10240, "use_alt_speed_limits": False, "dl_limit": 0}
    )
    assert len(only_info) == 1 and only_info[0][0] is False

    active = _limit_warnings({"alt_dl_limit": 10240, "use_alt_speed_limits": True})
    assert active[0][0] is True and "备用" in active[0][1]

    main_limit = _limit_warnings({"dl_limit": 1024})
    assert main_limit[0][0] is True and "全局" in main_limit[0][1]
