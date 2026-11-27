"""跨机器租约（两台 VPS 共用一个 bot token 时只允许一台在跑）。

这里覆盖三块：
1. `Lease` / `LocalState` 的解析与持久化（坏内容不能拒绝启动）
2. `acquire` / `watch` 的仲裁语义（最后写入者独占、读失败 fail-open）
3. WebDAV 侧的小文件读写（`put_bytes` / `fetch`）是否能被租约复用
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from offload import lease as L
from offload.webdav import WebDAV
from tests.fake_webdav import FakeWebDAV, start_fake_dav


# ---------------------------------------------------------------- 记录解析


def test_lease_roundtrip():
    lease = L.Lease(instance="abc123", host="vps-a", started_at=1700000000.0)
    parsed = L.Lease.parse(lease.to_text())
    assert parsed == lease


def test_lease_parse_rejects_garbage_without_raising():
    """脏文件（空 / 半个 JSON / 空对象）一律当"没有租约"：不能因为一个坏文件就停服。"""
    for bad in (None, b"", "", "not json", "{", "[]", "{}", '{"host": "x"}'):
        assert L.Lease.parse(bad) is None


def test_lease_parse_accepts_partial_record():
    parsed = L.Lease.parse('{"instance": "abc"}')
    assert parsed is not None and parsed.instance == "abc" and parsed.host == "?"


# ---------------------------------------------------------------- 本机状态


def test_local_state_persists_identity_and_defeated(tmp_path):
    path = tmp_path / "cluster.json"
    state = L.LocalState.load(path)
    assert state.instance and state.token
    state.save(path)

    again = L.LocalState.load(path)
    # 身份要稳定：同一台机器重启后 instance / token 不能变（变了会被当成"另一台机器"）
    assert again.instance == state.instance
    assert again.token == state.token
    assert not again.defeated

    other = L.Lease(instance="zzz", host="vps-b", started_at=1.0)
    again.mark_defeated(other)
    again.save(path)
    third = L.LocalState.load(path)
    assert third.defeated is True and third.defeated_by == "zzz"
    third.clear_defeated()
    assert third.defeated is False


def test_local_state_instance_override_is_used(tmp_path):
    state = L.LocalState.load(tmp_path / "cluster.json", instance_override="explicit-id")
    assert state.instance == "explicit-id"


def test_local_state_survives_corrupt_file(tmp_path):
    p = tmp_path / "cluster.json"
    p.write_text("{ broken", encoding="utf-8")
    state = L.LocalState.load(p)
    assert state.instance  # 退化成随机 token 的前缀，但不会抛


# ---------------------------------------------------------------- 仲裁语义


class FakeLeaseCtl:
    """不碰网络的租约存储；`fail_read` / `fail_write` 用来注入网盘抖动。"""

    def __init__(self, lease: L.Lease | None = None) -> None:
        self.lease = lease
        self.fail_read = False
        self.fail_write = False
        self.writes: list[L.Lease] = []

    async def read(self):
        if self.fail_read:
            raise RuntimeError("网盘 500")
        return self.lease

    async def write(self, lease):
        if self.fail_write:
            raise RuntimeError("网盘 500")
        self.writes.append(lease)
        self.lease = lease


@pytest.mark.asyncio
async def test_acquire_takes_over_previous_machine():
    """新机器启动：写入自己的租约，并报告被顶掉的是谁（旧机器据此退出）。"""
    old = L.Lease(instance="old", host="vps-old", started_at=1.0)
    ctl = FakeLeaseCtl(old)
    new = L.Lease(instance="new", host="vps-new", started_at=2.0)
    previous = await L.acquire(ctl, new, settle_sec=0)
    assert previous == old
    assert ctl.lease == new


@pytest.mark.asyncio
async def test_acquire_conceded_when_other_machine_wrote_after_us():
    """两台同时启动：写入后复查发现已是别人的租约 → 让步（LeaseConceded）。"""
    ctl = FakeLeaseCtl()
    me = L.Lease(instance="mine", host="vps-a", started_at=1.0)
    other = L.Lease(instance="other", host="vps-b", started_at=2.0)

    # 模拟"我写完，对方也写了"：写入时把自己放进去，睡眠后再改成对方
    async def write(lease):
        ctl.lease = lease

    ctl.write = write  # type: ignore[assignment]

    async def fake_sleep(_sec):
        ctl.lease = other

    orig_sleep = L.asyncio.sleep
    L.asyncio.sleep = fake_sleep  # type: ignore[assignment]
    try:
        with pytest.raises(L.LeaseConceded) as info:
            await L.acquire(ctl, me, settle_sec=3.0)
        assert info.value.other == other
    finally:
        L.asyncio.sleep = orig_sleep  # type: ignore[assignment]


@pytest.mark.asyncio
async def test_acquire_fail_open_when_read_fails():
    """读旧租约失败不能拒绝启动：写成功就算持有。"""
    ctl = FakeLeaseCtl()
    ctl.fail_read = True
    me = L.Lease(instance="mine", host="vps-a", started_at=1.0)
    assert await L.acquire(ctl, me, settle_sec=0) is None
    # 写也失败时才会抛
    ctl.fail_write = True
    with pytest.raises(RuntimeError):
        await L.acquire(ctl, me, settle_sec=0)


@pytest.mark.asyncio
async def test_watch_returns_when_another_machine_takes_over(monkeypatch):
    ctl = FakeLeaseCtl(L.Lease(instance="mine", host="vps-a", started_at=1.0))
    me = L.Lease(instance="mine", host="vps-a", started_at=1.0)

    calls = {"n": 0}

    async def fake_sleep(_sec):
        calls["n"] += 1
        if calls["n"] >= 3:
            ctl.lease = L.Lease(instance="other", host="vps-b", started_at=2.0)

    monkeypatch.setattr(L.asyncio, "sleep", fake_sleep)
    other = await L.watch(ctl, me, interval_sec=15)
    assert other.instance == "other"


@pytest.mark.asyncio
async def test_watch_fail_open_keeps_running(monkeypatch):
    """网盘一直读不到：只报警，不能返回（返回就意味着停服）。"""
    ctl = FakeLeaseCtl(L.Lease(instance="mine", host="vps-a", started_at=1.0))
    ctl.fail_read = True
    me = L.Lease(instance="mine", host="vps-a", started_at=1.0)

    calls = {"n": 0}

    async def fake_sleep(_sec):
        calls["n"] += 1
        if calls["n"] >= 5:
            raise asyncio_cancel()

    def asyncio_cancel():
        import asyncio

        return asyncio.CancelledError()

    monkeypatch.setattr(L.asyncio, "sleep", fake_sleep)
    with pytest.raises(BaseException):
        await L.watch(ctl, me, interval_sec=15)
    assert calls["n"] == 5


# ---------------------------------------------------------------- WebDAV 小文件


@pytest.mark.asyncio
async def test_put_bytes_and_fetch_roundtrip():
    """租约文件走完整远端路径（不含 remote_dir），必须能读回自己写的内容。"""
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url, remote_dir="/offload") as dav:
            lease = L.Lease(instance="abc", host="vps-a", started_at=1.0)
            ctl = L.ClusterLease(dav, "offload-cluster/instance.json")
            await ctl.write(lease)
            got = await ctl.read()
            assert got == lease
            # 落在 remote_dir 之外（真实路径以 / 开头）
            assert "/offload-cluster/instance.json" in fake.root
            assert not any(p.startswith("/offload/") for p in fake.root)
            # 目录被建出来了
            assert "/offload-cluster" in fake.dirs
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_fetch_missing_file_returns_none():
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url) as dav:
            assert await dav.fetch("/offload-cluster/instance.json") is None
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_lease_read_after_clear_is_none():
    """`offload lease --clear` 写的是 `{}`：下次启动必须把它当无租约。"""
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url) as dav:
            ctl = L.ClusterLease(dav, "offload-cluster/instance.json")
            await ctl.ensure_dir()
            await dav.put_bytes(ctl.path, b"{}\n", content_type="application/json")
            assert await ctl.read() is None
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_two_machines_last_writer_wins_on_real_webdav():
    """真机场景：旧机器持有租约 → 新机器启动接管 → 旧机器读到别人的租约就该退出。"""
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url) as a, WebDAV(url) as b:
            old = L.Lease(instance="old", host="vps-old", started_at=1.0)
            new = L.Lease(instance="new", host="vps-new", started_at=2.0)
            ctl_a = L.ClusterLease(a, "offload-cluster/instance.json")
            ctl_b = L.ClusterLease(b, "offload-cluster/instance.json")

            await ctl_a.write(old)
            previous = await L.acquire(ctl_b, new, settle_sec=0)
            assert previous == old

            # 旧机器的心跳只读不写：读到 new 就该停止
            assert (await ctl_a.read()) == new
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_watch_on_real_webdav_detects_takeover(monkeypatch):
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url) as a, WebDAV(url) as b:
            me = L.Lease(instance="old", host="vps-old", started_at=1.0)
            ctl_a = L.ClusterLease(a, "offload-cluster/instance.json")
            ctl_b = L.ClusterLease(b, "offload-cluster/instance.json")
            await ctl_a.write(me)

            calls = {"n": 0}

            async def fake_sleep(_sec):
                calls["n"] += 1
                if calls["n"] == 2:
                    await ctl_b.write(
                        L.Lease(instance="new", host="vps-new", started_at=2.0)
                    )

            monkeypatch.setattr(L.asyncio, "sleep", fake_sleep)
            other = await L.watch(ctl_a, me, interval_sec=15)
            assert other.instance == "new" and other.host == "vps-new"
    finally:
        await handle.stop()


def test_cluster_config_defaults_are_valid():
    from offload.config import ClusterConfig

    c = ClusterConfig()
    assert c.enabled is True
    assert c.lease_path and not c.lease_path.startswith("/")
    assert c.check_interval_sec >= 15
    assert c.settle_sec >= 0


# ---------------------------------------------------------------- 接管后停掉本机种子


@pytest.mark.asyncio
async def test_stop_own_torrents_only_touches_our_category():
    """被接管后只停本项目分类的种子：机器上别的种子不能被误伤。"""
    from offload.__main__ import _stop_own_torrents
    from offload.config import Config, QBittorrentConfig
    from offload.qb import TorrentInfo

    class FakeQB:
        def __init__(self) -> None:
            self.stopped: list[str] = []

        async def torrents_info(self):
            return [
                TorrentInfo(hash="a" * 40, name="ours", state="downloading",
                            progress=0.4, size=1, amount_left=1, dlspeed=0,
                            upspeed=0, eta=0, save_path="/x", content_path="/x",
                            category="offload"),
                TorrentInfo(hash="b" * 40, name="theirs", state="downloading",
                            progress=0.4, size=1, amount_left=1, dlspeed=0,
                            upspeed=0, eta=0, save_path="/x", content_path="/x",
                            category="other"),
            ]

        async def stop(self, hashes):
            self.stopped.extend(hashes)

    cfg = Config(qbittorrent=QBittorrentConfig(category="offload"))
    fake = FakeQB()
    assert await _stop_own_torrents(fake, cfg) == 1
    assert fake.stopped == ["a" * 40]


@pytest.mark.asyncio
async def test_stop_own_torrents_tolerates_qb_down():
    from offload.__main__ import _stop_own_torrents
    from offload.config import Config

    class DownQB:
        async def torrents_info(self):
            raise RuntimeError("qB 连不上")

    assert await _stop_own_torrents(DownQB(), Config()) == 0
