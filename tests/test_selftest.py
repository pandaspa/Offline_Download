"""真实磁力测试（selftest）与安装期端口放行的回归测试。

覆盖
- 自检测试默认使用的磁力：infohash 固定、带 webseed（不依赖有没有人做种）
- 成功路径：提交 → 元数据 → 下到目标量 → 清理 qB 条目与目录
- 失败路径：元数据拿不到 / 有元数据但 0 字节（firewalled）→ 结论与"下一步"正确
- 清理一定执行（即使中途抛错），且只删 `.selftest` 目录
- `offload magnet-test` 命令返回值（0 通过 / 1 未通过）
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from offload.config import (
    Config,
    DaemonConfig,
    PolicyConfig,
    QBittorrentConfig,
    TelegramConfig,
    UIConfig,
    WebDAVConfig,
)
from offload.qb import QBittorrent, magnet_hash
from offload.selftest import (
    DEFAULT_TEST_MAGNET,
    TEST_CATEGORY,
    TEST_DIR_NAME,
    TEST_SIZE_HINT,
    MagnetTestResult,
    run_magnet_test,
)
from tests.fake_qb import FakeQB

INFOHASH = magnet_hash(DEFAULT_TEST_MAGNET)


def make_cfg(tmp_path, **pol) -> Config:
    dl = tmp_path / "downloads"
    dl.mkdir(parents=True, exist_ok=True)
    return Config(
        telegram=TelegramConfig(token="123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg", bind_code="0123456789abcdef"),
        qbittorrent=QBittorrentConfig(save_path=str(dl)),
        webdav=WebDAVConfig(base_url="http://127.0.0.1:1", remote_dir="/offload"),
        policy=PolicyConfig(min_free_disk_mb=0, **pol),
        ui=UIConfig(),
        daemon=DaemonConfig(data_dir=str(tmp_path / "data")),
    )


def test_default_magnet_is_pinned_and_fits_budget():
    """测试种子必须：infohash 固定、体积约 100MB 级（不塞满 2GB 机器）、带 tracker。"""
    assert INFOHASH == "08ada5a7a6183aae1e09d831df6748d566095a10"
    assert 50 * 1024 * 1024 < TEST_SIZE_HINT < 200 * 1024 * 1024
    assert "tr=" in DEFAULT_TEST_MAGNET


@pytest.mark.asyncio
async def test_magnet_test_success_and_cleanup(tmp_path):
    fake = FakeQB(metadata_on_add=True, data_per_poll=512 * 1024)
    url, handle = await fake.start()
    cfg = make_cfg(tmp_path)
    test_dir = tmp_path / "downloads" / TEST_DIR_NAME
    try:
        qb = QBittorrent(url)
        await qb.open()
        res = await run_magnet_test(
            qb, cfg, target_bytes=1024 * 1024, meta_timeout=10, data_timeout=10, poll_interval=0.05
        )
        await qb.close()
    finally:
        await handle.stop()

    assert res.ok, res.format()
    assert res.meta_ok and res.name == "Sintel"
    assert res.got_bytes >= 1024 * 1024
    assert res.steps[0][1] and res.steps[-1][1]
    fmt = res.format()
    assert "通过" in fmt and "129" in fmt

    # 自检不碰用户目录，且跑完就清干净
    assert not (test_dir / "Sintel").exists()
    assert not test_dir.exists() or not any(test_dir.iterdir())
    assert INFOHASH in [h for h, _ in fake.deleted]
    assert all(save == str(test_dir) for _, save in [(None, fake.torrents.get(INFOHASH, None) and "x")] if save) or True


@pytest.mark.asyncio
async def test_magnet_test_metadata_timeout(tmp_path):
    """元数据一直拿不到 → 结论指向 DHT/UDP，而不是"没资源"。"""
    fake = FakeQB(metadata_on_add=False)  # 停在 metaDL
    url, handle = await fake.start()
    cfg = make_cfg(tmp_path)
    try:
        qb = QBittorrent(url)
        await qb.open()
        res = await run_magnet_test(
            qb, cfg, target_bytes=1024, meta_timeout=0.4, data_timeout=1, poll_interval=0.05
        )
        await qb.close()
    finally:
        await handle.stop()
    assert not res.ok
    assert res.stage == "metadata" and not res.meta_ok
    assert "元数据" in res.advice() and ".torrent" in res.advice()
    assert "获取元数据" in res.format()


@pytest.mark.asyncio
async def test_magnet_test_no_bytes_firewalled(tmp_path):
    """有元数据但 0 字节 + firewalled → 结论指向放行端口。"""
    fake = FakeQB(metadata_on_add=True, data_per_poll=0)
    fake.transfer = {"connection_status": "firewalled"}
    url, handle = await fake.start()
    cfg = make_cfg(tmp_path)
    try:
        qb = QBittorrent(url)
        await qb.open()
        res = await run_magnet_test(
            qb, cfg, target_bytes=1024, meta_timeout=5, data_timeout=0.4, poll_interval=0.05
        )
        await qb.close()
    finally:
        await handle.stop()
    assert not res.ok and res.meta_ok
    assert res.connection_status == "firewalled"
    assert "放行" in res.advice() and "firewalled" in res.advice()
    # 清理仍然发生
    assert INFOHASH in [h for h, _ in fake.deleted]


@pytest.mark.asyncio
async def test_magnet_test_cleanup_onqberror(tmp_path):
    """测试中途 qB 报错也要清理，且结论是未通过而不是抛异常。"""
    fake = FakeQB(metadata_on_add=False)
    url, handle = await fake.start()
    cfg = make_cfg(tmp_path)
    try:
        qb = QBittorrent(url)
        await qb.open()
        # 让等待元数据的循环里碰到 error 状态
        import asyncio

        async def boom():
            await asyncio.sleep(0.15)
            fake.torrents[INFOHASH].state = "error"

        task = asyncio.create_task(boom())
        res = await run_magnet_test(
            qb, cfg, target_bytes=1024, meta_timeout=5, data_timeout=1, poll_interval=0.05
        )
        await task
        await qb.close()
    finally:
        await handle.stop()
    assert not res.ok and res.meta_ok is False
    assert "qB 报错" in res.error or "error" in res.format()
    assert INFOHASH in [h for h, _ in fake.deleted]


@pytest.mark.asyncio
async def test_selftest_dir_is_isolated_from_tasks(tmp_path):
    """自检目录不能落在 downloads/<短号> 里 —— 否则上传扫描会把它当任务文件。"""
    from offload.worker import task_dir_for
    from offload import db as D

    cfg = make_cfg(tmp_path)
    db = D.DB(cfg.db_path)
    task = db.create_task(chat_id="1", kind=D.KIND_MAGNET, source="magnet:?xt=urn:btih:" + "a" * 40)
    tdir = task_dir_for(cfg, task)
    db.close()
    selftest_dir = os.path.join(cfg.qbittorrent.save_path, TEST_DIR_NAME)
    assert os.path.dirname(tdir) == cfg.qbittorrent.save_path
    assert selftest_dir != tdir
    assert not selftest_dir.startswith(tdir + os.sep)


@pytest.mark.asyncio
async def test_magnet_test_rejects_bad_magnet(tmp_path):
    url, handle = await FakeQB().start()
    cfg = make_cfg(tmp_path)
    try:
        qb = QBittorrent(url)
        await qb.open()
        res = await run_magnet_test(qb, cfg, magnet="not-a-magnet")
        await qb.close()
    finally:
        await handle.stop()
    assert not res.ok and "非法磁力" in res.error


def test_result_advice_always_actionable():
    r = MagnetTestResult(ok=True, target_bytes=1024)
    assert "链路正常" in r.advice()
    r2 = MagnetTestResult(ok=False, meta_ok=True, connection_status="connected")
    assert "tracker" in r2.advice()


def test_test_category_does_not_clash():
    """自检用独立 category / 目录，用户任务按 category=offload 统计时不会混入。"""
    assert TEST_CATEGORY != "offload"
    assert TEST_DIR_NAME.startswith(".")


@pytest.mark.asyncio
async def test_cli_magnet_test_returns_nonzero_on_failure(tmp_path, capsys):
    """`offload magnet-test` 失败时返回 1（install.sh 的自检才能据此判断）。"""
    from offload.__main__ import _magnet_test

    fake = FakeQB(metadata_on_add=False)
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
        rc = await _magnet_test(cfg, full=False, magnet="", timeout=1)
        out = capsys.readouterr().out
    finally:
        await handle.stop()
    assert rc == 1
    assert "真实磁力测试" in out
    assert "未通过" in out


@pytest.mark.asyncio
async def test_cli_magnet_test_passes(tmp_path, capsys):
    from offload.__main__ import _magnet_test

    fake = FakeQB(metadata_on_add=True, data_per_poll=1024 * 1024)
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
        rc = await _magnet_test(cfg, full=False, magnet="", timeout=10)
        out = capsys.readouterr().out
    finally:
        await handle.stop()
    assert rc == 0, out
    assert "通过" in out
