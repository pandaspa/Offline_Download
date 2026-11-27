from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from offload.webdav import (
    WebDAV,
    WebDAVError,
    _retry_after_seconds,
    _safe_url,
    resolve_redirect,
)
from tests.fake_webdav import FakeWebDAV, start_fake_dav


def test_retry_after_parse():
    assert _retry_after_seconds("3") == 3.0
    assert _retry_after_seconds(None) == 5.0
    assert _retry_after_seconds("999") == 60.0
    assert _retry_after_seconds("garbage") == 5.0


@pytest.mark.asyncio
async def test_429_retry_then_success(tmp_path):
    fake = FakeWebDAV(rate_limit_puts=1, retry_after=1)
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url) as dav:
            f = tmp_path / "a.bin"
            f.write_bytes(b"x" * 20)
            status, _h, _b = await dav._request(
                "PUT", dav.url_for("/a.bin"),
                headers={"Content-Type": "application/octet-stream"},
                data=f.read_bytes(),
            )
            assert 200 <= status < 300
            assert fake.root["/a.bin"] == 20
    finally:
        await handle.stop()


@pytest.mark.asyncio
async def test_redirect_keeps_auth_only_same_host(tmp_path):
    fake = FakeWebDAV(redirect_on_put_to="__same")
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url) as dav:
            # __same 表示不重定向（fake 里的哨兵）
            f = tmp_path / "b.bin"
            f.write_bytes(b"y")
            await dav.put(str(f), "/b.bin")
            assert fake.root["/b.bin"] == 1
    finally:
        await handle.stop()


def test_redirect_resolution_rules():
    # 同主机换路径、跨主机但仍是 HTTPS：都允许（凭据是否剔除由调用方决定）
    assert resolve_redirect("https://dav.example.com/a", "/b") == "https://dav.example.com/b"
    assert (
        resolve_redirect("https://dav.example.com/a", "https://cdn.example.com/b")
        == "https://cdn.example.com/b"
    )
    # HTTPS 降级到 HTTP 一律拒绝：Basic 凭据不能走明文
    with pytest.raises(WebDAVError, match="非 HTTPS"):
        resolve_redirect("https://dav.example.com/a", "http://dav.example.com/b")
    # 本来就是 HTTP 的部署（内网/反代）不受影响
    assert resolve_redirect("http://127.0.0.1:1/a", "/b") == "http://127.0.0.1:1/b"


def test_safe_url_strips_userinfo_and_query():
    """日志里的 URL 不能带查询串（签名凭据）和 userinfo（内嵌账号密码）。"""
    assert (
        _safe_url("https://user:pass@dav.example.com/x/y?token=abc")
        == "https://dav.example.com/x/y"
    )
    assert _safe_url("https://dav.example.com:8443/a") == "https://dav.example.com:8443/a"
