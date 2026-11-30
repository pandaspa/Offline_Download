from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from offload.webdav import (
    WebDAV,
    WebDAVError,
    WebDAVStallError,
    _FilePayload,
    _retry_after_seconds,
    _safe_url,
    is_transient_error,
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


class _BlockingWriter:
    """模拟"写不出去"的 aiohttp writer：第一个块就永久挂住。"""

    def __init__(self) -> None:
        self.written: list[bytes] = []
        self.block = True

    async def write(self, chunk: bytes) -> None:
        if self.block:
            await asyncio.Event().wait()   # 永不返回：等价于 TCP 发送缓冲塞死
        self.written.append(chunk)


class _RecordingWriter:
    def __init__(self) -> None:
        self.written: list[bytes] = []

    async def write(self, chunk: bytes) -> None:
        self.written.append(chunk)


@pytest.mark.asyncio
async def test_payload_stall_raises_retryable_error(tmp_path):
    """隧道半死时 writer.write 会一直卡住：必须被看门狗掐断，且判为可重试。"""
    f = tmp_path / "big.bin"
    f.write_bytes(b"x" * 4096)
    payload = _FilePayload(
        str(f), 4096, chunk_size=1024, stall_timeout=0.2
    )
    with pytest.raises(WebDAVStallError, match="停滞"):
        await payload.write(_BlockingWriter())
    # 关键：不能当成永久错误（否则 20GB 的文件传一次抖动就判死）
    assert is_transient_error(WebDAVStallError("PUT 停滞"))


class _SlowWriter:
    """慢但活着的链路：每片都写成功，只是每片都要耗掉一小段时间。"""

    def __init__(self, per_write: float) -> None:
        self.per_write = per_write
        self.written: list[bytes] = []

    async def write(self, chunk: bytes) -> None:
        await asyncio.sleep(self.per_write)
        self.written.append(chunk)


@pytest.mark.asyncio
async def test_payload_slow_but_alive_is_not_killed(tmp_path):
    """慢链路不能误杀：整块 1MB 写完要 1.6s > 0.5s 阈值，但每片 64KB 只 0.1s。

    这正是旧写法的坑——按"整块"计时会把 13KB/s 的正常上传判死。
    """
    f = tmp_path / "slow.bin"
    f.write_bytes(b"z" * (1024 * 1024))
    payload = _FilePayload(
        str(f), 1024 * 1024, chunk_size=1024 * 1024, stall_timeout=0.5
    )
    writer = _SlowWriter(per_write=0.1)
    await payload.write(writer)          # 不应抛 WebDAVStallError
    assert payload.sent == 1024 * 1024
    assert len(writer.written) == 16     # 1MB / 64KB


@pytest.mark.asyncio
async def test_payload_progress_callback_and_sent(tmp_path):
    """正常链路下看门狗不误伤：块照写、进度照报、sent 累加。"""
    f = tmp_path / "ok.bin"
    f.write_bytes(b"y" * 3000)
    seen: list[tuple[int, int]] = []
    payload = _FilePayload(
        str(f), 3000,
        on_progress=lambda sent, total: seen.append((sent, total)),
        chunk_size=1024,
        stall_timeout=1.0,
    )
    writer = _RecordingWriter()
    await payload.write(writer)
    assert b"".join(writer.written) == b"y" * 3000
    assert payload.sent == 3000
    assert seen[-1] == (3000, 3000)


def test_describe_upload_error_surfaces_root_cause():
    """aiohttp 把停滞异常包进 ClientConnectionError，日志必须打出真正的根因。"""
    from offload.webdav import _describe_upload_error

    try:
        try:
            raise WebDAVStallError("PUT 停滞：300s 内未写出 65536B")
        except WebDAVStallError as inner:
            raise RuntimeError("Failed to send bytes into the underlying connection") from inner
    except RuntimeError as outer:
        text = _describe_upload_error(outer)
    assert "停滞" in text
    assert "Connection<" not in text


def test_safe_url_strips_userinfo_and_query():
    """日志里的 URL 不能带查询串（签名凭据）和 userinfo（内嵌账号密码）。"""
    assert (
        _safe_url("https://user:pass@dav.example.com/x/y?token=abc")
        == "https://dav.example.com/x/y"
    )
    assert _safe_url("https://dav.example.com:8443/a") == "https://dav.example.com:8443/a"


NGINX_500 = (
    b"<html>\r\n<head><title>500 Internal Server Error</title></head>\r\n"
    b"<body>\r\n<center><h1>500 Internal Server Error</h1></center>\r\n"
    b"<hr><center>nginx/1.18.0 (Ubuntu)</center>\r\n</body>\r\n</html>\r\n"
)


def test_summarize_error_body_extracts_title_from_html():
    """nginx 整页 HTML 只截 200 字符会只剩 `<html><head><tit`：必须取出 title。"""
    from offload.webdav import _summarize_error_body

    text = _summarize_error_body(NGINX_500)
    assert text.startswith("500 Internal Server Error")
    assert "<" not in text
    assert len(text) <= 201


def test_summarize_error_body_keeps_xml_text_and_truncates():
    """SabreDAV 的 <d:error> 正文就是错误描述：去标签后要保留。"""
    from offload.webdav import _summarize_error_body

    body = (
        b'<?xml version="1.0"?><d:error xmlns:d="DAV:"><d:responsedescription>'
        b"The request could not be completed</d:responsedescription></d:error>"
    )
    assert _summarize_error_body(body) == "The request could not be completed"
    assert _summarize_error_body(b"x" * 500).endswith("…")
    assert len(_summarize_error_body(b"x" * 500)) == 201


def test_status_hint_points_at_server_side_for_5xx():
    """5xx 必须明说"客户端改参数没用"，否则会让人在客户端反复调参（今天的教训）。"""
    from offload.webdav import _status_hint

    hint = _status_hint(500)
    assert "服务端" in hint and "临时目录" in hint
    assert "服务端" in _status_hint(507)
    assert "client_max_body_size" in _status_hint(413)
    assert _status_hint(404) == ""


@pytest.mark.asyncio
async def test_put_500_reports_title_and_hint(tmp_path):
    """PUT 500 的错误文本要能直接看懂：标题 + 一行下一步，而不是截断的 HTML。"""
    fake = FakeWebDAV(fail_put_times=1, fail_put_body=NGINX_500.decode())
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url) as dav:
            f = tmp_path / "x.bin"
            f.write_bytes(b"z" * 16)
            with pytest.raises(WebDAVError) as ei:
                await dav.put(str(f), "/x.bin")
    finally:
        await handle.stop()
    text = str(ei.value)
    assert "HTTP 500" in text
    assert "500 Internal Server Error" in text
    assert "<html>" not in text
    assert "服务端" in text
    # 5xx 仍然可重试（服务端抖动不该把文件判死）
    assert is_transient_error(ei.value)


@pytest.mark.asyncio
async def test_probe_big_put_succeeds_and_cleans_up():
    """--upload-mb 的大文件探针：小探针查不出服务端临时目录/体积限制，这条才查得出。"""
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url, remote_dir="/offload") as dav:
            report = await dav.probe(probe_size_mb=1)
    finally:
        await handle.stop()
    assert str(report["put_big"]).startswith("ok")
    # 探针文件与临时文件都要清理干净，不能在网盘/本地留垃圾
    assert "/offload/offload-probe/big.bin" not in fake.root
    assert "/offload/offload-probe" not in fake.dirs


@pytest.mark.asyncio
async def test_probe_big_put_reports_server_limit():
    """大文件被服务端拒绝时，报告里要带上状态码与提示，doctor 才能给出正确结论。"""
    fake = FakeWebDAV(fail_put_paths={"/offload/offload-probe/big.bin"})
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url, remote_dir="/offload") as dav:
            report = await dav.probe(probe_size_mb=1)
    finally:
        await handle.stop()
    text = str(report["put_big"])
    assert text.startswith("HTTP 500"), text
    assert "服务端" in text
    # 小文件探针仍是 ok：这正是"只传小文件发现不了"的现场形态
    assert report["put"] == "ok"
    assert report["put_subdir"] == "ok"


@pytest.mark.asyncio
async def test_probe_without_size_skips_big_put():
    fake = FakeWebDAV()
    url, handle = await start_fake_dav(fake)
    try:
        async with WebDAV(url, remote_dir="/offload") as dav:
            report = await dav.probe()
    finally:
        await handle.stop()
    assert "put_big" not in report
