"""WebDAV 客户端：MKCOL 建目录、流式 PUT、PROPFIND 查大小。

移植自 D:\\code\\download_downline\\src\\webdav.js 的实战语义：
- MKCOL 405 = 已存在视为成功；409 = 父目录缺失（由 mkdirs 逐级建）
- PUT 流式读取，内存与文件大小无关；空闲超时才判死
- 3xx 重定向最多 2 次；跨主机时剔除 Authorization（签名 URL 场景）
- 路径逐段 percent-encode，斜杠保留
- PROPFIND 兼容 207/200；404 → None；HEAD 作为降级（U6）
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import ssl
from typing import Any, Callable, Optional
from urllib.parse import quote, urljoin, urlsplit

import aiohttp

from . import util

LOG = logging.getLogger("offload.webdav")

_XML_PROPFIND = (
    '<?xml version="1.0"?>'
    '<D:propfind xmlns:D="DAV:"><D:prop><D:getcontentlength/></D:prop></D:propfind>'
)

# MKCOL 成功码：405 = 已存在；409 有歧义（"已存在" 或 "父目录缺失"），单独用 PROPFIND 判定
_OK_MKCOL = (200, 201, 405)
# PUT 失败里"重试无意义"的返回码（413 单请求过大、507 空间不足、403 配额/权限、400 请求非法）
_PERMANENT_PUT_STATUS = (400, 403, 405, 413, 507)

DEFAULT_CHUNK = 1024 * 1024


class WebDAVError(RuntimeError):
    pass


class WebDAVAuthError(WebDAVError):
    """401：凭据错误/过期。重试没有意义，必须让调用方立刻停下并报错。"""


class WebDAVPermanentError(WebDAVError):
    """4xx 里"再试也一样"的失败（403 配额/无权限、413 超过大小、507 空间不足…）。

    这些一律不重试：对一个 8GB 文件连传 4 遍再报错，浪费的正是最贵的东西。
    """


class _UploadAborted(WebDAVError):
    """调用方要求中止上传（例如任务被用户取消）。"""


class _FilePayload(aiohttp.Payload):
    """aiohttp Payload：按块流式读取本地文件，内存与文件大小无关，并可上报进度。

    read 放到 executor 里，避免大文件读盘阻塞事件循环。
    should_abort 每块检查一次：任务被取消时立刻掐断连接，
    否则用户点了取消，远端还会继续写几个小时，最后留下一个半截文件。
    """

    def __init__(
        self,
        path: str,
        size: int,
        on_progress: Optional[Callable[[int, int], None]] = None,
        chunk_size: int = DEFAULT_CHUNK,
        should_abort: Optional[Callable[[], bool]] = None,
    ) -> None:
        super().__init__(size, content_type="application/octet-stream")
        self._path = path
        self._size = size
        self._sent = 0
        self._chunk = chunk_size
        self._cb = on_progress
        self._abort = should_abort

    @property
    def path(self) -> str:
        return self._path

    def decode(self, encoding: str = "utf-8", errors: str = "strict") -> str:
        return f"<file payload {self._path} {self._size}B>"

    async def write(self, writer: Any) -> None:
        loop = asyncio.get_running_loop()
        fh = await loop.run_in_executor(None, open, self._path, "rb")
        try:
            while True:
                if self._abort is not None and self._abort():
                    raise _UploadAborted(f"上传已中止：{self._path}")
                chunk = await loop.run_in_executor(None, fh.read, self._chunk)
                if not chunk:
                    break
                await writer.write(chunk)
                self._sent += len(chunk)
                if self._cb:
                    try:
                        self._cb(self._sent, self._size)
                    except Exception:  # 进度回调出错不影响上传
                        pass
        finally:
            await loop.run_in_executor(None, fh.close)


def _encode_path(path: str) -> str:
    """'/a/b c.txt' → '/a/b%20c.txt'（逐段编码，保留斜杠）。"""
    return "/".join(quote(seg, safe="") for seg in path.split("/"))


def _norm(path: str) -> str:
    out = "/" + path.strip("/") if path.strip("/") else ""
    while "//" in out:
        out = out.replace("//", "/")
    return out


def resolve_redirect(url: str, location: str, *, method: str = "请求") -> str:
    """解析 3xx 目标；拒绝 HTTPS → 非 HTTPS（Basic 凭据不能跟着降级到明文）。"""
    next_url = urljoin(url, location)
    cur, nxt = urlsplit(url), urlsplit(next_url)
    if cur.scheme == "https" and nxt.scheme != "https":
        raise WebDAVError(
            f"{method} 拒绝把 HTTPS 重定向到非 HTTPS"
            f"（{_safe_url(url)} → {_safe_url(next_url)}）"
        )
    return next_url


def _join(*parts: str) -> str:
    segs = [p.strip("/") for p in parts if p and p.strip("/")]
    return "/" + "/".join(segs) if segs else ""


class WebDAV:
    def __init__(
        self,
        base_url: str,
        username: str = "",
        password: str = "",
        remote_dir: str = "",
        *,
        verify_tls: bool = True,
        idle_timeout_sec: int = 300,
        connect_timeout_sec: int = 15,
        max_redirects: int = 2,
        connection_limit: int = 8,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.remote_dir = _norm(remote_dir)
        self.idle_timeout = idle_timeout_sec
        self.connect_timeout = connect_timeout_sec
        self.max_redirects = max_redirects
        # 连接池上限：上传并发 × 任务并发 + 终验并发要能同时开，否则会互相排队
        self.connection_limit = max(4, connection_limit)
        self._auth_header = ""
        if username or password:
            import base64

            raw = f"{username}:{password}".encode()
            self._auth_header = "Basic " + base64.b64encode(raw).decode()
        self._session: Optional[aiohttp.ClientSession] = None
        self._ssl: Optional[ssl.SSLContext] | bool = None if verify_tls else False
        # 目录建过的缓存（完整远端路径）
        self._ensured: set[str] = set()

    # ------------------------------------------------------------ lifecycle
    async def __aenter__(self) -> "WebDAV":
        await self.open()
        return self

    async def __aexit__(self, *_exc) -> None:
        await self.close()

    async def open(self) -> None:
        if self._session and not self._session.closed:
            return
        connector = aiohttp.TCPConnector(
            ssl=self._ssl, limit=self.connection_limit, enable_cleanup_closed=True
        )
        self._session = aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(
                total=None, connect=self.connect_timeout, sock_read=self.idle_timeout
            ),
            auto_decompress=False,
        )

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    # ------------------------------------------------------------ url helpers
    def url_for(self, remote_path: str) -> str:
        """相对 remote_dir 的路径 → 完整 URL。"""
        return self.base_url + _encode_path(_join(self.remote_dir, remote_path))

    def url_for_full(self, full_path: str) -> str:
        """已含 remote_dir 的完整远端路径 → URL。"""
        return self.base_url + _encode_path(_norm(full_path))

    def full_path(self, remote_path: str) -> str:
        return _join(self.remote_dir, remote_path)

    # ------------------------------------------------------------ request core
    async def _request(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[dict[str, str]] = None,
        data: object = None,
        timeout_sec: Optional[float] = None,
        with_auth: bool = True,
        redirects: int | None = None,
        read_body: bool = True,
        body_limit: int = 65536,
        data_factory: Optional[Callable[[], object]] = None,
        retry_429: int = 2,
    ) -> tuple[int, dict[str, str], bytes]:
        """单次请求；手动跟 3xx（body 可重建时）。429 读 Retry-After 自动退避。

        返回 (status, headers, body)；body 最多 body_limit 字节（用于错误信息）。
        """
        if self._session is None or self._session.closed:
            raise WebDAVError("WebDAV 会话未打开")
        budget = self.max_redirects if redirects is None else redirects
        hdrs = dict(headers or {})
        if with_auth and self._auth_header:
            hdrs.setdefault("Authorization", self._auth_header)

        while True:
            timeout = aiohttp.ClientTimeout(
                total=None,
                connect=self.connect_timeout,
                sock_read=timeout_sec or self.idle_timeout,
            )
            async with self._session.request(
                method, url, headers=hdrs, data=data, timeout=timeout, allow_redirects=False
            ) as resp:
                if resp.status == 401:
                    # 凭据错误/被吊销：降级到 HEAD/Range 只会得到同样的 401，
                    # 再退避重试也永远不会成功，反而把任务耗到 failed 才报出根因。
                    await resp.read()
                    raise WebDAVAuthError(
                        f"{method} {_safe_url(url)} → HTTP 401 鉴权失败"
                        "（检查 webdav.username/password，或网盘的访问令牌是否过期）"
                    )
                if resp.status == 429 and retry_429 > 0:
                    await resp.read()
                    wait = _retry_after_seconds(resp.headers.get("Retry-After"))
                    LOG.warning(
                        "WebDAV %s 被限流（429），%.0fs 后重试（剩余 %d 次）",
                        method, wait, retry_429,
                    )
                    await asyncio.sleep(wait)
                    retry_429 -= 1
                    if data_factory is not None:
                        data = data_factory()
                    continue

                location = resp.headers.get("Location")
                if 300 <= resp.status < 400 and location and budget > 0:
                    await resp.read()
                    next_url = resolve_redirect(url, location, method=method)
                    host_changed = urlsplit(next_url).netloc != urlsplit(url).netloc
                    if host_changed:
                        hdrs.pop("Authorization", None)
                    if data is not None and data_factory is None:
                        raise WebDAVError(
                            f"{method} 重定向但请求体无法重放（{url} → {next_url}）"
                        )
                    LOG.warning(
                        "%s 被重定向 → %s（剩余 %d 次）",
                        method,
                        _safe_url(next_url),
                        budget - 1,
                    )
                    url = next_url
                    budget -= 1
                    if data_factory is not None:
                        data = data_factory()
                    continue

                if not read_body:
                    return resp.status, dict(resp.headers), b""
                chunks: list[bytes] = []
                total = 0
                async for chunk in resp.content.iter_chunked(16384):
                    if total < body_limit:
                        chunks.append(chunk[: body_limit - total])
                        total += len(chunk)
                        if total >= body_limit:
                            break
                    else:
                        break
                return resp.status, dict(resp.headers), b"".join(chunks)

    # ------------------------------------------------------------ MKCOL
    async def mkcol(self, full_path: str) -> bool:
        status, _h, body = await self._request("MKCOL", self.url_for_full(full_path))
        if status in _OK_MKCOL:
            return True
        if status == 409:
            # 有的网盘对"已存在"目录也返回 409（U6）：用 PROPFIND 确认一次再定论
            try:
                if await self.exists(full_path):
                    return True
            except Exception:
                pass
        raise WebDAVError(
            f"MKCOL {_norm(full_path)} → HTTP {status} {body[:200].decode('utf-8', 'replace')}".strip()
        )

    async def mkdirs(self, remote_path: str, known: Optional[set[str]] = None) -> None:
        """逐级建目录（含 remote_dir 各层）；known 命中则跳过。"""
        full = self.full_path(remote_path)
        cache = known if known is not None else self._ensured
        if len(cache) > 5000:
            # 长跑进程里缓存无限增长没意义（一次上传最多几十个目录）
            cache.clear()
        cur = ""
        for seg in full.split("/"):
            if not seg:
                continue
            cur += "/" + seg
            if cur in cache:
                continue
            await self.mkcol(cur)
            cache.add(cur)

    # ------------------------------------------------------------ PUT
    async def put(
        self,
        abs_file: str | os.PathLike,
        remote_path: str,
        *,
        on_progress: Optional[Callable[[int, int], None]] = None,
        timeout_sec: Optional[float] = None,
        chunk_size: int = DEFAULT_CHUNK,
        should_abort: Optional[Callable[[], bool]] = None,
    ) -> None:
        size = os.path.getsize(abs_file)

        def new_payload() -> _FilePayload:
            return _FilePayload(
                str(abs_file),
                size,
                on_progress,
                chunk_size=max(64, chunk_size),
                should_abort=should_abort,
            )

        body = new_payload()
        url = self.url_for(remote_path)
        status, _h, snippet = await self._request(
            "PUT",
            url,
            headers={"Content-Type": "application/octet-stream"},
            data=body,
            timeout_sec=timeout_sec,
            data_factory=new_payload,
            body_limit=2048,
        )
        if 200 <= status < 300:
            return
        detail = snippet.decode("utf-8", "replace").replace("\n", " ").strip()[:200]
        msg = f"PUT {remote_path} → HTTP {status}" + (f" {detail}" if detail else "")
        if status in _PERMANENT_PUT_STATUS:
            # 413（服务端限制单请求体）、507（空间不足）、403（配额/权限）重试也不会变
            raise WebDAVPermanentError(msg)
        raise WebDAVError(msg)

    # ------------------------------------------------------------ 小文件（跨机器租约用）
    #
    # 这两个方法走**完整远端路径**（以 / 开头、不含 remote_dir），因为跨机器租约
    # 必须独立于 remote_dir：两台机器的 remote_dir 可能被改成不同的值，那样
    # 各自读写的就不是同一个文件，"谁在跑"永远对不上。

    async def put_bytes(
        self,
        full_path: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> None:
        """直接 PUT 一段字节（几十字节的租约文件，不需要流式）。"""
        status, _h, snippet = await self._request(
            "PUT",
            self.url_for_full(full_path),
            headers={"Content-Type": content_type, "Content-Length": str(len(data))},
            data=data,
            body_limit=2048,
        )
        if 200 <= status < 300:
            return
        detail = snippet.decode("utf-8", "replace").replace("\n", " ").strip()[:200]
        msg = f"PUT {_norm(full_path)} → HTTP {status}" + (f" {detail}" if detail else "")
        if status in _PERMANENT_PUT_STATUS:
            raise WebDAVPermanentError(msg)
        raise WebDAVError(msg)

    async def fetch(self, full_path: str, *, limit: int = 65536) -> Optional[bytes]:
        """GET 小文件；不存在 → None。只读，不写。"""
        status, _h, body = await self._request(
            "GET", self.url_for_full(full_path), body_limit=limit
        )
        if status == 404:
            return None
        if 200 <= status < 300:
            return body
        raise WebDAVError(f"GET {_norm(full_path)} → HTTP {status}")

    # ------------------------------------------------------------ PROPFIND
    async def exists(self, full_path: str) -> bool:
        """已含 remote_dir 的完整远端路径是否存在（目录/文件都算）。"""
        status, _h, _b = await self._request(
            "PROPFIND",
            self.url_for_full(full_path),
            headers={"Depth": "0", "Content-Type": "application/xml"},
            data=_XML_PROPFIND.encode(),
            body_limit=4096,
        )
        return status in (200, 207)

    async def remote_size(self, remote_path: str) -> Optional[int]:
        """远端文件字节数；不存在 → None。PROPFIND 失败时降级 HEAD（U6）。"""
        status, _h, body = await self._request(
            "PROPFIND",
            self.url_for(remote_path),
            headers={"Depth": "0", "Content-Type": "application/xml"},
            data=_XML_PROPFIND.encode(),
        )
        if status == 404:
            return None
        if status in (200, 207):
            size = _parse_content_length(body)
            if size is not None:
                return size
            # 200/207 但没有大小字段：继续降级
        return await self._head_size(remote_path)

    async def _head_size(self, remote_path: str) -> Optional[int]:
        status, headers, _body = await self._request(
            "HEAD", self.url_for(remote_path), read_body=False
        )
        if status == 404:
            return None
        if 200 <= status < 300:
            val = headers.get("Content-Length") or headers.get("content-length")
            try:
                return int(val) if val is not None else None
            except ValueError:
                return None
        # 403/405/501：HEAD 或 PROPFIND 被网盘禁用 → 再降级一次 Range GET（U6 第三级）
        return await self._range_size(remote_path)

    async def _range_size(self, remote_path: str) -> Optional[int]:
        """Range: bytes=0-0 取 1 字节，从 Content-Range 读总长度（最省流量的兜底）。"""
        status, headers, body = await self._request(
            "GET",
            self.url_for(remote_path),
            headers={"Range": "bytes=0-0"},
            read_body=True,
            body_limit=64,
        )
        if status == 404:
            return None
        content_range = headers.get("Content-Range") or headers.get("content-range") or ""
        total = content_range.rsplit("/", 1)[-1] if "/" in content_range else ""
        if total.isdigit():
            return int(total)
        if status in (200, 206):
            # 服务端忽略 Range 但回了全长：用 Content-Length 头（不能用实际读到的 body 长度，
            # body 被 body_limit 截断过，会得出错误的"远端大小"从而让终验误判）
            for key in ("Content-Length", "content-length"):
                val = headers.get(key, "")
                if val.isdigit():
                    return int(val)
        return None

    # ------------------------------------------------------------ probes
    async def probe(self) -> dict[str, object]:
        """doctor 用：MKCOL / PUT / PROPFIND / DELETE 探针（路径相对 remote_dir）。

        探针目录**不带点号**：部分网盘（坚果云等）禁止隐藏文件/目录，用 `.offload-probe`
        会让 PUT 稳定返回 5xx，doctor 于是误报"网盘不可用"，而真实上传路径
        （`{date}_{name}`）其实完全正常。真实上传不走隐藏目录，探针也不该走。

        PUT 分**两处**做：remote_dir 根下、以及刚建出来的子目录里。这样能区分
        - 两处都失败 → 整个存储不可写（配额/磁盘满/只读/后端异常）
        - 只有子目录失败 → 新建目录的权限/属主继承有问题，与网格盘无关
        （MKCOL 只动目录元数据，PUT 才真正落到存储层，所以"MKCOL ok + PUT 500"
        基本可以断定问题在存储后端，不在鉴权与路径。）
        """
        report: dict[str, object] = {}
        dir_name = "offload-probe"
        sub_file = dir_name + "/hello.txt"
        root_file = "offload-probe-root.txt"
        payload = b"offload doctor probe\n"

        try:
            await self.mkdirs(dir_name)
            report["mkcol"] = "ok"
        except Exception as exc:
            report["mkcol"] = f"fail: {exc}"

        async def _put(rel_path: str, key: str, data: bytes = payload) -> None:
            """PUT 两次：5xx 有可能是服务端的瞬时抖动（真实上传会退避重试）。

            doctor 若只试一次，会把"偶发 500"报成"网盘不可用"；记录下来是第几次
            成功，用户就能直接判断是稳定故障还是抖动。
            """
            last = ""
            for attempt in (1, 2):
                try:
                    status, _h, body = await self._request(
                        "PUT",
                        self.url_for(rel_path),
                        headers={
                            "Content-Type": "application/octet-stream",
                            "Content-Length": str(len(data)),
                        },
                        data=data,
                        # 失败时把服务端完整报错带出来：SabreDAV/Nextcloud 的 <d:exception>
                        # 和 <d:responsedescription> 是唯一线索，截断到 100 字符只剩
                        # 一句没有信息量的 "The request cou…"。
                        body_limit=4096,
                    )
                except Exception as exc:
                    last = f"fail: {exc}"
                    continue
                if 200 <= status < 300:
                    report[key] = "ok" if attempt == 1 else f"ok（第 {attempt} 次才成功）"
                    return
                detail = body[:600].decode("utf-8", "replace").replace("\n", " ").strip()
                last = f"HTTP {status} {detail}"
                if status < 500:
                    break  # 4xx 重试也不会变
            report[key] = last

        # 根目录下（不依赖刚建的子目录）
        await _put(root_file, "put")
        # 子目录里（验证新建目录是否可写）
        await _put(sub_file, "put_subdir")

        expect = len(payload)
        report["propfind_expect"] = expect
        try:
            report["propfind"] = await self.remote_size(sub_file)
        except Exception as exc:
            report["propfind"] = f"fail: {exc}"

        for rel in (sub_file, root_file):
            try:
                await self._request("DELETE", self.url_for(rel), read_body=False)
            except Exception:
                pass
        try:
            await self._request("DELETE", self.url_for(dir_name), read_body=False)
        except Exception:
            pass
        return report


def is_transient_error(exc: BaseException) -> bool:
    """这次失败是"等一会儿再试可能就好了"，还是"再试也一样"。

    判据只来自错误本身，不看任务状态：
    - WebDAVAuthError / WebDAVPermanentError / 4xx（除 408/429）→ 永久
    - 连接失败、读写超时、5xx、连接被重置 → 瞬时（凌晨断网一次不该把 20GB 的上传判死）
    """
    if isinstance(exc, (WebDAVAuthError, WebDAVPermanentError, _UploadAborted)):
        return False
    if isinstance(exc, (aiohttp.ClientConnectionError, aiohttp.ServerDisconnectedError)):
        return True
    if isinstance(exc, (asyncio.TimeoutError, ConnectionError, TimeoutError)):
        return True
    if isinstance(exc, aiohttp.ClientError):
        return True
    if isinstance(exc, WebDAVError):
        status = _http_status_of(str(exc))
        if status is None:
            return True          # 未带状态码的 WebDAVError：多半是连接层问题
        if status == 408 or status == 429:
            return True
        return status >= 500
    return False


def _http_status_of(text: str) -> Optional[int]:
    m = re.search(r"HTTP (\d{3})", text)
    return int(m.group(1)) if m else None


def _retry_after_seconds(value: Optional[str]) -> float:
    """解析 Retry-After（秒数或 HTTP 日期），兜底 5s，上限 60s。"""
    if not value:
        return 5.0
    value = value.strip()
    try:
        return min(60.0, max(1.0, float(value)))
    except ValueError:
        pass
    try:
        import email.utils
        from datetime import datetime, timezone

        dt = email.utils.parsedate_to_datetime(value)
        delta = (dt - datetime.now(timezone.utc)).total_seconds()
        return min(60.0, max(1.0, delta))
    except Exception:
        return 5.0


def _parse_content_length(body: bytes) -> Optional[int]:
    import re

    m = re.search(rb"<[^>]*getcontentlength[^>]*>\s*(\d+)\s*</", body, re.IGNORECASE)
    if not m:
        m = re.search(rb"getcontentlength[a-zA-Z0-9:_\-]*=\"?(\d+)\"?", body, re.IGNORECASE)
    return int(m.group(1)) if m else None


def _safe_url(url: str) -> str:
    """日志里不打印查询串（签名 URL 含临时凭据）与 userinfo（可能内嵌账号密码）。"""
    parts = urlsplit(url)
    netloc = parts.netloc.rsplit("@", 1)[-1]
    return f"{parts.scheme}://{netloc}{parts.path}"


async def upload_file(
    dav: WebDAV,
    abs_file: str,
    remote_path: str,
    *,
    concurrency: int = 2,
    retries: int = 3,
    backoff_base: float = 2.0,
    chunk_size: int = DEFAULT_CHUNK,
    on_progress: Optional[Callable[[int, int], None]] = None,
    should_abort: Optional[Callable[[], bool]] = None,
) -> None:
    """带指数退避的 PUT（2s/4s/8s，封顶 60s）。被取消/中止时不重试。"""
    last: Optional[Exception] = None
    for attempt in range(retries + 1):
        try:
            await dav.put(
                abs_file,
                remote_path,
                on_progress=on_progress,
                chunk_size=chunk_size,
                should_abort=should_abort,
            )
            return
        except (WebDAVError, aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
            last = exc
            if should_abort is not None and should_abort():
                # 用户取消：不要再重试把远端继续写下去
                raise
            if not is_transient_error(exc):
                # 401/403/413/507/本地读盘错误：重试只会白等（或白传）一遍
                raise
            if attempt >= retries:
                break
            delay = min(60.0, backoff_base * (2 ** attempt))
            LOG.warning(
                "上传 %s 第 %d 次失败，%.0fs 后重试：%s", remote_path, attempt + 1, delay, util.redact(str(exc))
            )
            await asyncio.sleep(delay)
    assert last is not None
    raise last
