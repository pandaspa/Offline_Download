"""测试用假 WebDAV 服务器（aiohttp）。

能力与故障注入（对应 PLAN.md 测试矩阵）：
- MKCOL：405 已存在视为成功；``mkcol_conflict_parent`` 时对已存在路径返回 409
- PUT：可注入前 N 次 500、2xx 但截断（记录错误大小）、429 + Retry-After、
      404 父目录缺失、重定向（跨主机剔除鉴权）
- PROPFIND：可配置返回 207 / 200-无长度 / 500（触发 HEAD 降级）
- HEAD：返回 Content-Length
- 记录每次请求，供断言"不重复 PUT"
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Optional

from aiohttp import web


@dataclass
class FakeWebDAV:
    root: dict[str, int] = field(default_factory=dict)          # path → size
    contents: dict[str, bytes] = field(default_factory=dict)    # path → 真实内容（GET 用）
    dirs: set[str] = field(default_factory=set)
    requests: list[tuple[str, str]] = field(default_factory=list)  # (method, path)
    puts: list[str] = field(default_factory=list)
    fail_put_times: int = 0            # 前 N 次 PUT 返回 500
    truncate_put: bool = False         # 2xx 但只存一半大小
    propfind_mode: str = "207"         # 207 | bare200 | broken
    mkcol_existing_409: bool = False   # 已存在目录返回 409 而非 405（U6 兼容性）
    head_disabled: bool = False        # HEAD 返回 405（触发 Range GET 兜底）
    ignore_range: bool = False         # GET 忽略 Range 头，直接回 200 + Content-Length
    require_auth: Optional[tuple[str, str]] = None
    redirect_on_put_to: Optional[str] = None
    fail_put_status: int = 500
    fail_put_body: str = "injected failure"   # 500 响应体（默认纯文本；可设成 nginx 的整页 HTML）
    fail_put_paths: set[str] = field(default_factory=set)  # 这些路径的 PUT 永远失败
    retry_after: int = 1
    rate_limit_puts: int = 0           # 前 N 次 PUT 返回 429
    _pk: int = 0

    # -------------------------------------------------- auth
    def _check_auth(self, request: web.Request) -> bool:
        if not self.require_auth:
            return True
        import base64

        user, pwd = self.require_auth
        want = "Basic " + base64.b64encode(f"{user}:{pwd}".encode()).decode()
        return request.headers.get("Authorization") == want

    # -------------------------------------------------- handlers
    async def mkcol(self, request: web.Request) -> web.Response:
        path = self._path(request)
        self.requests.append(("MKCOL", path))
        if not self._check_auth(request):
            return web.Response(status=401)
        if path in self.dirs:
            return web.Response(status=409 if self.mkcol_existing_409 else 405)
        parent = path.rsplit("/", 1)[0] or "/"
        if parent != "/" and parent not in self.dirs:
            return web.Response(status=409)
        self.dirs.add(path)
        return web.Response(status=201)

    async def put(self, request: web.Request) -> web.Response:
        path = self._path(request)
        self.requests.append(("PUT", path))
        self.puts.append(path)
        if not self._check_auth(request):
            return web.Response(status=401)
        if self.redirect_on_put_to and self.redirect_on_put_to != "__same":
            raise web.HTTPTemporaryRedirect(self.redirect_on_put_to + path)
        if self.rate_limit_puts > 0:
            self.rate_limit_puts -= 1
            return web.Response(status=429, headers={"Retry-After": str(self.retry_after)})
        if path in self.fail_put_paths:
            # 只让指定文件失败：复现"54 个文件里只有 1 个撞上 500"
            return web.Response(status=self.fail_put_status, text=self.fail_put_body)
        if self.fail_put_times > 0:
            self.fail_put_times -= 1
            return web.Response(status=self.fail_put_status, text=self.fail_put_body)
        parent = path.rsplit("/", 1)[0] or "/"
        if parent != "/" and parent not in self.dirs:
            return web.Response(status=409, text="parent missing")
        body = await request.read()
        size = len(body) // 2 if self.truncate_put else len(body)
        self.root[path] = size
        # 存下真实内容：跨机器租约（offload/lease.py）要用 GET 读回自己写的东西。
        # 截断模式（验证终验失败）只存半截，和真实网盘行为一致。
        self.contents[path] = body[:size]
        return web.Response(status=201)

    async def propfind(self, request: web.Request) -> web.Response:
        path = self._path(request)
        self.requests.append(("PROPFIND", path))
        if not self._check_auth(request):
            return web.Response(status=401)
        if self.propfind_mode == "broken":
            return web.Response(status=500)
        if path not in self.root and path not in self.dirs:
            return web.Response(status=404)
        size = self.root.get(path, 0)
        xml = (
            '<?xml version="1.0"?><D:multistatus xmlns:D="DAV:"><D:response>'
            f"<D:href>{path}</D:href><D:propstat><D:prop>"
            f"<D:getcontentlength>{size}</D:getcontentlength>"
            "</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat>"
            "</D:response></D:multistatus>"
        )
        if self.propfind_mode == "bare200":
            # 不标准实现：200 + 空 body（触发 HEAD 降级）
            return web.Response(status=200, body=b"")
        return web.Response(status=207, body=xml.encode(), content_type="application/xml")

    async def head(self, request: web.Request) -> web.Response:
        path = self._path(request)
        self.requests.append(("HEAD", path))
        if self.head_disabled:
            return web.Response(status=405)
        if path not in self.root:
            return web.Response(status=404)
        return web.Response(status=200, headers={"Content-Length": str(self.root[path])})

    async def get(self, request: web.Request) -> web.Response:
        path = self._path(request)
        self.requests.append(("GET", path))
        if path not in self.root:
            return web.Response(status=404)
        size = self.root[path]
        rng = request.headers.get("Range", "")
        if not rng:
            # 普通 GET（跨机器租约读回自己写的内容）：真实文件内容
            return web.Response(
                status=200,
                body=self.contents.get(path, b""),
                headers={"Content-Length": str(size)} if self.ignore_range else {},
            )
        if not self.ignore_range:
            # 只回 1 字节 + Content-Range: bytes 0-0/总长
            return web.Response(
                status=206,
                body=b"x",
                headers={"Content-Range": f"bytes 0-0/{size}", "Content-Length": "1"},
            )
        # 服务端忽略 Range：200 + Content-Length，但只回前 1KB
        # （客户端按 body_limit 提前 break，不会等满 Content-Length）
        return web.Response(
            status=200,
            body=b"x" * min(size, 1024),
            headers={"Content-Length": str(size)},
        )

    async def delete(self, request: web.Request) -> web.Response:
        path = self._path(request)
        self.root.pop(path, None)
        self.contents.pop(path, None)
        self.dirs.discard(path)
        return web.Response(status=204)

    async def options(self, request: web.Request) -> web.Response:
        return web.Response(status=200, headers={"DAV": "1,2"})

    # -------------------------------------------------- helpers
    @staticmethod
    def _path(request: web.Request) -> str:
        from urllib.parse import unquote

        return unquote(request.path)

    def app(self) -> web.Application:
        a = web.Application(client_max_size=32 * 1024 * 1024)
        a.router.add_route("MKCOL", "/{tail:.*}", self.mkcol)
        a.router.add_route("PUT", "/{tail:.*}", self.put)
        a.router.add_route("PROPFIND", "/{tail:.*}", self.propfind)
        a.router.add_route("HEAD", "/{tail:.*}", self.head)
        a.router.add_route("GET", "/{tail:.*}", self.get)
        a.router.add_route("DELETE", "/{tail:.*}", self.delete)
        a.router.add_route("OPTIONS", "/{tail:.*}", self.options)
        return a


class ServerHandle:
    """在 127.0.0.1 的随机端口起一个 aiohttp 应用（自己开 socket，便于取端口）。"""

    def __init__(self, app: web.Application) -> None:
        self.runner = web.AppRunner(app, access_log=None)
        self.port = 0
        self._sock = None

    async def start(self) -> str:
        import socket

        await self.runner.setup()
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", 0))
        self.port = sock.getsockname()[1]
        sock.listen(128)
        sock.setblocking(False)
        self._sock = sock
        site = web.SockSite(self.runner, sock)
        await site.start()
        return f"http://127.0.0.1:{self.port}"

    async def stop(self) -> None:
        await self.runner.cleanup()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None


async def start_fake_dav(dav: FakeWebDAV) -> tuple[str, ServerHandle]:
    handle = ServerHandle(dav.app())
    url = await handle.start()
    return url, handle


if __name__ == "__main__":  # 手动调试：python -m tests.fake_webdav
    async def main() -> None:
        dav = FakeWebDAV()
        url, _h = await start_fake_dav(dav)
        print("fake webdav:", url)
        await asyncio.Event().wait()

    asyncio.run(main())
