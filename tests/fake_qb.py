"""测试用假 qBittorrent WebUI API（aiohttp）。

可切换 4.6.7 / 5.0.3 两套语义（U1），并注入故障：
- metaDL 卡死（磁力无源）
- error / missingFiles
- 403 会话失效（要求重新登录）
- 重复 add（同一磁力返回 409 或者静默忽略）
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Optional

from aiohttp import web

from .fake_webdav import ServerHandle


VERSIONS = {
    "4.6.7": {"app_version": "v4.6.7", "webapi": "2.8.3", "stop": "pause", "paused_state": "pausedUP"},
    "5.0.3": {"app_version": "v5.0.3", "webapi": "2.11.4", "stop": "stop", "paused_state": "stoppedUP"},
}


@dataclass
class FakeTorrent:
    hash: str
    name: str = ""
    progress: float = 0.0
    state: str = "downloading"
    size: int = 1024
    amount_left: int = 1024
    dlspeed: int = 0
    save_path: str = "/downloads"
    content_path: str = ""
    removed: bool = False
    # 做种情况（/torrents/info 的真实字段）
    num_seeds: int = 0
    num_complete: int = 0
    num_leechs: int = 0
    num_incomplete: int = 0
    availability: float = 0.0


@dataclass
class FakeQB:
    version: str = "5.0.3"
    torrents: dict[str, FakeTorrent] = field(default_factory=dict)
    added: list[str] = field(default_factory=list)
    stopped: list[str] = field(default_factory=list)
    deleted: list[tuple[str, bool]] = field(default_factory=list)
    relocated: list[tuple[str, str]] = field(default_factory=list)
    requests: list[tuple[str, str]] = field(default_factory=list)
    require_auth: Optional[tuple[str, str]] = None
    fail_auth_once: bool = False       # 第一次 API 调用 403，验证重登录
    preferences: dict = field(default_factory=dict)
    reject_duplicates: bool = False   # true = 重复 add 返回 HTTP 200 + "Fails."（真实 qB 行为）
    # /transfer/info（connection_status / dht_nodes / 速度）
    transfer: dict = field(default_factory=dict)
    # 每个 hash 的 tracker 列表（/torrents/trackers）；不设置则给一条"未联系"的公共 tracker
    trackers: dict[str, list[dict]] = field(default_factory=dict)
    added_trackers: list[tuple[str, list[str]]] = field(default_factory=list)
    reannounced: list[str] = field(default_factory=list)
    # 已 start/resume 的 hash（暂停 → 继续）
    started: list[str] = field(default_factory=list)
    # 每个 hash 的文件清单（/torrents/files）：{name, size, progress, priority}
    files: dict[str, list[dict]] = field(default_factory=dict)
    # filePrio 调用记录：(hash, 文件 id 列表, 优先级)
    priorities: list[tuple[str, list[str], int]] = field(default_factory=list)
    # 每次 /torrents/info 调用推进多少字节（模拟真实下载进度，供自检测试用）
    data_per_poll: int = 0
    # true = 新提交的种子直接带元数据（跳过 metaDL），供磁力自检测试
    metadata_on_add: bool = False
    _session_ok: bool = True

    def spec(self) -> dict:
        return VERSIONS[self.version]

    # -------------------------------------------------- helpers
    def _check_auth(self, request: web.Request) -> bool:
        if not self.require_auth:
            return True
        cookie = request.cookies.get("SID")
        return cookie == "ok" if cookie else False

    def _state_for_completed(self) -> str:
        return self.spec()["paused_state"]

    def complete(self, qb_hash: str, *, state: Optional[str] = None, name: str = "", size: int = 1024) -> None:
        t = self.torrents[qb_hash]
        t.progress = 1.0
        t.amount_left = 0
        t.size = size
        t.state = state or ("uploading")
        if name:
            t.name = name

    def make_meta(self, qb_hash: str, *, name: str = "Sintel", size: int = 135582070) -> None:
        """把种子从 metaDL 推进到"有元数据、还没下数据"。"""
        t = self.torrents[qb_hash]
        t.name = name
        t.size = size
        t.amount_left = size
        t.state = "downloading"

    # -------------------------------------------------- handlers
    async def login_handler(self, request: web.Request) -> web.Response:
        if self.require_auth:
            form = await request.post()
            user, pwd = self.require_auth
            if form.get("username") == user and form.get("password") == pwd:
                resp = web.Response(text="Ok.")
                resp.set_cookie("SID", "ok")
                return resp
            return web.Response(text="Fails.")
        resp = web.Response(text="Ok.")
        resp.set_cookie("SID", "ok")
        return resp

    async def version_handler(self, request: web.Request) -> web.Response:
        self.requests.append(("GET", "/version"))
        return web.Response(text=self.spec()["app_version"])

    async def webapi_version_handler(self, request: web.Request) -> web.Response:
        return web.Response(text=self.spec()["webapi"])

    def _guard(self, request: web.Request) -> Optional[web.Response]:
        if self.require_auth and not self._check_auth(request):
            return web.Response(status=403)
        if self.fail_auth_once:
            self.fail_auth_once = False
            return web.Response(status=403)
        return None

    async def add_handler(self, request: web.Request) -> web.Response:
        self.requests.append(("POST", "/torrents/add"))
        g = self._guard(request)
        if g:
            return g
        form = await request.post()
        urls = form.get("urls", "")
        savepath = form.get("savepath", "/downloads")
        torrent_file = form.get("torrents")
        # 自检测试用：让新提交的种子直接带上元数据（真实 qB 要等 announce 才拿到）
        preset = self.metadata_on_add
        if hasattr(torrent_file, "file"):
            # .torrent 文件上传：真实 qB 按 info 字典的 SHA-1 建条目
            from offload.qb import torrent_infohash

            h = torrent_infohash(torrent_file.file.read())
        elif urls:
            from offload.qb import magnet_hash

            h = magnet_hash(urls.split("\n")[0])
            if not h:
                # 直链没有 btih：真实 qB 会自己算一个 hash，这里用 url 的 sha1 模拟
                import hashlib

                h = hashlib.sha1(urls.split("\n")[0].encode()).hexdigest()
        else:
            h = "filehash"
        self.added.append(urls if urls else "<torrent-file>")
        if h in self.torrents:
            if self.reject_duplicates:
                return web.Response(text="Fails.")
            return web.Response(text="Ok.")
        self.torrents[h] = FakeTorrent(
            hash=h,
            name=form.get("name", "") or h,
            save_path=savepath,
            content_path="",
            size=0,
            amount_left=0,
            state="metaDL",
        )
        if preset:
            self.make_meta(h)
        return web.Response(text="Ok.")

    async def info_handler(self, request: web.Request) -> web.Response:
        self.requests.append(("GET", "/torrents/info"))
        g = self._guard(request)
        if g:
            return g
        hashes = request.query.get("hashes", "")
        wanted = [h for h in hashes.split("|") if h] if hashes else None
        rows = []
        for t in self.torrents.values():
            if wanted and t.hash not in wanted:
                continue
            if self.data_per_poll and t.state not in ("metaDL", "forcedMetaDL") and t.amount_left > 0:
                t.amount_left = max(0, t.amount_left - self.data_per_poll)
                t.progress = 1.0 - t.amount_left / t.size if t.size else 0.0
                t.dlspeed = self.data_per_poll
                if t.amount_left == 0:
                    t.state = "uploading"
            rows.append(
                {
                    "hash": t.hash,
                    "name": t.name,
                    "state": t.state,
                    "progress": t.progress,
                    "size": t.size,
                    "total_size": t.size,
                    "amount_left": t.amount_left,
                    "dlspeed": t.dlspeed,
                    "upspeed": 0,
                    "eta": 0,
                    "save_path": t.save_path,
                    "content_path": t.content_path,
                    "num_seeds": t.num_seeds,
                    "num_complete": t.num_complete,
                    "num_leechs": t.num_leechs,
                    "num_incomplete": t.num_incomplete,
                    "availability": t.availability,
                }
            )
        return web.Response(text=json.dumps(rows), content_type="application/json")

    async def trackers_handler(self, request: web.Request) -> web.Response:
        self.requests.append(("GET", "/torrents/trackers"))
        g = self._guard(request)
        if g:
            return g
        h = request.query.get("hash", "")
        rows = self.trackers.get(h)
        if rows is None:
            rows = [
                {
                    "url": "** [DHT] **",
                    "status": 2,
                    "num_peers": 0,
                    "msg": "",
                },
                {
                    "url": "udp://tracker.opentrackr.org:1337/announce",
                    "status": 1,  # 未联系（刚提交的真实状态）
                    "num_peers": 0,
                    "num_seeds": 0,
                    "num_leeches": 0,
                    "msg": "",
                },
            ]
        return web.Response(text=json.dumps(rows), content_type="application/json")

    async def add_trackers_handler(self, request: web.Request) -> web.Response:
        form = await request.post()
        h = form.get("hash", "")
        urls = [u for u in form.get("urls", "").split("\n") if u]
        self.added_trackers.append((h, urls))
        return web.Response(text="Ok.")

    async def reannounce_handler(self, request: web.Request) -> web.Response:
        form = await request.post()
        self.reannounced.extend(h for h in form.get("hashes", "").split("|") if h)
        return web.Response(text="Ok.")

    async def transfer_handler(self, request: web.Request) -> web.Response:
        base = {
            "connection_status": "connected",
            "dht_nodes": 300,
            "dl_info_speed": 0,
            "up_info_speed": 0,
        }
        base.update(self.transfer)
        return web.Response(text=json.dumps(base), content_type="application/json")

    async def stop_handler(self, request: web.Request) -> web.Response:
        path = request.path.rsplit("/", 1)[-1]
        self.requests.append(("POST", "/torrents/" + path))
        g = self._guard(request)
        if g:
            return g
        form = await request.post()
        hashes = form.get("hashes", "").split("|")
        expect = self.spec()["stop"]
        alt = "start" if expect == "stop" else "resume"
        if path not in (expect, alt):
            return web.Response(status=404)
        for h in hashes:
            if h in self.torrents:
                if path == alt:
                    # start / resume：把状态从"已暂停"拉回下载中
                    t = self.torrents[h]
                    t.state = "downloading" if t.amount_left > 0 else "uploading"
                    self.started.append(h)
                else:
                    self.torrents[h].state = self._state_for_completed()
                    self.stopped.append(h)
        return web.Response(text="Ok.")

    async def files_handler(self, request: web.Request) -> web.Response:
        self.requests.append(("GET", "/torrents/files"))
        g = self._guard(request)
        if g:
            return g
        rows = self.files.get(request.query.get("hash", ""), [])
        return web.Response(text=json.dumps(rows), content_type="application/json")

    async def file_prio_handler(self, request: web.Request) -> web.Response:
        self.requests.append(("POST", "/torrents/filePrio"))
        g = self._guard(request)
        if g:
            return g
        form = await request.post()
        h = form.get("hash", "")
        ids = [i for i in form.get("id", "").split("|") if i]
        prio = int(form.get("priority", "1") or 1)
        self.priorities.append((h, ids, prio))
        return web.Response(text="Ok.")

    async def setlocation_handler(self, request: web.Request) -> web.Response:
        self.requests.append(("POST", "/torrents/setLocation"))
        g = self._guard(request)
        if g:
            return g
        form = await request.post()
        hashes = form.get("hashes", "").split("|")
        location = form.get("location", "")
        for h in hashes:
            if h in self.torrents:
                self.torrents[h].save_path = location
                self.relocated.append((h, location))
        return web.Response(text="Ok.")

    async def delete_handler(self, request: web.Request) -> web.Response:
        g = self._guard(request)
        if g:
            return g
        form = await request.post()
        hashes = form.get("hashes", "").split("|")
        delete_files = form.get("deleteFiles", "false").lower() == "true"
        for h in hashes:
            self.deleted.append((h, delete_files))
            self.torrents.pop(h, None)
        return web.Response(text="Ok.")

    async def preferences_handler(self, request: web.Request) -> web.Response:
        return web.Response(text=json.dumps(self.preferences), content_type="application/json")

    async def app(self) -> web.Application:
        a = web.Application()
        a.router.add_post("/api/v2/auth/login", self.login_handler)
        a.router.add_get("/api/v2/app/version", self.version_handler)
        a.router.add_get("/api/v2/app/webapiVersion", self.webapi_version_handler)
        a.router.add_get("/api/v2/app/preferences", self.preferences_handler)
        a.router.add_post("/api/v2/app/setPreferences", self.set_prefs_handler)
        a.router.add_post("/api/v2/torrents/add", self.add_handler)
        a.router.add_get("/api/v2/torrents/info", self.info_handler)
        a.router.add_post("/api/v2/torrents/pause", self.stop_handler)
        a.router.add_post("/api/v2/torrents/stop", self.stop_handler)
        a.router.add_post("/api/v2/torrents/resume", self.stop_handler)
        a.router.add_post("/api/v2/torrents/start", self.stop_handler)
        a.router.add_post("/api/v2/torrents/delete", self.delete_handler)
        a.router.add_post("/api/v2/torrents/setLocation", self.setlocation_handler)
        a.router.add_get("/api/v2/torrents/files", self.files_handler)
        a.router.add_post("/api/v2/torrents/filePrio", self.file_prio_handler)
        a.router.add_get("/api/v2/torrents/trackers", self.trackers_handler)
        a.router.add_post("/api/v2/torrents/addTrackers", self.add_trackers_handler)
        a.router.add_post("/api/v2/torrents/reannounce", self.reannounce_handler)
        a.router.add_get("/api/v2/transfer/info", self.transfer_handler)
        return a

    async def set_prefs_handler(self, request: web.Request) -> web.Response:
        form = await request.post()
        try:
            self.preferences.update(json.loads(form.get("json", "{}")))
        except Exception:
            return web.Response(status=400)
        return web.Response(text="Ok.")

    async def start(self) -> tuple[str, ServerHandle]:
        handle = ServerHandle(await self.app())
        url = await handle.start()
        return url, handle
