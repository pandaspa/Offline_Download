"""qBittorrent WebUI API 客户端（4.x / 5.x 双版本）。

关键实战结论（PLAN.md 4.2 / 附录 U1/U2）：
- qB 只监听 127.0.0.1，LocalHostAuth=false 时可不登录；但仍带 Referer 头
- 5.x 把 pause/resume 改名 stop/start，pausedUP 改名 stoppedUP → 启动时特性探测 + 调用失败回退
- 完成判定只依赖 progress/amount_left + state 集合，不依赖 is_completed/is_seeding（U2）
- 进度只拉 torrents/info 批量，不拉 torrents/files（大种子会撑爆内存）
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Iterable, Optional

import aiohttp

from . import util

LOG = logging.getLogger("offload.qb")

# 完成态：4.x 用 pausedUP，5.x 用 stoppedUP；uploading 系列表示已完成正在做种
COMPLETED_STATES = {
    "uploading",
    "stalledUP",
    "queuedUP",
    "forcedUP",
    "pausedUP",   # 4.x
    "stoppedUP",  # 5.x
    "checkingUP",
}
# 这些状态虽在 COMPLETED_STATES 里，但校验/搬移中，不能算"可以上传"
TRANSIENT_STATES = {"checkingUP", "checkingDL", "checkingResumeData", "moving"}
ERROR_STATES = {"error", "missingFiles"}
# 磁力元数据阶段：120s 没进展就止损
META_STATES = {"metaDL", "forcedMetaDL"}
# 排队/校验状态：这不是"卡住"，不能拿来做停滞判定（qB 队列满时任务会长期 queuedDL）
QUEUE_STATES = {"queuedDL", "queuedUP", "checkingDL", "checkingResumeData", "allocating"}

# tracker 状态码（/torrents/trackers 的 status 字段）
TRACKER_DISABLED = 0
TRACKER_NOT_CONTACTED = 1
TRACKER_WORKING = 2
TRACKER_UPDATING = 3
TRACKER_FAILING = 4

# 公共 tracker（提高冷门磁力命中率）；追加在磁力参数之后
#
# 两点经验：一是必须同时给 **HTTP(S)** 与 UDP 两种 —— 不少 VPS/机房里 UDP 出站
# 被限或被 QoS，只有 UDP tracker 时表现为 metaDL 卡死（明明站上有人在下的种子也 0 速度）；
# 二是列表里混有早已停运的地址（demonii 已关闭多年），它只会让每个种子多一条"不工作"
# 的噪音，且拖慢首次 announce。
PUBLIC_TRACKERS = [
    "udp://tracker.opentrackr.org:1337/announce",
    "https://tracker.opentrackr.org:443/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://tracker.openbittorrent.com:6969/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://tracker.moeking.me:6969/announce",
    "udp://opentracker.i2p.rocks:6969/announce",
    "https://tracker.tamersunion.org:443/announce",
    "udp://tracker.dler.org:6969/announce",
]


class QBError(RuntimeError):
    pass


class QBRejected(QBError):
    """qB 明确拒绝了请求（HTTP 200 + "Fails."）：重试没有意义。"""


@dataclass
class TorrentInfo:
    hash: str
    name: str
    state: str
    progress: float
    size: int
    amount_left: int
    dlspeed: int
    upspeed: int
    eta: int
    save_path: str
    content_path: str
    # ---- 做种/连通性字段（"这个种子有没有资源"靠这几个数判断）。
    # 都带默认值：老调用点仍可按位置参数构造。
    num_seeds: int = 0        # 当前连上的做种者
    num_complete: int = 0     # tracker 报告的做种者总数（0 = 全网没人做种）
    num_leechs: int = 0       # 当前连上的下载者
    num_incomplete: int = 0   # tracker 报告的下载者总数
    availability: float = 0.0  # 已可用的分片比例（>=1 表示能下完）
    added_on: int = 0
    category: str = ""        # 提交时带的分类（跨机器接管时按它挑"本项目的种子"）

    @classmethod
    def from_api(cls, d: dict[str, Any]) -> "TorrentInfo":
        return cls(
            hash=str(d.get("hash", "")),
            name=str(d.get("name", "")),
            state=str(d.get("state", "")),
            progress=float(d.get("progress", 0.0) or 0.0),
            size=int(d.get("size", 0) or d.get("total_size", 0) or 0),
            amount_left=int(d.get("amount_left", 0) or 0),
            dlspeed=int(d.get("dlspeed", 0) or 0),
            upspeed=int(d.get("upspeed", 0) or 0),
            eta=int(d.get("eta", 0) or 0),
            save_path=str(d.get("save_path", "")),
            content_path=str(d.get("content_path", "")),
            num_seeds=max(0, int(d.get("num_seeds", 0) or 0)),
            num_complete=max(0, int(d.get("num_complete", 0) or 0)),
            num_leechs=max(0, int(d.get("num_leechs", 0) or 0)),
            num_incomplete=max(0, int(d.get("num_incomplete", 0) or 0)),
            availability=max(0.0, float(d.get("availability", -1.0) or 0.0)),
            added_on=int(d.get("added_on", 0) or 0),
            category=str(d.get("category", "") or ""),
        )

    @property
    def done_bytes(self) -> int:
        return max(0, self.size - self.amount_left)

    @property
    def completed(self) -> bool:
        """完成判定（U2）：progress 达标 + 完成态，且不在校验/搬移中。"""
        return (
            self.progress >= 0.99999
            and self.amount_left <= 1
            and self.state in COMPLETED_STATES
            and self.state not in TRANSIENT_STATES
        )

    @property
    def meta_stalled(self) -> bool:
        return self.state in META_STATES

    @property
    def errored(self) -> bool:
        return self.state in ERROR_STATES

    @property
    def queued(self) -> bool:
        """在 qB 队列里排队（不是停滞，也不是无源）。"""
        return self.state in QUEUE_STATES


class QBittorrent:
    def __init__(
        self,
        url: str,
        username: str = "",
        password: str = "",
        *,
        timeout_sec: float = 15,
    ) -> None:
        self.url = url.rstrip("/")
        self.username = username
        self.password = password
        self.timeout = aiohttp.ClientTimeout(total=timeout_sec, connect=5)
        self._session: Optional[aiohttp.ClientSession] = None
        self._logged_in = False
        self.webapi_version = ""
        self.version = ""
        # 5.x 特性：stop 代替 pause
        self._stop_method = "stop"
        self._start_method = "start"
        self._paused_field = "stopped"
        self._detecting = False

    # ------------------------------------------------------------ lifecycle
    async def __aenter__(self) -> "QBittorrent":
        await self.open()
        return self

    async def __aexit__(self, *_exc) -> None:
        await self.close()

    async def open(self) -> None:
        if self._session and not self._session.closed:
            return
        self._session = aiohttp.ClientSession(timeout=self.timeout, cookie_jar=aiohttp.CookieJar(unsafe=True))
        await self.login()
        await self.detect_features()

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    # ------------------------------------------------------------ auth
    async def login(self) -> None:
        if self._session is None:
            raise QBError("qB 会话未打开")
        origin = self.url
        headers = {"Referer": origin + "/", "Origin": origin}
        data = {"username": self.username, "password": self.password}
        async with self._session.post(
            self.url + "/api/v2/auth/login", data=data, headers=headers
        ) as resp:
            text = (await resp.text()).strip()
        if text.lower() != "ok." and not self._logged_in:
            # LocalHostAuth=false 时，空凭据也可能返回 "Fails."
            if not self.username and not (self.password or ""):
                LOG.info("qB 未登录但本地免密可能生效，继续尝试 API")
            else:
                raise QBError(f"qB 登录失败：{text[:80]}")
        self._logged_in = True

    async def _ensure_login(self) -> None:
        if not self._logged_in:
            await self.login()
        if not self.version and not self._detecting:
            # 启动时 qB 还没起来（open() 登录失败但进程继续跑）：每次请求顺带补探测一次。
            # detect_features 内部会调 get_text → _ensure_login，靠 _detecting 防重入。
            await self.detect_features()

    async def detect_features(self) -> None:
        """探测 /app/version 与 /app/webapiVersion，决定 pause/stop 用哪套。"""
        if self._detecting:  # 防重入（get_text 会走 _ensure_login）
            return
        self._detecting = True
        try:
            try:
                self.version = (await self.get_text("/api/v2/app/version")).strip()
            except Exception as exc:
                LOG.warning("读取 qB 版本失败：%s", exc)
            try:
                self.webapi_version = (await self.get_text("/api/v2/app/webapiVersion")).strip()
            except Exception as exc:
                LOG.warning("读取 qB WebAPI 版本失败：%s", exc)
        finally:
            self._detecting = False
        # WebAPI 2.11.x 起（qB 5.0）pause 系列改名为 stop
        major_minor = _parse_version(self.webapi_version)
        if major_minor >= (2, 11):
            self._stop_method, self._paused_field = "stop", "stopped"
            self._start_method = "start"
        else:
            self._stop_method, self._paused_field = "pause", "paused"
            self._start_method = "resume"
        LOG.info(
            "qB 已连接：version=%s webapi=%s（控制用 %s）",
            self.version or "?",
            self.webapi_version or "?",
            self._stop_method,
        )

    # ------------------------------------------------------------ raw calls
    def _headers(self) -> dict[str, str]:
        return {"Referer": self.url + "/", "Origin": self.url}

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[dict[str, Any]] = None,
        data: Any = None,
        expect_json: bool = False,
    ) -> Any:
        if self._session is None or self._session.closed:
            raise QBError("qB 会话未打开")
        await self._ensure_login()
        for attempt in range(2):
            async with self._session.request(
                method,
                self.url + path,
                params=params,
                data=data,
                headers=self._headers(),
            ) as resp:
                if resp.status == 403 and attempt == 0:
                    # 会话失效 → 重登录一次
                    self._logged_in = False
                    await self.login()
                    continue
                body = await resp.read()
                if resp.status >= 400:
                    raise QBError(f"qB {method} {path} → HTTP {resp.status} {body[:200]!r}")
                if expect_json and body:
                    import json

                    try:
                        return json.loads(body)
                    except ValueError as exc:
                        raise QBError(f"qB 返回非 JSON：{body[:120]!r}") from exc
                return body.decode("utf-8", "replace")
        raise QBError(f"qB {method} {path} 鉴权失败")

    async def get_text(self, path: str) -> str:
        return await self.request("GET", path)

    async def get_json(self, path: str, params: Optional[dict[str, Any]] = None) -> Any:
        return await self.request("GET", path, params=params, expect_json=True)

    # ------------------------------------------------------------ torrents
    async def app_preferences(self) -> dict[str, Any]:
        return await self.get_json("/api/v2/app/preferences")

    async def set_preferences(self, prefs: dict[str, Any]) -> None:
        import json

        await self.request("POST", "/api/v2/app/setPreferences", data={"json": json.dumps(prefs)})

    async def add_magnet(
        self,
        magnet: str,
        *,
        save_path: str,
        category: str = "",
        root_folder: bool = True,
    ) -> None:
        """添加磁力。追加公共 tracker，总长控制在 8KB 内。

        root_folder=true 让 qB 在 savepath 下建以种子名命名的子目录，
        savepath 本身按任务给的独立目录（避免同名种子互相覆盖）。
        """
        urls = append_trackers(magnet, PUBLIC_TRACKERS)
        data: dict[str, Any] = {
            "urls": urls,
            "savepath": save_path,
            "root_folder": "true" if root_folder else "false",
        }
        if category:
            data["category"] = category
        await self._add(data)

    async def add_url(
        self,
        url: str,
        *,
        save_path: str,
        category: str = "",
        root_folder: bool = True,
    ) -> None:
        """http/ftp 直链（qB 的 torrents/add 对 URL 与磁力同构）。"""
        data: dict[str, Any] = {
            "urls": url,
            "savepath": save_path,
            "root_folder": "true" if root_folder else "false",
        }
        if category:
            data["category"] = category
        await self._add(data)

    async def _add(self, data: Any) -> None:
        """提交并检查 qB 的返回值：失败时 HTTP 仍是 200，body 为 "Fails."。"""
        body = await self.request("POST", "/api/v2/torrents/add", data=data)
        text = (body or "").strip().lower()
        if text.startswith("fail"):
            raise QBRejected("qB 拒绝添加（种子非法、已存在或空间不足）")
        if text and not text.startswith("ok"):
            LOG.debug("qB add 返回非预期内容：%r", text[:80])

    async def add_torrent_file(
        self,
        torrent_bytes: bytes,
        filename: str,
        *,
        save_path: str,
        category: str = "",
        root_folder: bool = True,
    ) -> None:
        form = aiohttp.FormData()
        form.add_field(
            "torrents",
            torrent_bytes,
            filename=filename or "upload.torrent",
            content_type="application/x-bittorrent",
        )
        form.add_field("savepath", save_path)
        form.add_field("root_folder", "true" if root_folder else "false")
        if category:
            form.add_field("category", category)
        await self._add(form)

    async def torrents_info(self, hashes: Iterable[str] | None = None) -> list[TorrentInfo]:
        params: dict[str, Any] = {}
        if hashes:
            params["hashes"] = "|".join(h for h in hashes if h)
            if not params["hashes"]:
                return []
        rows = await self.get_json("/api/v2/torrents/info", params=params)
        if not isinstance(rows, list):
            return []
        return [TorrentInfo.from_api(r) for r in rows if isinstance(r, dict)]

    async def torrent_state(self, qb_hash: str) -> Optional[TorrentInfo]:
        rows = await self.torrents_info([qb_hash])
        for r in rows:
            if r.hash.lower() == qb_hash.lower():
                return r
        return None

    async def stop(self, hashes: Iterable[str]) -> None:
        """4.x /pause，5.x /stop；对端不支持时自动回退一次。"""
        h = "|".join(hashes)
        if not h:
            return
        try:
            await self.request("POST", f"/api/v2/torrents/{self._stop_method}", data={"hashes": h})
        except QBError as exc:
            if "404" not in str(exc):
                raise
            alt = "pause" if self._stop_method == "stop" else "stop"
            await self.request("POST", f"/api/v2/torrents/{alt}", data={"hashes": h})
            self._stop_method = alt

    async def start(self, hashes: Iterable[str]) -> None:
        """4.x /resume，5.x /start；对端不支持时自动回退一次。"""
        h = "|".join(hashes)
        if not h:
            return
        try:
            await self.request("POST", f"/api/v2/torrents/{self._start_method}", data={"hashes": h})
        except QBError as exc:
            if "404" not in str(exc):
                raise
            alt = "resume" if self._start_method == "start" else "start"
            await self.request("POST", f"/api/v2/torrents/{alt}", data={"hashes": h})
            self._start_method = alt

    async def set_location(self, hashes: Iterable[str], location: str) -> None:
        """改变保存路径（qB 会把已有文件搬过去）。迁移/认领已有条目时用。"""
        h = "|".join(hashes)
        if not h:
            return
        await self.request(
            "POST",
            "/api/v2/torrents/setLocation",
            data={"hashes": h, "location": location},
        )

    async def delete(self, hashes: Iterable[str], *, delete_files: bool = True) -> None:
        h = "|".join(hashes)
        if not h:
            return
        await self.request(
            "POST",
            "/api/v2/torrents/delete",
            data={"hashes": h, "deleteFiles": "true" if delete_files else "false"},
        )

    async def files(self, qb_hash: str) -> list[dict[str, Any]]:
        """仅用于 doctor 或大种子检查；主流程不调用（U2/内存约束）。"""
        rows = await self.get_json("/api/v2/torrents/files", params={"hash": qb_hash})
        return rows if isinstance(rows, list) else []

    async def torrent_files(self, qb_hash: str) -> list[dict[str, Any]]:
        """种子文件清单（含每个文件的 progress / priority）。

        只在上传阶段调用一次（一次上传本来就要遍历文件），不放进 3s 轮询。
        `progress` 是该文件**已完成分片**的占比：0.98 说明还差最后几个分片，
        此刻文件不完整，不能当作"可以上传"。
        """
        return [r for r in await self.files(qb_hash) if isinstance(r, dict)]

    async def set_file_priority(
        self, qb_hash: str, file_ids: Iterable[int] | str, priority: int
    ) -> None:
        """改文件优先级：0 = 不下载，1 = 普通，7 = 最大。

        "只下前 N 个文件就收工"用 0 把后面的关掉：否则 qB 会继续下剩余分片，
        任务永远达不到完成，也就永远进不了上传。
        """
        ids = file_ids if isinstance(file_ids, str) else "|".join(str(i) for i in file_ids)
        if not ids:
            return
        await self.request(
            "POST",
            "/api/v2/torrents/filePrio",
            data={"hash": qb_hash, "id": ids, "priority": int(priority)},
        )

    async def trackers(self, qb_hash: str) -> list[dict[str, Any]]:
        """该种子的 tracker 状态（做种/下载者数、是否连不上）。

        返回项里除真实 tracker 外还有 qB 合成的 `** [DHT] **` / `** [PeX] **` /
        `** [LSD] **`，它们同样带 status，用来判断"元数据/Peer 发现通道是否可用"。
        """
        rows = await self.get_json("/api/v2/torrents/trackers", params={"hash": qb_hash})
        return rows if isinstance(rows, list) else []

    async def add_trackers(self, qb_hash: str, urls: Iterable[str]) -> None:
        """给已在 qB 里的种子补 tracker（重复的会被 qB 自己忽略）。"""
        text = "\n".join(u for u in urls if u)
        if not text:
            return
        await self.request(
            "POST", "/api/v2/torrents/addTrackers", data={"hash": qb_hash, "urls": text}
        )

    async def reannounce(self, hashes: Iterable[str]) -> None:
        h = "|".join(hashes)
        if not h:
            return
        await self.request("POST", "/api/v2/torrents/reannounce", data={"hashes": h})

    async def transfer_info(self) -> dict[str, Any]:
        """全局传输状态：连接状态（connected / firewalled / no DHT…）、速度、限速。"""
        info = await self.get_json("/api/v2/transfer/info")
        return info if isinstance(info, dict) else {}

    async def global_speed(self) -> tuple[int, int]:
        """(下载速度, 上传速度) 字节/秒。"""
        transfer = await self.transfer_info()
        try:
            return int(transfer.get("dl_info_speed", 0)), int(transfer.get("up_info_speed", 0))
        except Exception:
            return 0, 0

    # ------------------------------------------------------------ probe
    async def probe(self) -> dict[str, Any]:
        """doctor --probe：打印版本、WebAPI 版本与偏好键，用于定稿常量表。"""
        report: dict[str, Any] = {
            "version": self.version,
            "webapi_version": self.webapi_version,
            "control_method": self._stop_method,
        }
        try:
            prefs = await self.app_preferences()
            report["preferences_keys"] = sorted(prefs.keys())
            report["preferences_sample"] = {
                k: prefs.get(k)
                for k in (
                    "max_active_dl",
                    "max_active_downloads",
                    "max_active_torrents",
                    "disk_cache",
                    "save_path",
                    "listen_port",
                    "queueing_enabled",
                    "dht",
                    "pex",
                    "lsd",
                )
                if k in prefs
            }
        except Exception as exc:
            report["preferences_error"] = str(exc)
        try:
            rows = await self.torrents_info()
            report["torrent_count"] = len(rows)
            report["states_seen"] = sorted({r.state for r in rows})[:20]
        except Exception as exc:
            report["torrents_error"] = str(exc)
        return report


def _parse_version(text: str) -> tuple[int, ...]:
    parts: list[int] = []
    for seg in text.strip().lstrip("v").split("."):
        digits = "".join(ch for ch in seg if ch.isdigit())
        if not digits:
            break
        parts.append(int(digits))
    return tuple(parts)


def append_trackers(magnet: str, trackers: Iterable[str], *, max_len: int = 8192) -> str:
    """磁力追加 &tr=，去重且不超过 max_len（Telegram/URL 长度约束）。"""
    if not magnet.lower().startswith("magnet:?"):
        return magnet
    existing = set()
    for part in magnet[magnet.find("?"):].split("&"):
        if part.startswith("tr="):
            existing.add(part[3:])
    sep = "" if magnet.endswith("?") else "&"
    out = magnet
    for tr in trackers:
        from urllib.parse import quote, unquote

        enc = quote(tr, safe="")
        if unquote(enc) in existing:
            continue
        if len(out) + len(sep) + 3 + len(enc) > max_len:
            break
        out += sep + "tr=" + enc
        sep = "&"
    return out


def magnet_display_name(magnet: str) -> str:
    """从磁力取 dn= 作为任务名；取不到就用 btih 前 8 位。"""
    from urllib.parse import parse_qs, urlsplit

    try:
        qs = parse_qs(urlsplit(magnet).query)
    except Exception:
        qs = {}
    dn = (qs.get("dn") or [""])[0].strip()
    if dn:
        return dn
    xt = (qs.get("xt") or [""])[0]
    if "btih:" in xt.lower():
        return "magnet-" + xt.split("btih:", 1)[1][:8]
    return "magnet-untitled"


_B32_ALPHABET = set("abcdefghijklmnopqrstuvwxyz234567")


def torrent_infohash(raw: bytes) -> str:
    """从 .torrent 字节算出 infohash（info 字典的 SHA-1，40 位小写十六进制）。

    用途：qB 对同一份种子必然返回 "Fails."，而 .torrent 没有磁力那样的 btih 可查。
    有了 infohash，重复提交时能查回 qB 里已有条目并认领（或明确告诉用户"已在 #XXX"），
    而不是等 300s 宽限期后报一个看不懂的"提交失败"。

    只做最小 bencode 扫描（跳过值、取顶层 info 的原始字节），结构异常返回 ""，
    真正的种子合法性仍由 qB 负责。
    """
    if not raw or raw[:1] != b"d":
        return ""
    try:
        span = _bencode_top_dict_value(raw, b"info")
    except (ValueError, IndexError):
        return ""
    if span is None:
        return ""
    start, end = span
    import hashlib

    return hashlib.sha1(raw[start:end]).hexdigest()


def _bencode_skip(raw: bytes, i: int) -> int:
    """返回跳过 raw[i:] 处一个完整 bencode 值之后的索引。"""
    c = raw[i : i + 1]
    if c == b"i":
        end = raw.index(b"e", i)
        return end + 1
    if c in (b"l", b"d"):
        i += 1
        while raw[i : i + 1] != b"e":
            i = _bencode_skip(raw, i)
        return i + 1
    if c.isdigit():
        colon = raw.index(b":", i)
        length = int(raw[i:colon])
        return colon + 1 + length
    raise ValueError(f"非法 bencode 字节：{c!r}")


def _bencode_top_dict_value(raw: bytes, want: bytes) -> Optional[tuple[int, int]]:
    """取顶层字典里 want 键对应值的 (start, end) 字节区间。"""
    i = 1  # 跳过开头的 'd'
    while raw[i : i + 1] != b"e":
        colon = raw.index(b":", i)
        key_len = int(raw[i:colon])
        key = raw[colon + 1 : colon + 1 + key_len]
        start = colon + 1 + key_len
        end = _bencode_skip(raw, start)
        if key == want:
            return (start, end)
        i = end
    return None


def magnet_hash(magnet: str) -> str:
    """从磁力取 btih，统一成 40 位小写十六进制。

    磁力的 btih 有两种写法：40 位十六进制，或 32 位 base32（老链接/部分站点的
    导出常见）。qB 的 `torrents/info?hashes=` 只认十六进制；不归一化的话，
    base32 磁力永远匹配不上 qB 条目——认领重复提交、失败对账、hash 绑定全部失效，
    任务会一直挂在"下载中"且拿不到任何进度。
    """
    from urllib.parse import urlsplit

    try:
        qs = urlsplit(magnet).query
    except Exception:
        return ""
    value = ""
    for part in qs.split("&"):
        if part.lower().startswith("xt=urn:btih:"):
            value = part.split(":", 2)[2].split("&")[0].strip().lower()
            break
    if not value:
        return ""
    if len(value) == 32 and set(value) <= _B32_ALPHABET:
        try:
            import base64

            return base64.b32decode(value.upper()).hex()
        except Exception:
            return value
    return value


def safe_log_magnet(magnet: str) -> str:
    return util.redact(magnet)
