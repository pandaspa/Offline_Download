"""Bot 逻辑层（与 aiogram 解耦，便于测试）。

所有处理都是纯函数式：输入 (chat_id, text / callback_data) → 文本 + 按钮。
aiogram 适配器只负责收消息、调用 `BotApp.dispatch()` / `BotApp.callback()`。

交互全部走控制台按钮（`offload/ui.py`）；文本命令只保留"怎么进来"的入口：
/bind（绑定）、/menu（控制台，/panel /ui 是它的别名）、/start（同样进控制台）、
/help（帮助）。其余动作（取消/暂停/继续/重试/清理）都在面板里点按钮完成——
否则同一件事会有两条实现路径，状态机与文案两处维护必然发散。
"""

from __future__ import annotations

import hmac
import logging
import os
import re
import time
from pathlib import Path
from datetime import datetime, timezone
from typing import Any, Callable, Optional

from . import ui, util
from .config import Config
from .db import (
    CANCELED,
    DONE,
    DOWNLOADING,
    FAILED,
    KIND_MAGNET,
    KIND_TORRENT,
    KIND_URL,
    PENDING,
    TERMINAL_STATUSES,
    UPLOADING,
    DB,
    Task,
)
from .notify import HELP_TEXT, Notifier, split_text
from .qb import QBittorrent

LOG = logging.getLogger("offload.bot")

_BIND_RE = re.compile(r"^(?:/bind(?:@\w+)?)\s+(\S+)$", re.IGNORECASE)
_MAGNET_RE = re.compile(r"^magnet:\?[^\s\"'<>]+", re.IGNORECASE)
_URL_RE = re.compile(r"^(https?|ftp)://[^\s\"'<>]+", re.IGNORECASE)


def callback_chat_id(query: Any) -> int:
    """按钮鉴权用 chat id（与文本命令口径一致）：按钮在哪个会话里点就按哪个会话。

    私聊 chat.id == from_user.id；群聊里若按 from_user 鉴权，会出现"群里发
    命令可以、点按钮却未授权"的拧巴现象。inline 模式拿不到 message 时退回
    from_user（此时的回复也只发给这个人）。
    """
    msg = getattr(query, "message", None)
    chat = getattr(msg, "chat", None)
    if chat is not None and getattr(chat, "id", None) is not None:
        return chat.id
    user = getattr(query, "from_user", None)
    return user.id if user else 0
_NUMBER_RE = re.compile(r"^([0-9]{1,3})$")

UNAUTH_RATE_SEC = 60
CHOICE_TIMEOUT_SEC = 120  # "请输入序号" 的有效期
DELETE_CONFIRM_SEC = 60  # 删除本地文件/清理记录的二次确认有效期


class Reply(str):
    """回复文本 + 可选内联键盘。

    直接继承 `str`：所有旧的命令处理（`"已提交" in reply`、`== ""`、
    `split_text(reply)`）都不需要改，按钮只是额外挂在上面的属性。
    """

    keyboard: ui.Keyboard = []

    def __new__(cls, text: str = "", keyboard: Optional[ui.Keyboard] = None) -> "Reply":
        obj = super().__new__(cls, text)
        obj.keyboard = list(keyboard or [])
        return obj


def reply_of(screen: ui.Screen) -> Reply:
    return Reply(screen.text, screen.keyboard)


def torrent_file_name(file_name: str) -> str:
    r"""把客户端给的文档名规整成"纯文件名"。

    部分 Telegram 客户端上传时给的是 "C:\fakepath\xxx.torrent"；
    Linux 上 os.path.basename 不认反斜杠，会把整串当文件名写进 data_dir/torrents。
    """
    return os.path.basename((file_name or "").replace("\\", "/")) or "upload.torrent"


class BotApp:
    def __init__(
        self,
        cfg: Config,
        db: DB,
        qb: QBittorrent,
        notifier: Notifier,
        *,
        progress_getter: Optional[Callable[[], dict[str, tuple[int, int]]]] = None,
        health_getter: Optional[Callable[[str], Any]] = None,
        actions: Optional[Any] = None,
    ) -> None:
        self.cfg = cfg
        self.db = db
        self.qb = qb
        self.notifier = notifier
        self._progress_getter = progress_getter or (lambda: {})
        # worker 缓存的最近一次种子体检结论（task_id → HealthReport）；没有就是 None
        self._health_getter = health_getter or (lambda _tid: None)
        # 暂停/取消/继续的真实动作由 worker 提供（它才碰得到 qB 与后台上传任务）。
        # 不注入时（例如纯命令解析的单测）这些按钮只回一句"服务未就绪"。
        self._actions = actions
        self._unauth_last: dict[str, float] = {}
        # 交互式面板：chat_id → (动作, 序号列表, 截止时刻, 序号→短号)
        self._choice: dict[str, tuple[str, int, float, list[str]]] = {}

    # ------------------------------------------------------------ entry
    async def dispatch(self, chat_id: int | str, text: str, *, username: str = "") -> Optional[str]:
        """处理一条文本消息。返回要回复的文本（None 表示无需回复）。"""
        text = (text or "").strip()
        if not text:
            return None
        cid = str(chat_id)

        # ---- 绑定口令（未授权也能用）
        m = _BIND_RE.match(text)
        if m:
            return self._bind(cid, m.group(1))

        if not self.db.is_authorized(cid):
            return self._unauthorized(cid)

        # ---- 交互式面板：等待用户输入序号
        pending = self._choice.get(cid)
        if pending is not None:
            handled = await self._handle_choice(cid, text, pending)
            if handled is not None:
                return handled

        # ---- 控制台入口（只有这三个命令保留；其它动作全在按钮里）
        cmd = text.split()[0].lower().split("@")[0]
        if cmd in ("/start", "/menu", "/panel", "/ui"):
            return reply_of(ui.main_menu())
        if cmd == "/help":
            return HELP_TEXT
        if cmd == "/bind":
            return "已绑定。若想重新绑定，请发 /bind <口令>。"

        # ---- 提交磁力 / 直链
        if _MAGNET_RE.match(text):
            return self._submit(cid, text, kind=KIND_MAGNET)
        if _URL_RE.match(text):
            return self._submit(cid, text, kind=KIND_URL)
        # 相对 URL 有时只给名字，不猜；提示一下
        if text.startswith("/"):
            return "这个命令已经取消了。发 /menu 打开控制台，所有操作都在按钮里。"
        return (
            "看起来不是磁力链接。请直接发送以 magnet:?xt=urn:btih: 开头的磁力链接，"
            "或 .torrent 文件；发 /menu 打开控制台。"
        )

    # ------------------------------------------------------------ auth
    def _bind(self, chat_id: str, code: str) -> str:
        expect = self.cfg.telegram.bind_code
        if not expect:
            return "本机未配置绑定口令，请联系管理员。"
        if hmac.compare_digest(code.encode("utf-8"), expect.encode("utf-8")):
            self.db.add_chat(chat_id)
            LOG.info("聊天 %s 绑定成功", chat_id)
            return (
                "✅ 绑定成功。\n\n"
                "直接发磁力链接或 .torrent 文件即可开始下载。\n"
                "发 /menu 打开控制台，发 /help 查看说明。"
            )
        LOG.warning("聊天 %s 绑定口令错误", chat_id)
        return "口令不对。"

    def _unauthorized(self, chat_id: str) -> str:
        now = time.monotonic()
        last = self._unauth_last.get(chat_id)
        # 注意：monotonic 不是从 0 开始（等于开机时长），不能用 0.0 当"从未回复"
        if last is not None and now - last < UNAUTH_RATE_SEC:
            return ""  # 静默（限速）
        if len(self._unauth_last) >= 1000:
            # 未授权消息可能来自任意 chat：只保留最近一批，防止长期运行时字典无限增长
            self._unauth_last.clear()
        self._unauth_last[chat_id] = now
        return "未授权。请发送 /bind <口令> 完成绑定。"

    # ------------------------------------------------------------ submit
    def submit_magnet(self, chat_id: str, text: str) -> str:
        return self._submit(chat_id, text, kind=KIND_MAGNET)

    def submit_torrent_file(self, chat_id: str, torrent_path: str, name: str = "") -> str:
        """把已落盘的 .torrent 文件登记成任务（source = 文件绝对路径）。"""
        if not self.db.is_authorized(chat_id):
            return self._unauthorized(chat_id)
        guard = self._disk_guard()
        if guard:
            util.remove_torrent_source(torrent_path, self.cfg.daemon.data_dir)
            return guard
        if self.db.active_count() >= self.cfg.policy.max_active_downloads * 4:
            util.remove_torrent_source(torrent_path, self.cfg.daemon.data_dir)
            return f"活动任务太多（{self.db.active_count()} 个），请先等任务完成或取消一些。"
        task = self.db.create_task(
            chat_id=chat_id, kind=KIND_TORRENT, source=torrent_path, name=name or ""
        )
        LOG.info("新任务 %s（种子文件）已创建：%s", task.code, torrent_path)
        return f"已提交种子文件：#{task.code} {name or ''}\n排队中，稍后开始下载。".strip()

    def receive_torrent(self, chat_id: str, raw: bytes, file_name: str) -> str:
        """接收 .torrent 字节流：校验 → 落盘 → 登记任务。返回给用户的回复文本。

        （把落盘/校验放在纯逻辑层，aiogram 适配器只负责下载文件本身，便于测试）
        """
        if not self.db.is_authorized(chat_id):
            return self._unauthorized(chat_id)
        safe_name = torrent_file_name(file_name)
        if not is_torrent_bytes(raw):
            return "这个文件看起来不是有效的 .torrent 种子。"
        torrent_dir = os.path.join(self.cfg.daemon.data_dir, "torrents")
        os.makedirs(torrent_dir, exist_ok=True)
        import secrets

        path = os.path.join(torrent_dir, f"{secrets.token_hex(8)}_{safe_name}")
        try:
            with open(path, "wb") as fh:
                fh.write(raw)
        except OSError as exc:
            LOG.error("写入种子文件失败：%s", util.redact(str(exc)))
            return f"保存种子文件失败：{util.redact(str(exc))}"
        display = safe_name
        if display.lower().endswith(".torrent"):
            display = display[: -len(".torrent")]
        return self.submit_torrent_file(chat_id, path, name=display)

    def _disk_guard(self) -> str:
        free_mb = util.free_disk_mb(self.cfg.qbittorrent.save_path)
        if free_mb is not None and free_mb < self.cfg.policy.min_free_disk_mb:
            return (
                f"磁盘剩余 {util.fmt_bytes(free_mb * 1024 * 1024)}，"
                f"低于下限 {self.cfg.policy.min_free_disk_mb}MB，暂不接收新任务。\n"
                "（把已有任务传完即可，或到配置里调小 min_free_disk_mb）"
            )
        return ""

    def _submit(self, chat_id: str, text: str, *, kind: str = KIND_MAGNET) -> str:
        guard = self._disk_guard()
        if guard:
            return guard
        if self.db.active_count() >= self.cfg.policy.max_active_downloads * 4:
            return (
                f"活动任务太多（{self.db.active_count()} 个），请先等任务完成或取消一些。"
            )
        # 链接去重：同一活动链接不重复提交
        for t in self.db.list_active():
            if t.source.strip() == text:
                return f"该链接已在队列中：#{t.code} {t.name}"
        name = ""
        if kind == KIND_MAGNET:
            from .qb import magnet_display_name

            name = magnet_display_name(text)
        else:
            # http/ftp 直链：用 URL 末段做显示名（去掉查询串）
            tail = text.split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1]
            name = tail[:120]
        task = self.db.create_task(chat_id=chat_id, kind=kind, source=text, name=name)
        LOG.info("新任务 %s 已创建（%s）", task.code, name or "未命名")
        return f"已提交：#{task.code} {name or ''}\n排队中，稍后开始下载。".strip()

    # ------------------------------------------------------------ commands
    def _progress_map(self) -> dict[str, tuple[int, int]]:
        try:
            return dict(self._progress_getter())
        except Exception:
            return {}

    # ------------------------------------------------------------ 交互式面板
    async def callback(self, chat_id: int | str, data: str) -> Optional[Reply]:
        """处理内联按钮回调。返回要编辑到原消息上的文本（+新的按钮）。"""
        cid = str(chat_id)
        if not self.db.is_authorized(cid):
            return Reply("未授权。请发送 /bind <口令> 完成绑定。")
        action, args = ui.parse_callback(data)
        if action == "st":
            return await self._cmd_status()
        if action == "dl":
            return await self._cmd_downloads()
        if action == "up":
            return self._cmd_uploads()
        if action == "th":
            return await self._cmd_torrents()
        if action.startswith("dl.") or action.startswith("up."):
            return await self._panel_action(cid, action, args)
        return reply_of(ui.main_menu())

    async def _panel_action(self, cid: str, action: str, args: list[str]) -> Reply:
        side, verb = action.split(".", 1)
        if verb == "ask":
            return self._ask_number(cid, side, (args[0] if args else "").lower())
        code = (args[0] if args else "").upper()
        task = self.db.get_task_by_code(code)
        if task is None:
            return Reply(f"找不到任务 #{code}（列表可能已刷新，请返回重开）。")
        if verb == "c" and side == "dl":
            return await self._confirm_cancel_download(task)
        if verb == "c" and side == "up":
            return await self._confirm_cancel_upload(task)
        if verb == "c2":
            tail = (args[1] if len(args) > 1 else "").lower()
            if tail == "del":
                # 旧消息残留的 dl:c2:<code>:del：删除不可恢复，必须走二次确认，
                # 不能让老按钮绕过 d2/c3 直接删盘
                return await self._confirm_delete(task)
            # 未知/缺失尾参一律按"保留文件"处理（安全默认）：现役按钮只发 :keep，
            # 走到这里的裸/畸形回调宁可少删，绝不能误删盘
            return await self._apply_cancel(task, side=side, keep=True)
        if verb == "d2":
            return await self._confirm_delete(task)
        if verb == "c3":
            return await self._apply_delete(task)
        if verb == "t":
            return await self._confirm_retry(task)
        if verb == "t2":
            return await self._apply_retry(task)
        if verb == "p":
            return await self._apply_pause(task, side=side)
        if verb == "r":
            return await self._apply_resume(task, side=side)
        return reply_of(ui.main_menu())

    def _ask_number(self, cid: str, side: str, verb: str) -> Reply:
        """序号一律沿用**列表里显示的那个编号**：用户是看着屏幕输数字的，
        换成另一套编号（例如只给 failed 任务重新编号）会让"第 2 个"指到别的任务。
        所以"重试"也提示 1~N，只是会额外标出哪几个序号真的可重试。
        """
        codes = self._download_codes() if side == "dl" else self._upload_codes()
        label = {"c": "取消", "p": "暂停", "r": "继续", "t": "重试"}.get(verb, verb)
        retryable: set[str] = set()
        if verb == "t":
            retryable = set(self._retry_codes())
            if not retryable:
                return Reply(
                    "当前没有可重试的失败任务（失败且本地还有文件的才会出现）。",
                    ui.download_actions(),
                )
        if not codes:
            return Reply(
                f"当前没有可{label}的任务。",
                ui.download_actions() if side == "dl" else ui.upload_actions(),
            )
        self._choice[cid] = (
            f"{side}.{verb}", len(codes), time.monotonic() + CHOICE_TIMEOUT_SEC, codes
        )
        if len(self._choice) > 1000:
            # 只保留还没过期的（长期运行不随会话数无限增长）
            now = time.monotonic()
            for key in [k for k, v in self._choice.items() if v[2] < now]:
                self._choice.pop(key, None)
        hint = ""
        if verb == "t":
            nums = [str(i) for i, code in enumerate(codes, start=1) if code in retryable]
            hint = "\n可重试的是第 " + "、".join(nums) + " 个（其余任务没有可重试的失败文件）。"
        return reply_of(ui.ask_number(side, label, len(codes), hint=hint))

    async def _handle_choice(
        self, cid: str, text: str, pending: tuple[str, int, float, list[str]]
    ) -> Optional[Reply]:
        """等待序号的会话：能识别成序号就执行，否则返回 None 走正常命令解析。"""
        action, count, deadline, codes = pending
        expired = time.monotonic() > deadline
        is_cmd_like = text.startswith("/") or _MAGNET_RE.match(text) or _URL_RE.match(text)
        if expired and not is_cmd_like:
            self._choice.pop(cid, None)
            return Reply("操作已超时，请重新打开面板。")
        m = _NUMBER_RE.match(text.strip())
        if not m:
            if is_cmd_like:
                # 用户改发命令/新任务（或会话已超时）：放弃这次输入，按正常流程处理，
                # 不能让"操作已超时"把 /menu、磁力链接一并吞掉
                self._choice.pop(cid, None)
                return None
            return Reply(f"请输入 1 ~ {count} 之间的序号，或点返回。")
        n = int(m.group(1))
        if not 1 <= n <= count:
            return Reply(f"序号超出范围（1 ~ {count}）。")
        self._choice.pop(cid, None)
        code = codes[n - 1]
        task = self.db.get_task_by_code(code)
        if task is None:
            return Reply(f"找不到任务 #{code}（列表可能已刷新）。")
        side, verb = action.split(".", 1)
        if verb == "c" and side == "dl":
            return await self._confirm_cancel_download(task)
        if verb == "c" and side == "up":
            return await self._confirm_cancel_upload(task)
        if verb == "t":
            if not self._has_local_files(task) and task.status == FAILED \
                    and task.kind == KIND_TORRENT and not os.path.isfile(task.source):
                return Reply(f"#{task.code} 当前不可重试（本地无文件且种子副本已丢失）。")
            return await self._confirm_retry(task)
        if verb == "p":
            return await self._apply_pause(task, side=side)
        return await self._apply_resume(task, side=side)

    def _download_codes(self) -> list[str]:
        """下载列表顺序即序号。

        包含 **失败但本地还有文件**（❌，可重试/删除）与 **取消但本地还留了
        文件**（🚫，只能删除）的任务：旧命令取消后，这是唯一能看到并清理
        它们的地方，否则本地文件就成了面板够不着的死端。
        """
        tasks = self.db.list_tasks(statuses=(PENDING, DOWNLOADING), limit=0, newest_first=False)
        failed = [
            t
            for t in self.db.list_tasks(statuses=(FAILED,), limit=0, newest_first=True)
            if t.dir and Path(t.dir).is_dir()
        ]
        canceled = [
            t
            for t in self.db.list_tasks(statuses=(CANCELED,), limit=0, newest_first=True)
            if t.dir and Path(t.dir).is_dir()
        ]
        return [t.code for t in tasks] + [t.code for t in failed] + [t.code for t in canceled]

    def _retry_codes(self) -> list[str]:
        return [
            t.code
            for t in self.db.list_tasks(statuses=(FAILED,), limit=0, newest_first=True)
            if t.dir and Path(t.dir).is_dir()
        ]

    def _upload_codes(self) -> list[str]:
        tasks = self.db.list_tasks(statuses=(UPLOADING,), limit=0, newest_first=False)
        return [t.code for t in tasks]

    async def _cmd_status(self) -> Reply:
        disk = util.disk_usage_mb(self.cfg.qbittorrent.save_path)
        counts = self.db.count_by_status()
        today_start = _today_start_ts(self.cfg.ui.display_tz)
        done_today = sum(
            1
            for t in self.db.list_tasks(limit=0)
            if t.status == DONE and (t.finished_at or 0) >= today_start
        )
        dl = up = 0
        conn, dht = "", 0
        try:
            transfer = await self.qb.transfer_info()
            dl = int(transfer.get("dl_info_speed", 0) or 0)
            up = int(transfer.get("up_info_speed", 0) or 0)
            conn = str(transfer.get("connection_status", "") or "")
            dht = int(transfer.get("dht_nodes", 0) or 0)
        except Exception as exc:
            LOG.debug("读取 qB 传输状态失败（面板降级）：%s", util.redact(str(exc)))
        return reply_of(
            ui.status_screen(
                disk=disk,
                save_path=self.cfg.qbittorrent.save_path,
                downloading=counts.get(DOWNLOADING, 0),
                uploading=counts.get(UPLOADING, 0),
                pending=counts.get(PENDING, 0),
                done_today=done_today,
                dl_speed=dl,
                up_speed=up,
                connection=conn,
                dht_nodes=dht,
                min_free_mb=self.cfg.policy.min_free_disk_mb,
            )
        )

    async def _cmd_downloads(self) -> Reply:
        now = int(time.time())
        rows: list[ui.DownloadRow] = []
        for n, code in enumerate(self._download_codes(), start=1):
            task = self.db.get_task_by_code(code)
            if task is None:
                continue
            row = ui.DownloadRow(
                number=n,
                code=task.code,
                name=task.name,
                total_bytes=task.total_bytes,
                paused=bool(task.paused),
                pending=task.status == PENDING,
                failed=task.status == FAILED,
                canceled=task.status == CANCELED,
                error=task.error if task.status in (FAILED, CANCELED) else "",
                elapsed=max(0, now - task.started_at) if task.started_at else 0,
            )
            if (row.failed or row.canceled) and task.dir:
                # 失败/取消任务的本地残留：告诉用户还占着多少磁盘
                try:
                    row.done_bytes = sum(
                        sz for _a, _r, sz in util.walk_files(task.dir)
                    )
                except Exception:
                    row.done_bytes = 0
            elif not row.pending and not row.canceled and task.qb_hash:
                # 实时进度：按 hash 现查（列表最多十来个任务，代价可忽略）。
                # qB 抖动时降级成"只知道总量"，不让整页失败。
                try:
                    info = await self.qb.torrent_state(task.qb_hash)
                except Exception as exc:
                    LOG.debug("读取 %s 进度失败（面板降级）：%s", task.code, util.redact(str(exc)))
                    info = None
                if info is not None:
                    row.state = info.state
                    row.total_bytes = info.size or row.total_bytes
                    row.done_bytes = max(0, info.size - info.amount_left) if info.size else 0
                    row.speed = 0 if row.paused else info.dlspeed
                    row.eta = info.eta
                    if info.completed:
                        row.done_bytes = row.total_bytes
            rows.append(row)
        return reply_of(ui.downloads_screen(rows))

    async def _cmd_torrents(self) -> Reply:
        """种子状态：每个正在下载的种子有没有做种者、卡在哪一步。

        数据来自 `torrent_check.check()`（只读本机 qB，不访问外部站点——
        磁力可能带私站 passkey）。用 worker 缓存的结论做兜底：
        qB 抖动时至少还能显示"上一次体检是什么时候判的"。
        """
        from .torrent_check import check as check_health

        rows: list[ui.TorrentRow] = []
        transfer: Optional[dict] = None
        try:
            transfer = await self.qb.transfer_info()
        except Exception as exc:
            LOG.debug("读取 qB 传输状态失败（种子状态降级）：%s", util.redact(str(exc)))
        for n, task in enumerate(
            self.db.list_tasks(statuses=(DOWNLOADING,), limit=0, newest_first=False), start=1
        ):
            qb_hash = task.qb_hash
            if not qb_hash and task.kind == KIND_MAGNET:
                from .qb import magnet_hash

                qb_hash = magnet_hash(task.source)
            row = ui.TorrentRow(number=n, code=task.code, name=task.name, total_bytes=task.total_bytes)
            if not qb_hash:
                row.note = "还没有绑定 qB 条目（刚提交的话等几秒再刷新）"
                rows.append(row)
                continue
            try:
                report = await check_health(self.qb, qb_hash, transfer=transfer)
            except Exception as exc:
                report = None
                cached = self._health_getter(task.id)
                row.note = f"读取 qB 失败：{util.redact(str(exc))}"
                if cached is not None:
                    report = cached
            if report is None:
                rows.append(row)
                continue
            if not report.state and report.verdict == "missing":
                row.note = report.advice() or "qB 里找不到这个条目"
                rows.append(row)
                continue
            row.qb_state = report.state
            row.done_bytes = report.done_bytes
            row.total_bytes = report.totals or row.total_bytes
            row.speed = report.dlspeed
            row.seeds_reported = report.seeds_reported
            row.seeds_connected = report.seeds_connected
            row.leechers = report.leechers
            row.availability = report.availability
            row.verdict_title = report.title
            row.trackers_ok = report.trackers_ok
            row.trackers_total = len(report.trackers_real)
            row.firewalled = report.firewalled
            row.advice = report.advice()
            if report.notes:
                row.note = "· " + "；".join(report.notes[:2])
            rows.append(row)
        return reply_of(ui.torrents_screen(rows))

    def _cmd_uploads(self) -> Reply:
        return reply_of(ui.uploads_screen(self._upload_rows()))

    def _upload_rows(self) -> list[ui.UploadRow]:
        now = int(time.time())
        stats = self._upload_stats()
        live = self._upload_live_ids()
        out: list[ui.UploadRow] = []
        for n, task in enumerate(
            self.db.list_tasks(statuses=(UPLOADING,), limit=0, newest_first=False), start=1
        ):
            done, total, speed = stats.get(task.id, (0, 0, 0))
            if not total:
                done, total = self._progress_map().get(task.id, (done, total))
            if not total:
                rows = self.db.list_files(task.id)
                total = sum(r.size for r in rows)
                done = sum(r.size for r in rows if r.uploaded or r.skipped)
            out.append(
                ui.UploadRow(
                    number=n,
                    code=task.code,
                    name=task.name,
                    done_bytes=done,
                    total_bytes=total,
                    speed=0 if task.paused else speed,
                    elapsed=max(0, now - task.upload_started_at) if task.upload_started_at else 0,
                    paused=bool(task.paused),
                    # 没在跑也没暂停 → 被并发上限挡着，在排队
                    queued=not task.paused and task.id not in live,
                )
            )
        return out

    def _upload_live_ids(self) -> set[str]:
        """正在跑上传的任务 id（由 worker 注入；没有就是空集）。"""
        getter = getattr(self._actions, "upload_live_ids", None)
        if callable(getter):
            try:
                return set(getter())
            except Exception:
                return set()
        return set()

    def _upload_stats(self) -> dict[str, tuple[int, int, int]]:
        """task_id → (已传字节, 总字节, 速度)。worker 提供；缺失时退回 DB 里的计数。"""
        getter = getattr(self._actions, "upload_stats", None)
        if callable(getter):
            try:
                return dict(getter())
            except Exception:
                return {}
        return {}

    async def _confirm_cancel_download(self, task: Task) -> Reply:
        now = int(time.time())
        row = ui.DownloadRow(
            number=0,
            code=task.code,
            name=task.name,
            total_bytes=task.total_bytes,
            elapsed=max(0, now - task.started_at) if task.started_at else 0,
            paused=bool(task.paused),
        )
        if task.status in TERMINAL_STATUSES:
            # 终态任务没有"取消"可做（worker 会直接拒绝），本地残留只能删除：
            # 不给💾按钮（别让用户白点一道再吃"已是结束状态"），也不再问 qB
            # ——条目多半已删，本地扫一遍就是真实占用
            if task.dir:
                try:
                    row.done_bytes = sum(sz for _a, _r, sz in util.walk_files(task.dir))
                except Exception:
                    row.done_bytes = 0
            return reply_of(
                ui.cancel_download_confirm(row, has_files=False, upload_enabled=False, terminal=True)
            )
        if task.qb_hash:
            try:
                info = await self.qb.torrent_state(task.qb_hash)
            except Exception:
                info = None
            if info is not None:
                row.total_bytes = info.size or row.total_bytes
                row.done_bytes = max(0, info.size - info.amount_left) if info.size else 0
        return reply_of(
            ui.cancel_download_confirm(
                row,
                has_files=await self._has_complete_files(task),
                upload_enabled=self.cfg.policy.upload_enabled,
            )
        )

    async def _has_complete_files(self, task: Task) -> bool:
        """本地是否已有**完整**文件（决定"保存已下载内容"能不能传得上去）。

        qB 的文件清单最准：每个文件带 progress（已完成分片占比）。不完整的文件
        既可能还叫原名（qB 默认不预分配就不加 `.!qB` 后缀），也可能半截，
        所以不能用"本地扫描到文件"当判据——那会把 99% 的半成品当完整文件上传。
        qB 读不到时才退回扫描（`.part`/`.!qB` 会被跳过）。
        """
        if task.qb_hash:
            try:
                rows = await self.qb.torrent_files(task.qb_hash)
            except Exception as exc:
                LOG.debug("读取 %s 文件清单失败（退回本地扫描）：%s", task.code, util.redact(str(exc)))
                rows = []
            for row in rows:
                try:
                    if float(row.get("progress", 0.0) or 0.0) >= 0.9999:
                        return True
                except (TypeError, ValueError):
                    continue
            if rows:
                return False
        if not task.dir:
            return False
        try:
            return bool(util.walk_files(task.dir))
        except Exception:
            return False

    async def _confirm_cancel_upload(self, task: Task) -> Reply:
        rows = self._upload_rows()
        row = next((r for r in rows if r.code == task.code), None)
        if row is None:
            row = ui.UploadRow(
                number=0,
                code=task.code,
                name=task.name,
                total_bytes=task.total_bytes,
                elapsed=max(0, int(time.time()) - task.upload_started_at)
                if task.upload_started_at
                else 0,
            )
        return reply_of(ui.cancel_upload_confirm(row))

    async def _apply_pause(self, task: Task, *, side: str) -> Reply:
        if self._actions is None:
            return Reply("暂停需要服务在运行（当前是离线命令模式）。")
        try:
            _ok, msg = await self._actions.pause_task(task)
        except Exception as exc:
            LOG.exception("暂停 %s 失败", task.code)
            return Reply(f"暂停失败：{util.redact(str(exc))}")
        return await self._after_action(msg, side)

    async def _apply_resume(self, task: Task, *, side: str) -> Reply:
        if self._actions is None:
            return Reply("继续需要服务在运行（当前是离线命令模式）。")
        try:
            _ok, msg = await self._actions.resume_task(task)
        except Exception as exc:
            LOG.exception("继续 %s 失败", task.code)
            return Reply(f"继续失败：{util.redact(str(exc))}")
        return await self._after_action(msg, side)

    async def _apply_cancel(self, task: Task, *, side: str, keep: bool) -> Reply:
        if self._actions is None:
            return Reply("取消需要服务在运行（当前是离线命令模式）。")
        try:
            _ok, msg = await self._actions.cancel_task(task, keep_files=keep)
        except Exception as exc:
            LOG.exception("取消 %s 失败", task.code)
            return Reply(f"取消失败：{util.redact(str(exc))}")
        return await self._after_action(msg, side)

    async def _apply_delete(self, task: Task) -> Reply:
        """删除本地文件（qB 条目一起删）：面板"取消 → 删除"的第二道确认。

        keep_files=False 的取消路径会删 qB 条目 + `downloads/<短号>`；
        但失败任务的记录还在（qB 条目可能已没了），这里要能单独清掉残留目录。
        """
        if self._actions is not None and task.status not in TERMINAL_STATUSES:
            return await self._apply_cancel(task, side="dl", keep=False)
        # 终态任务（多半是 failed 且本地有文件）：只清本地目录，记录留着（重试还能用）
        if not task.dir:
            return Reply(f"#{task.code} 没有本地目录记录。")
        try:
            util.safe_rmtree(self.cfg.qbittorrent.save_path, task.dir)
        except Exception as exc:
            LOG.warning("删除 %s 本地文件失败：%s", task.code, util.redact(str(exc)))
            return Reply(f"删除失败：{util.redact(str(exc))}（看日志，多半是目录权限问题）")
        if task.qb_hash:
            try:
                await self.qb.delete([task.qb_hash], delete_files=False)
            except Exception as exc:
                LOG.debug("删除 %s 的 qB 条目失败（忽略）：%s", task.code, util.redact(str(exc)))
        LOG.info("任务 %s 本地文件已删除（记录保留）", task.code)
        return await self._after_action(
            f"已删除 #{task.code} 的本地文件（任务记录保留，之后仍可重试）。", "dl"
        )

    async def _confirm_retry(self, task: Task) -> Reply:
        if task.status != FAILED:
            return Reply(f"#{task.code} 当前是 {task.status}，不需要重试。")
        if not self.cfg.policy.upload_enabled:
            return Reply(
                f"当前已关闭上传（policy.upload_enabled=false），#{task.code} 无需重传。\n"
                "本地文件保留在：{dir}".format(dir=task.dir or "—")
            )
        row = ui.DownloadRow(number=0, code=task.code, name=task.name)
        # 判据要与 _apply_retry 完全一致，否则"确认页说重传、实际却重下"
        upload = self._has_local_files(task) and bool(task.upload_started_at)
        return reply_of(ui.ask_retry_confirm(row, upload=upload))

    async def _confirm_delete(self, task: Task) -> Reply:
        local_bytes = 0
        if task.dir:
            try:
                local_bytes = sum(sz for _a, _r, sz in util.walk_files(task.dir))
            except Exception:
                local_bytes = 0
        row = ui.DownloadRow(
            number=0,
            code=task.code,
            name=task.name,
            failed=task.status == FAILED,
        )
        return reply_of(
            ui.delete_confirm(
                row, local_bytes=local_bytes, has_qb=bool(task.qb_hash)
                and task.status not in TERMINAL_STATUSES,
            )
        )

    def _has_local_files(self, task: Task) -> bool:
        if not task.dir or not os.path.isdir(task.dir):
            return False
        try:
            return bool(util.walk_files(task.dir))
        except Exception:
            return False

    async def _apply_retry(self, task: Task) -> Reply:
        if task.status != FAILED:
            return Reply(f"#{task.code} 当前是 {task.status}，不需要重试。")
        if not self.cfg.policy.upload_enabled:
            return Reply(f"当前已关闭上传，#{task.code} 无需重传。")
        if self._has_local_files(task) and task.upload_started_at:
            self.db.set_status(task.id, UPLOADING, error="", clear_paused=True)
            LOG.info("任务 %s 手动重试上传", task.code)
            return await self._after_action(
                f"已重新排队上传 #{task.code}（远端已传的文件会自动跳过）。", "dl"
            )
        # 没有本地文件或还没走到上传：重新排队下载（qB 里已有条目会被认领）
        if task.kind == KIND_TORRENT and not os.path.isfile(task.source):
            return Reply(f"#{task.code} 的种子文件已不存在，请重新发送 .torrent 文件。")
        # 重下会重新走完整下载流程，旧的部分上传清单必须作废（同 _redownload）
        self.db.delete_runtime(f"upload_only:{task.id}")
        self.db.update_task(task.id, qb_hash="", dir="")
        self.db.set_status(task.id, PENDING, error="", clear_paused=True)
        LOG.info("任务 %s 手动重试下载", task.code)
        return await self._after_action(
            f"已重新排队下载 #{task.code}（qB 里已有该种子时会直接接着跑）。", "dl"
        )

    async def _after_action(self, msg: str, side: str) -> Reply:
        """动作结果 + 刷新后的列表：点完按钮立刻看到新状态，不必再点一次。"""
        fresh = await self._cmd_downloads() if side == "dl" else self._cmd_uploads()
        return Reply(msg + "\n\n" + str(fresh), fresh.keyboard)

# ---------------------------------------------------------------- helpers


def _fmt_local(ts: int, tz_name: str) -> str:
    if not ts:
        return "—"
    try:
        from zoneinfo import ZoneInfo

        dt = datetime.fromtimestamp(ts, ZoneInfo(tz_name))
    except Exception:
        dt = datetime.fromtimestamp(ts, timezone.utc)
    return dt.strftime("%m-%d %H:%M")


def _today_start_ts(tz_name: str) -> int:
    try:
        from zoneinfo import ZoneInfo

        now = datetime.now(ZoneInfo(tz_name))
    except Exception:
        now = datetime.now(timezone.utc)
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return int(start.timestamp())


def is_torrent_bytes(raw: bytes) -> bool:
    """粗检 bencode：合法 .torrent 一定以 'd' 开头并以 'e' 结尾，且含 announce/info 之类键。

    （只做"明显不是种子"的过滤，真正的校验交给 qB）
    """
    if len(raw) < 64 or len(raw) > 64 * 1024 * 1024:
        return False
    head, tail = raw[:1], raw[-1:]
    if head != b"d" or tail != b"e":
        return False
    sample = raw[:4096]
    return b"announce" in sample or b"info" in sample or b"4:info" in raw[-8192:]


def torrent_bytes_from(raw: Any) -> bytes:
    """`Bot.download_file` 的返回类型随 aiogram 版本变：3.x 无 destination 时返回
    io.BytesIO（大版本内改过），更早的实现直接给 bytes。这里统一成 bytes。
    不处理的话 receive_torrent 会在 is_torrent_bytes 里对 BytesIO 做切片 → TypeError。
    """
    if raw is None:
        return b""
    if isinstance(raw, (bytes, bytearray)):
        return bytes(raw)
    data = getattr(raw, "getvalue", None)
    if callable(data):
        try:
            return bytes(data())
        except Exception:  # pragma: no cover
            return b""
    data = getattr(raw, "read", None)
    if callable(data):
        try:
            return bytes(data())
        except Exception:  # pragma: no cover
            return b""
    return b""


class AlreadyPolling(RuntimeError):
    """另一个进程/另一台机器正在用同一个 bot token 长轮询（Telegram 409）。

    两台 VPS 共用一个 token 时这是最直接的证据：getUpdates 只允许一个消费者。
    """


class _ConflictWatcher(logging.Handler):
    """把 aiogram 吞掉的 409 捞出来。

    aiogram 的 `_listen_updates` 对 getUpdates 的任何异常都只是记日志 + 退避重试，
    永远不会往上抛。两台机器共用一个 token 时，日志里会无限循环
    "Failed to fetch updates - TelegramConflictError"——服务看起来 active，
    但两边都在抢更新，磁力可能被任意一台吃掉。

    这里挂一个 ERROR 级 log handler：连续看到 ConflictError 就触发 `on_conflict`
    （由 `__main__` 接到"本机退出"）。
    """

    def __init__(self, on_conflict: Callable[[], None], threshold: int = 2) -> None:
        super().__init__(level=logging.ERROR)
        self._on_conflict = on_conflict
        self._threshold = max(1, threshold)
        self._hits = 0

    def emit(self, record: logging.LogRecord) -> None:  # pragma: no cover - 由 aiogram 调
        try:
            msg = record.getMessage()
        except Exception:
            return
        if "Conflict" not in msg and "ConflictError" not in msg:
            return
        self._hits += 1
        if self._hits == self._threshold:
            LOG.error(
                "检测到 Telegram 409（另一台机器正在用同一个 bot token 轮询），本机将退出"
            )
            self._on_conflict()

    def attach(self) -> None:
        logging.getLogger("aiogram.dispatcher").addHandler(self)


class AiogramRunner:
    """aiogram 3 适配器：长轮询 + setMyCommands。aiogram 缺失时才报错。"""

    def __init__(
        self,
        cfg: Config,
        app: BotApp,
        bot: Any = None,
        *,
        on_conflict: Callable[[], None] | None = None,
    ) -> None:
        self.cfg = cfg
        self.app = app
        self._bot = bot
        self._on_conflict = on_conflict

    async def run(self) -> None:
        try:
            from aiogram import Bot, Dispatcher, F, Router
            from aiogram.types import BotCommand, Message
        except ModuleNotFoundError as exc:  # pragma: no cover
            raise RuntimeError("未安装 aiogram 3（deploy/install.sh 会装）") from exc

        bot = self._bot or Bot(token=self.cfg.telegram.token)
        dp = Dispatcher()
        router = Router()

        def markup(keyboard) -> Any:
            """把 ui 层的 (按钮文字, 回调数据) 列表转成 InlineKeyboardMarkup。"""
            if not keyboard:
                return None
            from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

            return InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text=label, callback_data=data) for label, data in row]
                    for row in keyboard
                ]
            )

        async def handle(message: "Message") -> None:  # noqa: F821
            if message.text is None:
                return
            user = message.from_user
            try:
                reply = await self.app.dispatch(
                    message.chat.id,
                    message.text,
                    username=((user.username if user else None) or ""),
                )
            except Exception as exc:
                # 处理命令时炸了也要回一句话：否则用户看到的是"发了没反应"，
                # 而 journalctl 里只有一条没人会去翻的 traceback。
                LOG.exception("处理消息失败: %s", util.redact(message.text))
                reply = f"处理失败：{util.redact(str(exc))}"
            if reply:
                kb = markup(getattr(reply, "keyboard", None))
                parts = split_text(str(reply), 3500)
                for i, part in enumerate(parts):
                    # 键盘只挂在最后一段（否则前面几段也会各带一份）
                    attach = kb if i == len(parts) - 1 else None
                    await message.answer(part, parse_mode=None, reply_markup=attach)

        @router.callback_query()
        async def handle_callback(query: Any) -> None:  # noqa: F821
            """内联按钮。无论成功与否都要 answer()，否则客户端按钮会一直转圈。"""
            data = query.data or ""
            text = ""
            keyboard = []
            try:
                reply = await self.app.callback(callback_chat_id(query), data)
                if reply is not None:
                    text = str(reply)
                    keyboard = getattr(reply, "keyboard", None) or []
            except Exception as exc:
                LOG.exception("处理按钮 %s 失败", data)
                text = f"处理失败：{util.redact(str(exc))}"
            try:
                await query.answer()
            except Exception:
                pass
            if not text:
                return
            msg = query.message
            kb = markup(keyboard)
            try:
                if msg is not None:
                    await msg.edit_text(text[:4000], parse_mode=None, reply_markup=kb)
                elif query.from_user is not None:
                    await bot.send_message(query.from_user.id, text[:4000], parse_mode=None, reply_markup=kb)
            except Exception as exc:
                # "message is not modified"（重复点同一个按钮）不该刷日志
                if "not modified" not in str(exc).lower():
                    LOG.warning("更新按钮消息失败：%s", util.redact(str(exc)))

        @router.message(F.document)
        async def handle_document(message: "Message") -> None:  # noqa: F821
            try:
                await _handle_document(message)
            except Exception as exc:
                LOG.exception("处理文档失败")
                try:
                    await message.answer(f"处理失败：{util.redact(str(exc))}", parse_mode=None)
                except Exception:
                    pass

        async def _handle_document(message: "Message") -> None:  # noqa: F821
            doc = message.document
            if doc is None:
                return
            cid = str(message.chat.id)
            if not self.app.db.is_authorized(cid):
                reply = self.app._unauthorized(cid)
                if reply:
                    await message.answer(reply, parse_mode=None)
                return
            file_name = doc.file_name or ""
            if not file_name.lower().endswith(".torrent"):
                await message.answer("只支持 .torrent 文件或磁力链接。", parse_mode=None)
                return
            if doc.file_size and doc.file_size > 64 * 1024 * 1024:
                await message.answer("种子文件太大（>64MB），请确认后再发。", parse_mode=None)
                return
            try:
                tg_file = await bot.get_file(doc.file_id)
                raw_stream = await bot.download_file(tg_file.file_path)
                raw = torrent_bytes_from(raw_stream)
            except Exception as exc:  # pragma: no cover
                await message.answer(f"下载种子文件失败：{util.redact(str(exc))}", parse_mode=None)
                return
            reply = self.app.receive_torrent(cid, raw, file_name)
            await message.answer(reply, parse_mode=None)

        router.message(F.text)(handle)
        dp.include_router(router)

        # Telegram 命令菜单只留三个入口：动作全在控制台按钮里，
        # 挂一堆九宫格命令只会让人以为它们是另一套实现
        commands = [
            BotCommand(command="menu", description="控制台（磁盘/下载/上传/种子状态）"),
            BotCommand(command="bind", description="绑定口令"),
            BotCommand(command="help", description="帮助"),
        ]
        try:
            await bot.delete_webhook(drop_pending_updates=False)
            # 菜单里删掉的命令会一直留在客户端，这里显式覆盖旧列表
            await bot.set_my_commands(commands)
        except Exception as exc:  # pragma: no cover
            LOG.warning("注册命令菜单失败：%s", util.redact(str(exc)))

        LOG.info("Bot 开始长轮询")
        if self._on_conflict is not None:
            _ConflictWatcher(self._on_conflict).attach()
        try:
            await dp.start_polling(bot, allowed_updates=["message", "callback_query"])
        except Exception as exc:
            # 轮询异常（409 双跑、token 失效、网络不通）以前会被静默吞掉：
            # 服务看起来 active，但机器人完全不回话，日志里也什么都没有。
            LOG.error("Bot 轮询异常退出：%s", util.redact(str(exc)))
            raise
        finally:
            await bot.session.close()
