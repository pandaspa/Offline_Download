"""Telegram 通知/进度：文案格式化 + 节流推送（与 bot/worker 解耦）。

原则（沿用 download_downline 的实测结论）：
- 纯文本（不设 parse_mode）：磁力名里的 `*_[]` 会触发 Markdown 解析报错
- 每条任务一条进度消息，编辑节流（ui.progress_interval_sec）；只有状态切换才发新消息
- 发送失败只 WARN，绝不改变任务状态
- 长文本按行切片 3500 字符（Telegram 上限 4096）
- token/磁力全链路过 redact()
"""

from __future__ import annotations

import logging
import time
from typing import Any, Awaitable, Callable, Optional

from . import util
from .db import CANCELED, DONE, DOWNLOADING, FAILED, PENDING, UPLOADING, DB, Task

LOG = logging.getLogger("offload.notify")

MAX_TEXT = 4000
SLICE = 3500

STATUS_ICONS = {
    PENDING: "⏳",
    DOWNLOADING: "⬇️",
    UPLOADING: "☁️",
    DONE: "✅",
    FAILED: "❌",
    CANCELED: "🚫",
}

STATUS_LABELS = {
    PENDING: "排队中",
    DOWNLOADING: "下载中",
    UPLOADING: "上传中",
    DONE: "已完成",
    FAILED: "失败",
    CANCELED: "已取消",
}

# 状态切换通知（每任务只发这 4 条核心消息）
EVENT_TEXTS = {
    "started": "▶️ 开始下载：{name}\n#{code}",
    "download_done": "✅ 下载完成，准备上传：{name}\n#{code}",
    "partial": "✂️ 已停在当前进度，准备上传已完成部分：{name}\n#{code} → {extra}",
    "upload_started": "☁️ 开始上传：{name}\n#{code} → {remote}",
    "done": "🎉 上传完成并已清理本地：{name}\n#{code} → {remote}",
    "download_only": "🎉 下载完成（已关闭上传，本地文件保留）：{name}\n#{code} → {local}",
    "failed": "❌ 任务失败：{name}\n#{code}\n原因：{error}",
    "canceled": "🚫 已取消：{name}\n#{code}",
}


def split_text(text: str, limit: int = SLICE) -> list[str]:
    """按行切片，尽量不切断单行；单行超长则硬切。"""
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    if len(text) <= limit:
        return [text] if text else []
    out: list[str] = []
    buf = ""
    for line in text.split("\n"):
        while len(line) > limit:
            if buf:
                out.append(buf)
                buf = ""
            out.append(line[:limit])
            line = line[limit:]
        candidate = f"{buf}\n{line}" if buf else line
        if len(candidate) <= limit:
            buf = candidate
        else:
            if buf:
                out.append(buf)
            buf = line
    if buf:
        out.append(buf)
    return out


def progress_line(task: Task, *, done_bytes: int, total_bytes: int, speed: int = 0, eta: int = 0) -> str:
    icon = STATUS_ICONS.get(task.status, "•")
    label = STATUS_LABELS.get(task.status, task.status)
    if task.paused:
        icon, label = "⏸", label + "（已暂停）"
    if total_bytes:
        body = f"{util.fmt_bytes(done_bytes)}/{util.fmt_bytes(total_bytes)} {util.pct(done_bytes, total_bytes)}"
    else:
        body = util.fmt_bytes(done_bytes)
    tail = f" {util.fmt_speed(speed)}" if speed else ""
    tail += f" ETA {util.fmt_eta(eta)}" if eta else ""
    return f"{icon} {label} #{task.code} {task.name}\n{body}{tail}".strip()


def event_text(event: str, task: Task, **kw: Any) -> str:
    # health 等事件整条文本自己就是内容：有同名 kw 时直接用，别再套模板
    if event in kw and isinstance(kw[event], str):
        return util.redact(kw[event])
    tpl = EVENT_TEXTS.get(event, event)
    ctx = {
        "name": task.name or task.code,
        "code": task.code,
        "remote": kw.get("remote") or (f"{task.remote_path}" if task.remote_path else "—"),
        "local": kw.get("local") or (task.dir or "—"),
        "error": util.redact(kw.get("error") or task.error or "未知错误"),
        "extra": kw.get("extra", ""),
    }
    return util.redact(tpl.format(**ctx))


# ---------------------------------------------------------------- sender protocol

SendFn = Callable[[str, str], Awaitable[Any]]           # (chat_id, text) -> 发送结果
EditFn = Callable[[str, Any, str], Awaitable[Any]]       # (chat_id, msg_id, text) -> 结果


class Notifier:
    """发送消息 + 节流编辑进度消息。

    send/edit 由 bot 层注入（aiogram 或测试用 fake telegram），这里只做编排，
    失败一律吞掉只记日志——通知问题永远不能影响任务状态。
    """

    def __init__(
        self,
        db: DB,
        send: SendFn,
        edit: EditFn,
        *,
        interval_sec: int = 60,
    ) -> None:
        self.db = db
        self._send = send
        self._edit = edit
        self.interval = max(10, interval_sec)
        self._last_edit: dict[str, float] = {}
        # Telegram 限流（429 retry_after）：到点前不再发消息，避免把 worker tick 卡住
        self._mute_until: float = 0.0
        # 静默期内被丢弃的**终态**通知：task_id → (chat_id, text)。
        # 每个任务只留最后一条，解除静默后由下一次发送顺带补发（进度消息可以丢，
        # "下载完成/失败"不能丢，否则用户永远不知道结果）。
        self._pending: dict[str, tuple[str, str]] = {}

    def _muted(self) -> bool:
        return time.monotonic() < self._mute_until

    def _note_backoff(self, exc: Exception) -> None:
        """识别 aiogram 的 TelegramRetryAfter（或裸 retry_after 属性），进入静默期。"""
        retry_after = getattr(exc, "retry_after", None)
        if retry_after is None:
            return
        try:
            delay = min(300.0, max(1.0, float(retry_after)))
        except (TypeError, ValueError):
            return
        self._mute_until = max(self._mute_until, time.monotonic() + delay)
        LOG.warning("Telegram 限流：%.0fs 内不再发送通知（任务状态不受影响）", delay)

    # -------------------------------------------------- raw helpers
    def _queue_pending(self, task: Task, text: str) -> None:
        """静默期内的终态通知暂存；同任务覆盖，最多留 100 条。"""
        if len(self._pending) >= 100 and task.id not in self._pending:
            self._pending.pop(next(iter(self._pending)), None)
        self._pending[task.id] = (str(task.chat_id), text)
        LOG.info("Telegram 静默中，暂存任务 %s 的终态通知（解除后补发）", task.code)

    async def _flush_pending(self) -> None:
        """静默解除后补发暂存的终态通知；再次撞限流就把剩余的留到下次。"""
        if self._muted() or not self._pending:
            return
        items = list(self._pending.items())
        self._pending = {}
        for idx, (_tid, (chat_id, text)) in enumerate(items):
            try:
                await self._send(chat_id, text[:MAX_TEXT])
            except Exception as exc:
                self._note_backoff(exc)
                self._pending.update(dict(items[idx:]))
                LOG.warning("补发通知失败（留待下次）：%s", util.redact(str(exc)))
                return
        LOG.info("已补发 %d 条静默期积压的终态通知", len(items))

    async def send_text(self, chat_id: str | int, text: str) -> bool:
        """返回 False 表示没能完整送达（调用方是终态通知时要考虑暂存补发）。"""
        await self._flush_pending()
        if self._muted():
            return False
        for part in split_text(text)[:5]:
            try:
                await self._send(str(chat_id), part)
            except Exception as exc:
                self._note_backoff(exc)
                LOG.warning("Telegram 发送失败（忽略）：%s", util.redact(str(exc)))
                return False
        return True

    async def edit_text(self, chat_id: str | int, msg_id: Any, text: str) -> None:
        await self._flush_pending()
        if self._muted():
            return
        try:
            numeric_id: Any = int(msg_id) if isinstance(msg_id, str) and msg_id.isdigit() else msg_id
            await self._edit(str(chat_id), numeric_id, text[:MAX_TEXT])
        except Exception as exc:
            # "message is not modified" 之类不算错误
            self._note_backoff(exc)
            LOG.debug("Telegram 编辑失败（忽略）：%s", util.redact(str(exc)))

    # -------------------------------------------------- progress message
    def _runtime_key(self, task_id: str) -> str:
        return f"progress_msg:{task_id}"

    async def push_progress(
        self,
        task: Task,
        *,
        done_bytes: int,
        total_bytes: int,
        speed: int = 0,
        eta: int = 0,
        force: bool = False,
    ) -> None:
        # 静默期也不能走"首次发送"这条路径（它直接调 _send，绕过了限流检查），
        # 否则会一直撞 429；顺便让这里成为解除静默后补发终态通知的入口。
        await self._flush_pending()
        if self._muted():
            return
        now = time.monotonic()
        last = self._last_edit.get(task.id)
        if not force and last is not None and now - last < self.interval:
            return
        self._last_edit[task.id] = now
        text = progress_line(task, done_bytes=done_bytes, total_bytes=total_bytes, speed=speed, eta=eta)
        msg_id = self.db.get_runtime(self._runtime_key(task.id))
        if msg_id:
            await self.edit_text(task.chat_id, msg_id, text)
            return
        # 首次：发新消息并记住 message_id（供后续编辑）
        try:
            result = await self._send(str(task.chat_id), text[:MAX_TEXT])
        except Exception as exc:
            # 429 也要进静默期：否则进度推送每轮都会再撞一次，退避时间被越拖越长
            self._note_backoff(exc)
            LOG.warning("Telegram 发送进度消息失败（忽略）：%s", util.redact(str(exc)))
            return
        msg_id = _extract_message_id(result)
        if msg_id:
            self.db.set_runtime(self._runtime_key(task.id), str(msg_id))

    async def event(self, event: str, task: Task, **kw: Any) -> None:
        """状态切换通知（永远发新消息）。"""
        text = event_text(event, task, **kw)
        LOG.info("通知 %s: %s", task.code, text.replace("\n", " | "))
        terminal = task.status in (DONE, FAILED, CANCELED)
        if self._muted():
            # 静默期：终态消息排队补发；中间状态（开始下载/开始上传）丢掉即可
            if terminal:
                self._queue_pending(task, text)
            return
        sent = await self.send_text(task.chat_id, text)
        if terminal and not sent and self._muted():
            # 静默期刚结束、首发就撞 429：这条终态通知原本会被 send_text 直接
            # 丢掉，补进暂存等解除后补发（网络类错误不进静默期，仍按原样忽略）
            self._queue_pending(task, text)

    async def finalize(self, task: Task) -> None:
        """任务进入终态：把进度消息改写成终态行，并清掉 runtime 记录。

        不这么做会留下一条停在 "99% 下载中" 的旧消息，`runtime` 表还会随任务数无限增长。
        """
        self._last_edit.pop(task.id, None)
        key = self._runtime_key(task.id)
        msg_id = self.db.get_runtime(key)
        if msg_id:
            icon = STATUS_ICONS.get(task.status, "•")
            label = STATUS_LABELS.get(task.status, task.status)
            await self.edit_text(task.chat_id, msg_id, f"{icon} {label} #{task.code} {task.name}")
        self.db.delete_runtime(key)

    def forget(self, task_id: str) -> None:
        self._last_edit.pop(task_id, None)


def _extract_message_id(result: Any) -> Optional[int]:
    """兼容 aiogram Message（.message_id）与裸 dict / int / None。"""
    if result is None:
        return None
    if isinstance(result, int):
        return result
    if isinstance(result, dict):
        v = result.get("message_id")
        return int(v) if v is not None else None
    v = getattr(result, "message_id", None)
    return int(v) if v is not None else None


HELP_TEXT = """🤖 离线下载机器人

把磁力链接或 .torrent 文件发给我就能下载，
所有操作都在按钮里完成。

━━━━━━━━ 提交任务 ━━━━━━━━

🔗 磁力链接　magnet:?xt=urn:btih:…
📄 种子文件　.torrent 或它的下载链接
🩺 提交 30 秒后自动做一次种子体检

━━━━━━━━ 控制台 ━━━━━━━

🎛 /menu　打开按钮控制台

🖥 VPS 状态
　　磁盘剩余 / 任务数 / 速度 / 连通性

⬇️ 下载任务
　　编号 名称 进度 速度 剩余时间
　　🛑 取消　⏸ 暂停　▶️ 继续　🔁 重试
　　取消时可选：保存已完成部分 / 删除本地

☁️ 云盘上传
　　编号 名称 进度 速度 剩余时间
　　🛑 取消　⏸ 暂停　▶️ 继续

🩺 种子状态
　　做种者 / 已连上 / tracker 可用数
　　qB 状态、卡在哪一步、下一步怎么做

━━━━━━━━━ 其它 ━━━━━━━━

🔑 /bind <口令>　绑定当前会话
❓ /help　　　　　显示本帮助

点按钮后回复列表里的序号即可操作（2 分钟内有效）。"""

