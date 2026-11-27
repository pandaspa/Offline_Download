"""纯逻辑交互界面：任务数据 → 文本 + 内联键盘。

不引入 aiogram：这里产出的是普通字符串与 `(按钮文字, 回调数据)` 列表，
由 `bot.AiogramRunner` 转成 InlineKeyboardMarkup。因此全部可以直接单测。

回调协议（Telegram 限制 callback_data ≤ 64 字节）：

    menu                     主菜单
    st                       VPS 状态
    dl / up / th             下载列表 / 上传列表 / 种子状态
    dl:ask:c|p|r|t           提示用户输入序号（取消 / 暂停 / 继续 / 重试）
    dl:c2:<短号>:keep         取消后的"保存已下载部分"确认（现役按钮只发 :keep；
                              缺失/未知尾参与 :del 一律按旧消息残留防御处理，
                              默认保留文件、删除必须走 d2 二次确认）
    dl:d2:<短号>              删除本地文件的二次确认页（不可恢复）
    dl:c3:<短号>              真正执行删除
    dl:p:<短号>               暂停下载（立即执行）
    dl:r:<短号>               继续下载
    dl:c:<短号>               取消确认页
    dl:t2:<短号>              确认重试（失败任务）
    up:ask:c|p|r             同上（上传侧）
    up:c2:<短号>:keep         确认取消上传（保留本地文件）
    up:p:<短号> / up:r:<短号>

现役按钮只产出：ask:c|p|r|t、c2:<短号>:keep、d2、c3、t2（up 侧同构）。
裸动词（dl:c/p/r/t）是给老聊天记录里的按钮留的兼容路径，界面上不会再生成。

短号固定 6 位，`dl:c2:ABC123:keep` 只有 16 字节，远低于上限。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from . import util

Btn = tuple[str, str]
Keyboard = list[list[Btn]]


@dataclass
class Screen:
    text: str
    keyboard: Keyboard


def _kb(rows: list[list[Btn]]) -> Keyboard:
    return [r for r in rows if r]


# ---------------------------------------------------------------- rows

@dataclass
class DownloadRow:
    number: int
    code: str
    name: str
    done_bytes: int = 0
    total_bytes: int = 0
    speed: int = 0
    eta: int = 0
    elapsed: int = 0
    state: str = ""
    paused: bool = False
    pending: bool = False
    # 失败但本地还有文件：列表里要显示出来，否则用户没法重试/清盘
    failed: bool = False
    # 取消但本地还留了文件：同样要露出来，否则文件成了面板够不着的死端
    canceled: bool = False
    error: str = ""


@dataclass
class UploadRow:
    number: int
    code: str
    name: str
    done_bytes: int = 0
    total_bytes: int = 0
    speed: int = 0
    elapsed: int = 0
    paused: bool = False
    queued: bool = False


@dataclass
class TorrentRow:
    """一个"正在下载的种子"的体检结论（数据来自 torrent_check.check）。"""

    number: int
    code: str
    name: str
    qb_state: str = ""          # qB 原始状态：stalledDL / metaDL / downloading…
    done_bytes: int = 0
    total_bytes: int = 0
    speed: int = 0
    seeds_reported: int = 0     # tracker/DHT 报告的做种者总数
    seeds_connected: int = 0    # 本机实际连上的
    leechers: int = 0
    availability: float = 0.0
    verdict_title: str = ""     # 结论一句话（空 = 还没查到）
    trackers_ok: int = 0
    trackers_total: int = 0
    firewalled: bool = False
    advice: str = ""
    note: str = ""              # 查不到 qB 时的降级说明


# ---------------------------------------------------------------- screens

def main_menu() -> Screen:
    return Screen(
        "🤖 离线下载控制台\n\n请选择要查看的内容：",
        _kb(
            [
                [("🖥 VPS 状态", "st"), ("⬇️ 下载任务", "dl")],
                [("☁️ 云盘上传", "up"), ("🩺 种子状态", "th")],
            ]
        ),
    )


def status_screen(
    *,
    disk: Optional[tuple[int, int, int]],
    save_path: str,
    downloading: int,
    uploading: int,
    pending: int,
    done_today: int,
    dl_speed: int,
    up_speed: int,
    connection: str,
    dht_nodes: int,
    min_free_mb: int,
) -> Screen:
    lines = ["🖥 VPS 状态"]
    if disk is None:
        lines.append(f"磁盘：读不到 {save_path}（目录可能不存在）")
    else:
        total, used, free = disk
        pct_free = (free * 100.0 / total) if total else 0.0
        lines.append(
            f"磁盘：总 {util.fmt_bytes(total * 1024 * 1024)}"
            f"　已用 {util.fmt_bytes(used * 1024 * 1024)}"
            f"　剩余 {util.fmt_bytes(free * 1024 * 1024)}（{pct_free:.0f}% 空闲）"
        )
        if min_free_mb and free < min_free_mb:
            lines.append(f"⚠ 低于下限 {min_free_mb}MB：新任务会被拒绝，先清理旧任务")
    lines.append(
        f"任务：下载 {downloading}　上传 {uploading}　排队 {pending}　今日完成 {done_today}"
    )
    conn = connection or "未知"
    lines.append(
        f"qB：↓{util.fmt_speed(dl_speed)} ↑{util.fmt_speed(up_speed)}"
        f"　连接 {conn}　DHT {dht_nodes} 节点"
    )
    if conn == "firewalled":
        lines.append("⚠ 端口未放行（firewalled）：别的做种者连不进来，速度会很低")
    return Screen("\n".join(lines), _kb([[("⬅️ 返回", "menu")]]))


def downloads_screen(rows: list[DownloadRow]) -> Screen:
    if not rows:
        return Screen(
            "⬇️ 下载任务\n\n当前没有正在下载或排队的任务。",
            _kb([[("⬅️ 返回", "menu")]]),
        )
    lines = [f"⬇️ 下载任务（{len(rows)} 个）", ""]
    for r in rows:
        lines.append(_download_head(r))
        lines.append("   " + _download_detail(r))
    return Screen("\n".join(lines), download_actions())


def download_actions() -> Keyboard:
    return _kb(
        [
            [("🛑 取消某个任务", "dl:ask:c"), ("⏸ 暂停某个任务", "dl:ask:p")],
            [("▶️ 继续某个任务", "dl:ask:r"), ("🔁 重试某个失败任务", "dl:ask:t")],
            [("⬅️ 返回", "menu")],
        ]
    )


def torrents_screen(rows: list[TorrentRow]) -> Screen:
    """种子状态：每个正在下载的种子"有没有人做种、能不能下得动"。"""
    if not rows:
        return Screen(
            "🩺 种子状态\n\n当前没有正在下载的种子。",
            _kb([[("⬅️ 返回", "menu")]]),
        )
    lines = [f"🩺 种子状态（{len(rows)} 个正在下载）", ""]
    for r in rows:
        prog = _progress_text(r.done_bytes, r.total_bytes)
        speed = f"↓{util.fmt_speed(r.speed)}" if r.speed else "↓0B/s"
        lines.append(f"{r.number}. {r.name or '—'}（#{r.code}）")
        lines.append(f"   {prog}　{speed}　{qb_state_label(r.qb_state)}")
        if r.note:
            lines.append(f"   {r.note}")
            continue
        lines.append(
            f"   做种者：报告 {r.seeds_reported}　已连 {r.seeds_connected}"
            f"　下载者 {r.leechers}　可用性 {r.availability:.2f}"
        )
        if r.trackers_total:
            lines.append(f"   Tracker：可用 {r.trackers_ok}/{r.trackers_total}")
        if r.verdict_title:
            lines.append(f"   结论：{r.verdict_title}")
        if r.advice:
            lines.append(f"   建议：{r.advice}")
    return Screen("\n".join(lines), _kb([[("⬅️ 返回", "menu")]]))


_QB_STATE_LABELS = {
    "downloading": "下载中",
    "stalledDL": "已停滞（连不到对等端）",
    "forcedDL": "强制下载中",
    "metaDL": "获取元数据中",
    "forcedMetaDL": "强制获取元数据中",
    "queuedDL": "qB 队列中排队",
    "checkingDL": "校验中",
    "allocating": "分配磁盘空间",
    "pausedDL": "已暂停",
    "stoppedDL": "已暂停",
}


def qb_state_label(state: str) -> str:
    return _QB_STATE_LABELS.get(state, state or "—")


def _download_head(r: DownloadRow) -> str:
    if r.failed:
        mark = "❌"
    elif r.canceled:
        mark = "🚫"
    elif r.paused:
        mark = "⏸"
    elif r.pending:
        mark = "⏳"
    else:
        mark = "⬇️"
    return f"{r.number}. {mark} {r.name or '—'}（#{r.code}）"


def _download_detail(r: DownloadRow) -> str:
    if r.failed:
        base = _progress_text(r.done_bytes, r.total_bytes) if r.total_bytes else "下载未完成"
        return f"{base}　失败" + (f"（{r.error[:60]}）" if r.error else "")
    if r.canceled:
        base = _progress_text(r.done_bytes, r.total_bytes) if r.total_bytes else ""
        return f"{base}　已取消，本地文件保留（可删除）" + (f"（{r.error[:60]}）" if r.error else "")
    if r.pending:
        return "排队中（还没提交到 qB）"
    if r.paused:
        base = _progress_text(r.done_bytes, r.total_bytes)
        return f"已暂停　{base}　已下 {util.fmt_duration(r.elapsed)}"
    base = _progress_text(r.done_bytes, r.total_bytes)
    tail = f"　↓{util.fmt_speed(r.speed)}" if r.speed else "　↓0B/s（没速度）"
    tail += f"　已下 {util.fmt_duration(r.elapsed)}"
    eta = util.fmt_eta(r.eta)
    if eta != "—":
        tail += f"　剩余 {eta}"
    elif r.eta:
        tail += "　剩余 未知（可能要很久）"
    return base + tail


def _progress_text(done: int, total: int) -> str:
    if not total:
        return f"已下载 {util.fmt_bytes(done)}"
    return (
        f"{util.fmt_bytes(done)} / {util.fmt_bytes(total)}"
        f"（{util.pct(done, total)}）"
    )


def ask_number(kind: str, verb: str, count: int, *, hint: str = "") -> Screen:
    """提示用户输入序号。kind = dl / up，verb = 取消/暂停/继续/重试。"""
    if count <= 0:
        return Screen(f"当前没有可{verb}的任务。", _kb([[("⬅️ 返回", kind)]]))
    hint_text = "（1 ~ 1）" if count == 1 else f"（1 ~ {count}）"
    return Screen(
        f"请输入要{verb}的任务序号{hint_text}：" + (hint or ""),
        _kb([[("⬅️ 返回", kind)]]),
    )


def cancel_download_confirm(
    row: DownloadRow, *, has_files: bool, upload_enabled: bool, terminal: bool = False
) -> Screen:
    """取消下载后的第二步：保存已下载内容，还是删掉。

    terminal=True：任务已结束（failed/canceled），没有"取消"可做，本地残留
    只能删除——不给💾按钮（点了也会被 worker 拒绝），别让用户白点一道。
    """
    if terminal:
        return Screen(
            "\n".join(
                [
                    f"清理 {row.name or '—'}（#{row.code}）的本地文件？",
                    "",
                    f"任务已结束，本地还留着 {util.fmt_bytes(row.done_bytes)} 的文件。",
                    "删除后无法恢复；云盘上已上传的文件不受影响。",
                ]
            ),
            _kb(
                [
                    [("🗑 删除本地文件", f"dl:d2:{row.code}")],
                    [("⬅️ 返回下载列表", "dl")],
                ]
            ),
        )
    lines = [
        f"取消 {row.number}. {row.name or '—'}（#{row.code}）？",
        "",
        f"已下载 {_progress_text(row.done_bytes, row.total_bytes)}"
        f"　已下 {util.fmt_duration(row.elapsed)}",
    ]
    if has_files:
        if upload_enabled:
            lines += [
                "",
                "💾 保存：停止下载，只把已经完整的文件上传云盘（没下完的会被跳过）。",
                "🗑 删除：qB 条目与本地文件一起删掉，不可恢复。",
            ]
        else:
            lines += [
                "",
                "💾 保存：停止下载，保留本地已下载文件（当前已关闭上传）。",
                "🗑 删除：qB 条目与本地文件一起删掉，不可恢复。",
            ]
    else:
        lines += [
            "",
            "⚠ 这个任务还没有任何完整的文件（例如单文件种子只差最后几个分片），",
            "保存也传不上去。可以继续等、或直接删除。",
        ]
    keep_label = "💾 保存并上传已完成部分" if upload_enabled else "💾 保存本地文件"
    rows: Keyboard = []
    if has_files:
        rows.append([(keep_label, f"dl:c2:{row.code}:keep")])
    # 删除不可恢复：这里只是"第一道"，真正的执行在 delete_confirm 的按钮上
    rows.append([("🗑 删除本地文件", f"dl:d2:{row.code}")])
    rows.append([("⬅️ 返回下载列表", "dl")])
    return Screen("\n".join(lines), _kb(rows))


def uploads_screen(rows: list[UploadRow]) -> Screen:
    if not rows:
        return Screen(
            "☁️ 云盘上传\n\n当前没有正在上传的任务。",
            _kb([[("⬅️ 返回", "menu")]]),
        )
    lines = [f"☁️ 云盘上传（{len(rows)} 个）", ""]
    for r in rows:
        mark = "⏸" if r.paused else ("⏳" if r.queued else "☁️")
        lines.append(f"{r.number}. {mark} {r.name or '—'}（#{r.code}）")
        if r.queued and not r.done_bytes:
            lines.append("   排队中（等前面的上传腾出位置）")
            continue
        detail = _progress_text(r.done_bytes, r.total_bytes)
        if r.paused:
            detail += f"　已传 {util.fmt_duration(r.elapsed)}"
        else:
            detail += f"　↑{util.fmt_speed(r.speed)}　已传 {util.fmt_duration(r.elapsed)}"
            eta = util.fmt_eta(_eta(r.done_bytes, r.total_bytes, r.speed))
            if eta != "—":
                detail += f"　剩余 {eta}"
        lines.append("   " + detail)
    return Screen("\n".join(lines), upload_actions())


def upload_actions() -> Keyboard:
    return _kb(
        [
            [("🛑 取消某个上传任务", "up:ask:c"), ("⏸ 暂停某个上传任务", "up:ask:p")],
            [("▶️ 继续某个上传任务", "up:ask:r"), ("⬅️ 返回", "menu")],
        ]
    )


def cancel_upload_confirm(row: UploadRow) -> Screen:
    return Screen(
        "\n".join(
            [
                f"取消 {row.number}. {row.name or '—'}（#{row.code}）的上传？",
                "",
                f"已上传 {_progress_text(row.done_bytes, row.total_bytes)}"
                f"　已传 {util.fmt_duration(row.elapsed)}",
                "",
                "取消后本地文件保留、任务标为失败，可在下载列表里点\"重试\"重新上传"
                "（远端已传的文件会跳过）。",
            ]
        ),
        _kb(
            [
                [("✅ 确认取消上传", f"up:c2:{row.code}:keep")],
                [("⬅️ 返回上传列表", "up")],
            ]
        ),
    )


def delete_confirm(row: DownloadRow, *, local_bytes: int, has_qb: bool) -> Screen:
    """删除本地文件**不可恢复**：对话框里已有一次点击，这里再确认一次。"""
    lines = [
        f"确认删除 {row.name or '—'}（#{row.code}）的本地文件？",
        "",
        f"将删除 downloads/{row.code} 下 {util.fmt_bytes(local_bytes)} 的已下载内容"
        + ("，以及 qB 里的该条目" if has_qb else "") + "。",
        "删除后无法恢复；云盘上已上传的文件不受影响。",
    ]
    if row.failed:
        lines.append("任务记录会保留，之后仍可重新提交同一个链接。")
    return Screen(
        "\n".join(lines),
        _kb(
            [
                [("🗑 确认删除", f"dl:c3:{row.code}")],
                [("⬅️ 返回下载列表", "dl")],
            ]
        ),
    )


def ask_retry_confirm(row: DownloadRow, *, upload: bool) -> Screen:
    """重试前先说清楚会做哪件事：只重传，还是重新下载。"""
    if upload:
        body = (
            "这个任务本地还有文件：只重新上传，云盘上已传的文件会自动跳过。"
        )
        label = "🔁 确认重试上传"
    else:
        body = (
            "这个任务没有可用的完整本地文件：会重新排队下载"
            "（qB 里已有该种子时直接接着跑，不会白下）。"
        )
        label = "🔁 确认重新下载"
    return Screen(
        "\n".join([f"重试 {row.name or '—'}（#{row.code}）？", "", body]),
        _kb([[ (label, f"dl:t2:{row.code}") ], [("⬅️ 返回下载列表", "dl")]]),
    )


def _eta(done: int, total: int, speed: int) -> int:
    if speed <= 0 or total <= done:
        return 0
    return int((total - done) / speed)


# ---------------------------------------------------------------- parsing

def parse_callback(data: str) -> tuple[str, list[str]]:
    """`dl:c2:ABC123:keep` → ("dl.c2", ["ABC123", "keep"])。空数据 → ("menu", [])。

    第一段决定入口（menu/st/dl/up/th），dl/up 的第二段是子动作，其余是参数。
    """
    data = (data or "").strip()
    if not data:
        return "menu", []
    parts = data.split(":")
    action = parts[0]
    if action not in ("menu", "st", "dl", "up", "th"):
        return "menu", []
    rest = parts[1:]
    if not rest:
        return action, []
    return f"{action}.{rest[0]}", rest[1:]


__all__ = [
    "Btn",
    "Keyboard",
    "Screen",
    "DownloadRow",
    "UploadRow",
    "TorrentRow",
    "main_menu",
    "status_screen",
    "downloads_screen",
    "download_actions",
    "torrents_screen",
    "qb_state_label",
    "ask_number",
    "cancel_download_confirm",
    "uploads_screen",
    "upload_actions",
    "cancel_upload_confirm",
    "parse_callback",
]
