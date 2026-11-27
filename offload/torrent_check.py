"""种子体检：回答"这个种子有没有人在做种 / 有没有资源可以下载"。

设计约束
- **只读本机 qB**，不访问任何外部站点：磁力里可能带私站 passkey，拿到外部站点
  去查等于把凭据泄露出去；凡是"本机 qB 已经知道的事"都够用来判断。
- 判断依据是 qB 自己汇总过的事实，不做猜测：
    torrents/info      → state / progress / num_seeds / num_complete / availability / dlspeed
    torrents/trackers  → 每个 tracker 的 status、它报告的 seeds/peers、错误消息
    transfer/info      → connection_status（`firewalled` = 端口不可达）、dht_nodes
- 结论给"下一步该做什么"，而不是只报数字：见 ``VERDICT_ADVICE``。

几个容易看错的点
- ``num_complete`` 是 tracker/DHT **报告**的做种者总数，``num_seeds`` 是**已经连上**的。
  两者差很大（报告 50、连上 0）几乎只有一种原因：本机端口不可达（firewalled）。
- 刚提交的种子 tracker 状态是 ``NOT_CONTACTED``（1），这不是"失败"，只是还没 announce。
- qB 队列没开完时任务会长期 ``queuedDL``：这既不是无源也不是停滞，别判死。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Optional

from . import util
from .qb import (
    META_STATES,
    TRACKER_FAILING,
    TRACKER_NOT_CONTACTED,
    TRACKER_UPDATING,
    TRACKER_WORKING,
    QBittorrent,
    TorrentInfo,
)

LOG = logging.getLogger("offload.check")

# ---------------------------------------------------------------- verdicts
V_MISSING = "missing"          # qB 里查不到条目
V_ERROR = "error"             # qB 报 error / missingFiles
V_COMPLETED = "completed"      # 已经下完（在做种 / 已停止）
V_METADATA = "metadata"        # 还没拿到元数据（metaDL），此刻做种情况无从判断
V_QUEUED = "queued"            # 在 qB 队列里排队，还没真正开始
V_OK = "ok"                    # 有做种者/有可用分片，正常下载
V_UNREACHABLE = "unreachable"  # tracker 说有做种者，但本机一个都连不上
V_TRACKER_DEAD = "tracker_dead"  # 所有 tracker 都失败（且 Peer 发现渠道也不通）
V_NO_SOURCE = "no_source"      # 元数据有了，但全网 0 做种者、可用性 0 → 确实没资源

VERDICT_TITLES = {
    V_MISSING: "qB 里找不到这个条目",
    V_ERROR: "qB 报错",
    V_COMPLETED: "已经下载完成",
    V_METADATA: "还没拿到种子元数据",
    V_QUEUED: "在 qB 队列里排队（不是没资源）",
    V_OK: "有做种者，正常下载中",
    V_UNREACHABLE: "有人做种，但本机一个都连不上",
    V_TRACKER_DEAD: "所有 tracker 都连不上",
    V_NO_SOURCE: "全网没有做种者：这个种子目前没有资源",
}

VERDICT_ADVICE = {
    V_MISSING: "刚提交的话等几秒再看；若是重启/迁移后丢失，在控制台下载列表里点「重试」重新排队。",
    V_ERROR: "到 qB 看具体报错（磁盘满 / 文件被移动会报 error、missingFiles）。",
    V_COMPLETED: "无需处理，等上传收尾即可。",
    V_METADATA: (
        "磁力的元数据完全依赖 DHT / UDP tracker：等 30–120 秒；一直不动就用站点给的 "
        ".torrent 文件提交（绕过元数据阶段）。也可以先跑 `python -m offload diagnose` 看 UDP 出站是否通。"
    ),
    V_QUEUED: (
        "不是没有资源：qB 同时在跑的种子数到了上限。调大 policy.max_active_downloads，"
        "或把 policy.qb_queueing 设为 false（本项目自己已有并发上限，qB 队列是多余的）。"
    ),
    V_OK: "有资源。若速度仍为 0，看是否开了全局限速/备用限速（`diagnose` 会打印）。",
    V_UNREACHABLE: (
        "tracker 报告有做种者，但本机连不上：多见于 VPS 端口没放行（qB 显示 firewalled）"
        "或 UDP 出站被限制。在云厂商安全组放行 listen_port 的 TCP+UDP；本项目已自动补公共 tracker 并重新 announce，"
        "几十秒后在控制台再点一次「🩺 种子状态」。"
    ),
    V_TRACKER_DEAD: (
        "所有 tracker 都失败：私站种子必须用站点自己的 .torrent 或带 passkey 的磁力；"
        "公网种子可稍等（已自动补公共 tracker）；若 DHT 节点也是 0，检查 qB 的 DHT 是否被关。"
    ),
    V_NO_SOURCE: (
        "tracker 与 DHT 都报告 0 做种者、可用性 0 → 这个种子确实没有资源可下（链接失效/已断种/私站删种）。"
        "换一个来源或稍后再试；不需要的话在控制台下载列表里删除即可。"
    ),
}


@dataclass
class TrackerLine:
    url: str
    status: int = 0
    seeds: int = 0
    peers: int = 0
    leeches: int = 0
    msg: str = ""

    @property
    def virtual(self) -> bool:
        """qB 合成的 `** [DHT] **` / `** [PeX] **` / `** [LSD] **` 行。"""
        return self.url.startswith("**")

    @property
    def working(self) -> bool:
        return self.status in (TRACKER_WORKING, TRACKER_UPDATING)

    @property
    def failed(self) -> bool:
        return self.status == TRACKER_FAILING

    @property
    def pending(self) -> bool:
        return self.status == TRACKER_NOT_CONTACTED

    @property
    def short(self) -> str:
        host = self.url
        for prefix in ("udp://", "https://", "http://", "wss://"):
            if host.startswith(prefix):
                host = host[len(prefix):]
                break
        return host.split("/", 1)[0] or self.url

    def state_mark(self) -> str:
        if self.working:
            return "✓"
        if self.failed:
            return "✗"
        if self.pending:
            return "·"
        return "-"


@dataclass
class HealthReport:
    verdict: str = V_MISSING
    qb_hash: str = ""
    name: str = ""
    state: str = ""
    progress: float = 0.0
    totals: int = 0
    dlspeed: int = 0
    # 做种情况
    seeds_reported: int = 0     # tracker/DHT 报告的总做种者
    seeds_connected: int = 0    # 本机已连上
    leechers: int = 0           # 下载者（多为同好，也说明 swarm 活着）
    availability: float = 0.0
    # 环境
    connection_status: str = ""
    dht_nodes: int = 0
    global_dl: int = 0
    trackers: list[TrackerLine] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    error: str = ""

    # -------------------------------------------------- 派生判断
    @property
    def trackers_real(self) -> list[TrackerLine]:
        return [t for t in self.trackers if not t.virtual]

    @property
    def trackers_ok(self) -> int:
        return sum(1 for t in self.trackers_real if t.working)

    @property
    def trackers_failed(self) -> int:
        return sum(1 for t in self.trackers_real if t.failed)

    @property
    def trackers_pending(self) -> int:
        return sum(1 for t in self.trackers_real if t.pending)

    @property
    def dht_working(self) -> bool:
        for t in self.trackers:
            if t.virtual and "DHT" in t.url.upper():
                return t.working
        return self.dht_nodes > 0

    @property
    def firewalled(self) -> bool:
        return self.connection_status == "firewalled"

    @property
    def has_resource(self) -> bool:
        return (
            self.seeds_reported > 0
            or self.seeds_connected > 0
            or self.availability >= 1.0
        )

    @property
    def definitive_dead(self) -> bool:
        """可以据此提前判死的"确实没资源"。

        不含可能恢复的 unreachable/tracker_dead；也**不含 availability>0 的情形**——
        只要还有部分分片可用，说明至少连上过做种者，慢归慢，不该判死。
        """
        return self.verdict == V_NO_SOURCE and self.availability <= 0

    @property
    def title(self) -> str:
        return VERDICT_TITLES.get(self.verdict, self.verdict)

    def advice(self) -> str:
        if self.verdict == V_UNREACHABLE and self.connection_status == "connected":
            # 端口明明是通的：让人去放行安全组只会白折腾
            return (
                "本机端口是通的（qB 显示 connected），tracker 报的做种者却一个也没连上："
                "多半是该种子的做种者已离线 / 在 NAT 后，或这本身是个冷门种子。"
                "过几分钟在控制台再点一次「🩺 种子状态」，或换个来源；不需要动端口/防火墙。"
            )
        return VERDICT_ADVICE.get(self.verdict, "")

    @property
    def done_bytes(self) -> int:
        return int(self.totals * self.progress) if self.totals else 0

    def short_reason(self) -> str:
        """一行式原因，给失败任务的 error 用（控制台下载列表里能看全）。"""
        bits = [self.title]
        if self.seeds_reported or self.seeds_connected:
            bits.append(f"做种者 {self.seeds_reported}/已连 {self.seeds_connected}")
        if self.trackers_real:
            bits.append(f"tracker 可用 {self.trackers_ok}/{len(self.trackers_real)}")
        if self.firewalled:
            bits.append("qB 端口不可达")
        return "；".join(bits)

    def format(self, *, code: str = "", detailed: bool = True) -> str:
        lines = ["🩺 种子体检" + (f" #{code}" if code else ""), f"结论：{self.title}"]
        if self.name:
            lines.append(f"种子：{self.name[:80]}")
        if self.state:
            prog = util.pct(self.done_bytes, self.totals) if self.totals else "—"
            lines.append(
                f"qB 状态：{self.state}　进度 {prog}"
                + (f"　速度 {util.fmt_speed(self.dlspeed)}" if self.dlspeed else "")
            )
        if self.verdict == V_MISSING:
            lines.append("（qB 里没有对应条目：可能刚提交，或已被手动删除）")
            if self.advice():
                lines.append("下一步：" + self.advice())
            return "\n".join(lines)

        lines.append(
            f"做种者：tracker 报告 {self.seeds_reported}　已连 {self.seeds_connected}"
            f"　下载者 {self.leechers}　可用性 {self.availability:.2f}"
        )
        env = []
        if self.connection_status:
            env.append(
                "连接 " + self.connection_status + ("（端口未放行）" if self.firewalled else "")
            )
        if self.dht_nodes or self.dht_working or self.verdict in (V_METADATA, V_TRACKER_DEAD, V_NO_SOURCE):
            env.append(f"DHT 节点 {self.dht_nodes}" + ("" if self.dht_working else "（不通）"))
        if self.global_dl:
            env.append(f"全局 ↓{util.fmt_speed(self.global_dl)}")
        if env:
            lines.append("　".join(env))

        if detailed and self.trackers:
            n_real = len(self.trackers_real)
            lines.append(f"Tracker（{self.trackers_ok}/{n_real} 可用，{self.trackers_failed} 失败）：")
            for t in self.trackers[:10]:
                mark = t.state_mark()
                detail = ""
                if t.seeds or t.leeches:
                    detail = f"做种 {t.seeds} 下载 {t.leeches}"
                elif t.peers:
                    detail = f"peers {t.peers}"
                head = f"  {mark} {t.url if t.virtual else t.short}"
                if detail:
                    head += f"　{detail}"
                if t.failed and t.msg:
                    head += f"　（{t.msg[:60]}）"
                lines.append(head)
            if n_real > 10:
                lines.append(f"  …还有 {n_real - 10} 个")

        for note in self.notes:
            lines.append("· " + note)
        if self.advice():
            lines.append("下一步：" + self.advice())
        return "\n".join(lines)


def _classify(r: HealthReport, info: TorrentInfo) -> str:
    """把已收集到的事实映射成一个结论（顺序即优先级）。"""
    if info.errored:
        return V_ERROR
    if info.completed:
        return V_COMPLETED
    if info.state in META_STATES or not info.size:
        return V_METADATA
    if info.queued:
        return V_QUEUED
    # 有做种者 / 有可用分片 → 有资源
    if r.has_resource:
        if info.num_seeds > 0:
            return V_OK
        # tracker 报了人但一个也没连上：端口/网络问题，稍等也可能自愈
        return V_UNREACHABLE
    # 没有人做种
    real = r.trackers_real
    if real and r.trackers_ok == 0 and r.trackers_pending == 0 and not r.dht_working:
        return V_TRACKER_DEAD
    if not real and not r.dht_working:
        return V_TRACKER_DEAD
    return V_NO_SOURCE


async def check(
    qb: QBittorrent, qb_hash: str, *, transfer: Optional[dict[str, Any]] = None
) -> HealthReport:
    """对 qB 里某个 hash 做一次体检。任何单项查询失败都只降级，不影响整体结论。"""
    report = HealthReport(qb_hash=qb_hash)
    if not qb_hash:
        report.verdict = V_MISSING
        report.notes.append("任务还没有绑定 qB 条目（hash 为空）")
        return report

    try:
        info = await qb.torrent_state(qb_hash)
    except Exception as exc:
        report.error = util.redact(str(exc))
        report.verdict = V_MISSING
        report.notes.append(f"读取 qB 状态失败：{report.error}")
        return report
    if info is None:
        report.verdict = V_MISSING
        return report

    report.name = info.name
    report.state = info.state
    report.progress = info.progress
    report.totals = info.size
    report.dlspeed = info.dlspeed
    report.seeds_connected = info.num_seeds
    report.seeds_reported = max(info.num_complete, info.num_seeds)
    report.leechers = max(info.num_incomplete, info.num_leechs)
    report.availability = info.availability

    # tracker 明细：只有 qB 自己那套状态，不必逐条重试
    try:
        rows = await qb.trackers(qb_hash)
    except Exception as exc:
        report.notes.append(f"读取 tracker 状态失败：{util.redact(str(exc))}")
        rows = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        line = TrackerLine(
            url=str(row.get("url", "")),
            status=int(row.get("status", 0) or 0),
            seeds=int(row.get("num_seeds", 0) or 0),
            peers=int(row.get("num_peers", 0) or 0),
            leeches=int(row.get("num_leeches", 0) or 0),
            msg=str(row.get("msg", "") or ""),
        )
        report.trackers.append(line)
        report.seeds_reported = max(report.seeds_reported, line.seeds)
        report.leechers = max(report.leechers, line.leeches)

    if transfer is None:
        try:
            transfer = await qb.transfer_info()
        except Exception as exc:
            report.notes.append(f"读取 qB 传输状态失败：{util.redact(str(exc))}")
            transfer = {}
    if isinstance(transfer, dict):
        report.connection_status = str(transfer.get("connection_status", "") or "")
        report.dht_nodes = int(transfer.get("dht_nodes", 0) or 0)
        report.global_dl = int(transfer.get("dl_info_speed", 0) or 0)

    report.verdict = _classify(report, info)

    # 互补事实：避免"报告 0 做种但 qB 正在从 DHT 拉"被误判成无资源
    if report.verdict == V_NO_SOURCE:
        if report.availability > 0:
            report.notes.append(
                f"已有部分分片可用（{report.availability:.2f}），说明至少曾连到过做种者"
            )
        if info.state in ("stalledDL", "forcedDL") and info.dlspeed == 0 and report.seeds_connected == 0:
            report.notes.append("已进入 stalledDL：元数据在，但当前没有任何可连的对等端")
    return report


def missing_trackers(report: HealthReport, public: list[str]) -> list[str]:
    """种子自己没带、且 qB 也没在用的公共 tracker（用于一次性补齐）。"""
    known = {t.url.lower() for t in report.trackers}
    return [u for u in public if u.lower() not in known]


def format_no_speed_advice(report: HealthReport) -> str:
    """给 worker 失败原因用的一句话（不含明细，明细走通知）。"""
    if report.verdict == V_METADATA:
        return "元数据获取失败"
    if report.verdict == V_TRACKER_DEAD:
        return "tracker 全部连不上"
    if report.verdict == V_UNREACHABLE:
        return "tracker 有做种者但本机连不上（端口/网络）"
    if report.verdict == V_NO_SOURCE:
        return "全网 0 做种者（无资源可下）"
    return report.title


def safe_transfer(report: Optional[HealthReport]) -> Optional[dict]:
    return None if report is None else {"connection_status": report.connection_status}


__all__ = [
    "HealthReport",
    "TrackerLine",
    "check",
    "missing_trackers",
    "format_no_speed_advice",
    "VERDICT_TITLES",
    "VERDICT_ADVICE",
    "V_MISSING",
    "V_ERROR",
    "V_COMPLETED",
    "V_METADATA",
    "V_QUEUED",
    "V_OK",
    "V_UNREACHABLE",
    "V_TRACKER_DEAD",
    "V_NO_SOURCE",
]
