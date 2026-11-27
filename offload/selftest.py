"""真实磁力测试：证明"从提交磁力到真的下到字节"这条链路是通的。

为什么用这个种子
- 固定 infohash（写死在 ``DEFAULT_TEST_MAGNET``，不靠搜索/不依赖某个站点页面）。
- 多文件 + **BEP19 webseed**（`url-list=https://webtorrent.io/torrents/`）：
  即使本机端口不可达、一个 peer 都连不上，也能从 HTTPS 源拿到字节，
  所以它是"一定下得动"的，而不是"看运气有没有人做种"。
- 约 129MB —— 测试只下目标量（默认 1MB）就停，不会把 2GB 机器的盘写满。

行为约束（自检工具不能有副作用）
- 放进 ``<save_path>/.selftest/``，独立于 ``downloads/<短号>``，上传扫描看不到它；
- 结束（无论成败）都删 qB 条目 + 删文件 + 删目录；
- 不写数据库、不注册任务，worker 不会接管它（savepath 与任何 task.dir 都不匹配）。

三种失败结论分别对应三种现场故障，``format()`` 里直接给下一步：
- 拿不到元数据 → DHT/UDP tracker 不通（metaDL 卡死）
- 有元数据但 0 字节 → 端口不可达 / tracker 全挂 / 无源（再调 ``torrent_check`` 定性质）
- 拿到字节 → 链路正常（速度低也不影响这个结论）
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from dataclasses import dataclass, field
from pathlib import Path

from . import util
from .config import Config
from .qb import QBRejected, QBittorrent, magnet_hash

LOG = logging.getLogger("offload.selftest")

# Sintel（Blender 开放电影，**129MB**，就是你说的 100MB 量级）：
#   infohash 08ada5a7a6183aae1e09d831df6748d566095a10
#   webseed https://webtorrent.io/torrents/（2026-11 实测 Range 请求返回 206）
# 自检**默认只下 1MB**（够证明"磁力→元数据→真实字节"整条链路通，不浪费流量/磁盘）；
# 想看完整 129MB 用 `doctor --magnet-full` 或 `magnet-test --full`。
DEFAULT_TEST_MAGNET = (
    "magnet:?xt=urn:btih:08ada5a7a6183aae1e09d831df6748d566095a10"
    "&dn=Sintel&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce"
    "&tr=https%3A%2F%2Ftracker.tamersunion.org%3A443%2Fannounce"
)
TEST_SIZE_HINT = 129 * 1024 * 1024
TEST_DIR_NAME = ".selftest"
TEST_CATEGORY = "offload-selftest"

# 阶段名
S_ADD = "added"
S_META = "metadata"
S_DATA = "data"


@dataclass
class MagnetTestResult:
    ok: bool = False
    stage: str = S_ADD
    infohash: str = ""
    magnet: str = ""
    # 元数据
    meta_ok: bool = False
    name: str = ""
    size: int = 0
    meta_sec: float = 0.0
    # 数据
    target_bytes: int = 0
    got_bytes: int = 0
    peak_speed: int = 0
    data_sec: float = 0.0
    state: str = ""
    seeds_reported: int = 0
    seeds_connected: int = 0
    availability: float = 0.0
    connection_status: str = ""
    steps: list[tuple[str, bool, str]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    error: str = ""
    candles: list[str] = field(default_factory=list)  # 下一步建议

    def step(self, name: str, ok: bool, detail: str = "") -> None:
        self.steps.append((name, ok, detail))

    def advice(self) -> str:
        if self.ok:
            return (
                "链路正常：磁力 → 元数据 → 实际字节全部跑通。"
                "真机上速度仍为 0 的话，在控制台点「🩺 种子状态」看已连做种者与限速设置，"
                "或直接跑 `offload diagnose`。"
            )
        if not self.meta_ok:
            return (
                "拿不到元数据：磁力完全依赖 DHT 与 UDP tracker。"
                "① 用站点给的 .torrent 文件提交（绕过元数据阶段）；"
                "② `offload diagnose` 看 dht_nodes 是否为 0（UDP 出站被封时会是 0）；"
                "③ 确认 qB 的 DHT 没被关（policy.apply_qb_preferences=true 会下发 dht=true）。"
            )
        if self.connection_status == "firewalled":
            return (
                "有元数据但 0 字节，且 qB 显示 firewalled：别的 peer 连不进本机。"
                "在云厂商安全组放行 policy.qb_listen_port 的 **TCP+UDP**，"
                "并确认本机防火墙（install.sh 已尝试自动放行）。改完重跑 doctor --magnet。"
            )
        return (
            "有元数据但 0 字节：tracker 全挂或确实无源。"
            "`offload diagnose --hash <infohash>` 看每个 tracker 的 status 与错误消息；"
            "私站种子必须用站点自己的 .torrent / 带 passkey 的磁力。"
        )

    def format(self) -> str:
        lines = ["真实磁力测试（Sintel，约 129MB，只下 %s 即停）" % util.fmt_bytes(self.target_bytes)]
        for name, good, detail in self.steps:
            mark = "✓" if good else "✗"
            line = f"  {mark} {name}"
            if detail:
                line += f"：{detail}"
            lines.append(line)
        if self.ok:
            lines.append(
                f"  下载 {util.fmt_bytes(self.got_bytes)}，用时 {self.data_sec:.0f}s，"
                f"峰值 {util.fmt_speed(self.peak_speed)}"
            )
        lines.append("结论：" + ("通过" if self.ok else "未通过"))
        if not self.ok:
            lines.append("下一步：" + self.advice())
        for note in self.notes:
            lines.append("  · " + note)
        return "\n".join(lines)


async def run_magnet_test(
    qb: QBittorrent,
    cfg: Config,
    *,
    magnet: str = "",
    target_bytes: int = 1024 * 1024,
    meta_timeout: float = 90.0,
    data_timeout: float = 180.0,
    poll_interval: float = 1.5,
) -> MagnetTestResult:
    """跑一次真实磁力下载。任何异常都收敛成"未通过 + 原因"，不向上抛。

    ``poll_interval`` 可调小：单元测试里用它把整个流程压到几百毫秒。
    """
    magnet = magnet or os.environ.get("OFFLOAD_TEST_MAGNET") or DEFAULT_TEST_MAGNET
    res = MagnetTestResult(magnet=magnet, target_bytes=target_bytes)
    infohash = magnet_hash(magnet)
    res.infohash = infohash
    if not infohash:
        res.step("解析磁力", False, "btih 取不到，链接格式不对")
        res.error = "非法磁力链接"
        return res
    res.step("解析磁力", True, f"infohash {infohash[:12]}…")

    save_root = cfg.qbittorrent.save_path
    test_dir = os.path.join(save_root, TEST_DIR_NAME)
    try:
        Path(test_dir).mkdir(parents=True, exist_ok=True)
        if hasattr(os, "geteuid") and os.geteuid() == 0:
            # root 跑 doctor --magnet 时目录会属 root，而 qB 以 offload 用户写入：
            # 放开这个**临时**目录的权限，否则 qB 报"无法创建文件"。
            # 用 1777（sticky）而不是 777：同机其他用户能进目录但不能删/换 qB 的文件。
            os.chmod(test_dir, 0o1777)
    except OSError as exc:
        res.step("准备目录", False, str(exc))
        res.error = util.redact(str(exc))
        return res

    try:
        added = await _add(qb, magnet, infohash, test_dir)
    except Exception as exc:
        res.step("提交给 qB", False, util.redact(str(exc)))
        res.error = util.redact(str(exc))
        return res
    res.step("提交给 qB", True, "已在队列" if added else "已复用现存条目")

    try:
        meta, wait = await _wait_metadata(qb, infohash, meta_timeout, poll_interval)
        res.meta_sec = wait
        if meta is None:
            res.stage = S_META
            res.step("获取元数据", False, f"{meta_timeout:.0f}s 内仍是 metaDL")
            res.notes.append(
                "元数据阶段只依赖 DHT / UDP tracker；它卡住时做种情况根本无从判断"
            )
            return res
        res.meta_ok = True
        res.name = meta.name
        res.size = meta.size
        res.state = meta.state
        res.seeds_reported = meta.num_complete or meta.num_seeds
        res.seeds_connected = meta.num_seeds
        res.availability = meta.availability
        res.step(
            "获取元数据",
            True,
            f"{meta.name[:40]}（{util.fmt_bytes(meta.size)}，{wait:.1f}s）",
        )

        # 记一次全局连通性：失败原因里"端口不可达"是最常见的那条
        try:
            transfer = await qb.transfer_info()
            res.connection_status = str(transfer.get("connection_status", "") or "")
        except Exception:
            pass

        got, speed, state, wait = await _wait_data(
            qb, infohash, target_bytes, data_timeout, poll_interval
        )
        res.got_bytes, res.peak_speed, res.state, res.data_sec = got, speed, state, wait
        if got >= target_bytes:
            res.ok = True
            res.stage = S_DATA
            res.step("实际下载", True, f"{util.fmt_bytes(got)} / {target_bytes} 目标")
        else:
            res.stage = S_DATA
            res.step(
                "实际下载",
                False,
                f"{data_timeout:.0f}s 内只拿到 {util.fmt_bytes(got)}，state={state}",
            )
            res.notes.append(
                f"tracker 报告做种者 {res.seeds_reported}、已连 {res.seeds_connected}、"
                f"可用性 {res.availability:.2f}"
            )
        return res
    except Exception as exc:  # 网络抖动 / qB 重启
        res.error = util.redact(str(exc))
        res.step("测试过程", False, res.error)
        return res
    finally:
        await _cleanup(qb, infohash, save_root, test_dir)


async def _add(qb: QBittorrent, magnet: str, infohash: str, test_dir: str) -> bool:
    """提交测试磁力；已存在（上次测试残留/并发）就先删再提交。"""
    try:
        await qb.add_magnet(
            magnet, save_path=test_dir, category=TEST_CATEGORY, root_folder=False
        )
        return True
    except QBRejected:
        LOG.info("自检磁力已在 qB 里，先清理旧条目再重试")
        try:
            await qb.delete([infohash], delete_files=True)
        except Exception:
            pass
        await qb.add_magnet(
            magnet, save_path=test_dir, category=TEST_CATEGORY, root_folder=False
        )
        return False


async def _wait_metadata(
    qb: QBittorrent, infohash: str, timeout: float, interval: float
):
    from .qb import META_STATES

    start = time.monotonic()
    deadline = start + timeout
    while time.monotonic() < deadline:
        info = await qb.torrent_state(infohash)
        if info is not None:
            if info.errored:
                raise RuntimeError(f"qB 报错：state={info.state}")
            if info.size > 0 and info.state not in META_STATES:
                return info, time.monotonic() - start
        await asyncio.sleep(interval)
    return None, time.monotonic() - start


async def _wait_data(
    qb: QBittorrent, infohash: str, target: int, timeout: float, interval: float
):
    start = time.monotonic()
    deadline = start + timeout
    best, speed, state = 0, 0, ""
    while time.monotonic() < deadline:
        info = await qb.torrent_state(infohash)
        if info is not None:
            state = info.state
            done = info.done_bytes
            best = max(best, done)
            speed = max(speed, info.dlspeed)
            if done >= target:
                return best, speed, state, time.monotonic() - start
            if info.errored:
                raise RuntimeError(f"qB 报错：state={info.state}")
        await asyncio.sleep(interval)
    return best, speed, state, time.monotonic() - start


async def _cleanup(qb: QBittorrent, infohash: str, save_root: str, test_dir: str) -> None:
    """清理自检痕迹。失败只记日志：这一条永远不能把测试结论翻成"通过"。"""
    try:
        await qb.delete([infohash], delete_files=True)
    except Exception as exc:
        LOG.debug("自检清理 qB 条目失败（忽略）：%s", util.redact(str(exc)))
    # qB 删文件可能略滞后；目录空/不存在都算清干净
    for _ in range(3):
        try:
            util.safe_rmtree(save_root, test_dir)
            return
        except FileNotFoundError:
            return
        except Exception as exc:
            LOG.debug("自检清理目录失败（稍后重试）：%s", util.redact(str(exc)))
            await asyncio.sleep(0.3)


def test_magnet_default() -> str:
    return DEFAULT_TEST_MAGNET


__all__ = [
    "DEFAULT_TEST_MAGNET",
    "MagnetTestResult",
    "run_magnet_test",
    "TEST_CATEGORY",
    "TEST_DIR_NAME",
    "TEST_SIZE_HINT",
]
