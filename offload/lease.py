"""跨机器单实例租约：两台 VPS 共用同一个 bot token 时的互斥。

为什么需要：两台机器都跑 `offload run` 时
- Telegram 的 getUpdates 会被两边抢（409 Conflict），同一个 chat 发的磁力
  可能被任意一台处理，2 条回复、2 个任务；
- 网盘上会出现两份同名目录，qB/DB 也都各自一份，状态彻底分叉。
Telegram 侧（同一个 token）没有任何"当前谁在跑"的可读状态，所以仲裁只能放在
两台机器**必然共享**的资源上：网盘的 `remote_dir`。

规则 —— **最后写入者独占**（正好对应"换了新 VPS，旧的要停"）：
1. 启动时写入本机租约（实例 id + 主机名 + 启动时间），随后短暂复查一次：
   若已被同时启动的另一台覆盖，则本机让步（`LeaseConceded`）；
2. 运行中每隔 `check_interval_sec` 读一次租约，发现不是自己的 → 本机标记
   "已被接管"并退出（exit 4，systemd 的 `RestartPreventExitStatus=4` 让它不再被拉起）；
3. 被接管过的机器重启时直接拒绝启动，直到人工执行 `offload lease --clear`
   ——否则两台机器会在"重启风暴"里反复抢，每次抢都把另一台踢掉。

失败策略：**读取失败一律不判死**（网盘抖动不能把正在下载的机器停掉），
只有成功读到"别人的租约"才让步。上传关闭（`dav=None`）时没有共享点，
只能靠 `TelegramConflictError` 兜底，见 `__main__.py`。
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
import socket
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Optional

from . import util

LOG = logging.getLogger("offload.lease")

# 租约文件所在目录**不能**用点号开头：部分网盘（坚果云等）禁止隐藏目录，
# 这样的 PUT 会稳定返回 5xx，租约永远写不进去。
LEASE_DIR = "offload-cluster"
LEASE_FILE = "instance.json"
DEFAULT_LEASE_PATH = f"{LEASE_DIR}/{LEASE_FILE}"

# 启动时写完租约后等多久复查：两台机器几乎同时启动时，让最后写入者定胜负
DEFAULT_SETTLE_SEC = 3.0


class LeaseConceded(RuntimeError):
    """本机写入后复查发现租约已属于别的实例（同时启动的竞态）。"""

    def __init__(self, other: "Lease") -> None:
        self.other = other
        super().__init__(f"另一台机器（{other.host}）已接管租约")


# ---------------------------------------------------------------- lease record


@dataclass(frozen=True)
class Lease:
    instance: str
    host: str
    started_at: float
    version: int = 1

    def to_text(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=False, indent=2) + "\n"

    @classmethod
    def parse(cls, text: object) -> Optional["Lease"]:
        """宽松解析：坏内容一律当"没有租约"，不能因为一个脏文件就拒绝启动。"""
        if isinstance(text, (bytes, bytearray)):
            text = text.decode("utf-8", "replace")
        if not isinstance(text, str) or not text.strip():
            return None
        try:
            raw = json.loads(text)
        except ValueError:
            return None
        if not isinstance(raw, dict):
            return None
        instance = str(raw.get("instance") or "").strip()
        if not instance:
            return None
        try:
            started_at = float(raw.get("started_at") or 0.0)
        except (TypeError, ValueError):
            started_at = 0.0
        return cls(
            instance=instance,
            host=str(raw.get("host") or "?"),
            started_at=started_at,
        )


@dataclass
class LocalState:
    """本机身份 + "已被接管"标记；存在 `data/` 下，不进备份（换机就该是新的身份）。

    身份优先用 `/etc/machine-id`（重启不变、每台机器唯一）；没有时退回
    `data/cluster.json` 里持久化的随机码。两种情况下克隆整机镜像并连同
    `data/` 一起拷走都无法区分 —— 那种情况请显式配 `[cluster] instance_id`。
    """

    instance: str
    host: str
    token: str = ""
    defeated_at: float = 0.0
    defeated_by: str = ""
    defeated_host: str = ""

    @property
    def defeated(self) -> bool:
        return self.defeated_at > 0

    # -------------------------------------------------- persistence
    @classmethod
    def load(cls, path: str | os.PathLike, *, instance_override: str = "") -> "LocalState":
        host = socket.gethostname() or "?"
        raw: dict = {}
        try:
            data = json.loads(Path(path).read_text(encoding="utf-8"))
            if isinstance(data, dict):
                raw = data
        except (OSError, ValueError):
            raw = {}

        token = str(raw.get("token") or "").strip() or secrets.token_hex(8)
        instance = instance_override.strip() or str(raw.get("instance") or "").strip()
        if not instance:
            mid = _machine_id()
            instance = mid[:16] if mid else token[:16]

        def _num(key: str) -> float:
            try:
                return float(raw.get(key) or 0.0)
            except (TypeError, ValueError):
                return 0.0

        return cls(
            instance=instance,
            host=str(raw.get("host") or host),
            token=token,
            defeated_at=_num("defeated_at"),
            defeated_by=str(raw.get("defeated_by") or ""),
            defeated_host=str(raw.get("defeated_host") or ""),
        )

    def save(self, path: str | os.PathLike) -> None:
        """原子写：先写 .tmp 再 replace，避免断电留下半截 JSON。"""
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(p.name + ".tmp")
        payload = {
            "instance": self.instance,
            "host": self.host,
            "token": self.token,
            "defeated_at": self.defeated_at,
            "defeated_by": self.defeated_by,
            "defeated_host": self.defeated_host,
        }
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, p)

    def mark_defeated(self, other: Lease) -> None:
        self.defeated_at = time.time()
        self.defeated_by = other.instance
        self.defeated_host = other.host

    def clear_defeated(self) -> None:
        self.defeated_at = 0.0
        self.defeated_by = ""
        self.defeated_host = ""


def _machine_id() -> str:
    for p in ("/etc/machine-id", "/var/lib/dbus/machine-id"):
        try:
            text = Path(p).read_text(encoding="utf-8").strip()
        except OSError:
            continue
        if text:
            return text
    return ""


# ---------------------------------------------------------------- remote lease


class ClusterLease:
    """读写网盘上的租约文件。

    路径是**完整远端路径**（不含 `webdav.remote_dir`）：两台机器的 remote_dir
    可能被配成不同值，那样各自读写的就不是同一个文件，"谁在跑"永远对不上。
    """

    def __init__(self, dav: object, path: str = DEFAULT_LEASE_PATH) -> None:
        self.dav = dav
        self.path = "/" + (path or DEFAULT_LEASE_PATH).strip("/") or f"/{DEFAULT_LEASE_PATH}"

    @property
    def directory(self) -> str:
        return self.path.rsplit("/", 1)[0] if "/" in self.path else ""

    async def read(self) -> Optional[Lease]:
        text = await self.dav.fetch(self.path, limit=8192)  # type: ignore[attr-defined]
        return Lease.parse(text)

    async def ensure_dir(self) -> None:
        """逐级建目录（405/409 的"已存在"由 `mkcol` 内部兼容）。"""
        cur = ""
        for seg in self.directory.split("/"):
            if not seg:
                continue
            cur += "/" + seg
            await self.dav.mkcol(cur)  # type: ignore[attr-defined]

    async def write(self, lease: Lease) -> None:
        await self.ensure_dir()
        await self.dav.put_bytes(  # type: ignore[attr-defined]
            self.path,
            lease.to_text().encode("utf-8"),
            content_type="application/json",
        )


# ---------------------------------------------------------------- acquire / watch


async def acquire(
    lease_ctl: ClusterLease,
    me: Lease,
    *,
    settle_sec: float = DEFAULT_SETTLE_SEC,
) -> Optional[Lease]:
    """写入本机租约，返回被顶替的旧租约（没有则 None）；输掉同时启动的竞态 → 抛。

    读旧租约失败只是拿不到"原机器是谁"，不影响接管（网盘抖动时照样能启动）。
    """
    previous: Optional[Lease] = None
    try:
        previous = await lease_ctl.read()
    except Exception as exc:
        LOG.warning("读取旧租约失败（按无租约继续）：%s", util.redact(str(exc)))

    await lease_ctl.write(me)

    if settle_sec > 0:
        await asyncio.sleep(settle_sec)
        try:
            current = await lease_ctl.read()
        except Exception as exc:
            # 复查读不到就当自己持有：写已经成功了，没必要因为一次读失败就停服
            LOG.warning("复查租约失败（按自己持有继续）：%s", util.redact(str(exc)))
            return previous
        if current is not None and current.instance != me.instance:
            raise LeaseConceded(current)
    return previous


async def watch(
    lease_ctl: ClusterLease,
    me: Lease,
    *,
    interval_sec: float = 120.0,
) -> Lease:
    """阻塞直到租约不再属于本机，返回对方的租约；被取消即停止。

    只读不写：运行期绝不重写租约，否则"旧机器的心跳"会把新机器刚写的租约
    覆盖掉，抢回所有权（最后写入者独占的语义就反了）。
    """
    interval = max(15.0, float(interval_sec))
    failures = 0
    while True:
        await asyncio.sleep(interval)
        try:
            other = await lease_ctl.read()
        except Exception as exc:
            failures += 1
            # 网盘长时间读不到也只提醒、不停服（fail-open）：不能因为读租约失败
            # 把一台正在下载的机器停掉。降频日志，别刷满 journald。
            if failures == 1 or failures % 10 == 0:
                LOG.warning(
                    "读取跨机器租约失败（继续运行，已连续 %d 次）：%s",
                    failures, util.redact(str(exc)),
                )
            continue
        failures = 0
        if other is not None and other.instance != me.instance:
            return other
