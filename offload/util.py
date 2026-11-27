"""通用工具：日志、脱敏、格式化、文件系统操作。"""

from __future__ import annotations

import logging
import os
import re
import shutil
import sys
import time
from pathlib import Path
from typing import Iterable, Optional

LOG = logging.getLogger("offload")

_MAGNET_RE = re.compile(r"magnet:\?[^\s\"'<>]+", re.IGNORECASE)
_TOKEN_RE = re.compile(r"([0-9]{5,10}):([A-Za-z0-9_-]{20,})")


def setup_logging(level: str = "INFO") -> None:
    """journald 友好：带 ISO 本地时间前缀、单行、无颜色。

    同时给 root handler 装脱敏过滤器——任何模块用 %s 拼进来的磁力/token 都会被抹掉，
    不必依赖每个调用点手动 redact()。
    """
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="[%(asctime)s] %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        stream=sys.stdout,
    )
    install_redaction()
    # aiohttp / aiogram 的 debug 日志太吵
    for noisy in ("aiogram.event", "aiohttp.access", "asyncio"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


class RedactingFilter(logging.Filter):
    """对已格式化的消息做脱敏，再交给 formatter。"""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            message = record.getMessage()
        except Exception:
            return True
        redacted = redact(message)
        if redacted != message:
            record.msg = redacted
            record.args = ()
        return True


_REDACTION_INSTALLED = False


def install_redaction(logger: Optional[logging.Logger] = None) -> None:
    """给指定 logger（默认 root）的所有 handler 挂脱敏过滤器（幂等）。"""
    global _REDACTION_INSTALLED
    target = logger if logger is not None else logging.getLogger()
    handlers = target.handlers
    if target is logging.getLogger():
        if _REDACTION_INSTALLED:
            return
        _REDACTION_INSTALLED = True
        handlers = logging.getLogger().handlers
    for h in handlers:
        if not any(isinstance(f, RedactingFilter) for f in h.filters):
            h.addFilter(RedactingFilter())


def redact(text: str) -> str:
    """把磁力链接、bot token 从日志/通知里抹掉敏感部分。"""
    if not text:
        return text

    def _magnet(m: re.Match) -> str:
        raw = m.group(0)
        dn = ""
        mdn = re.search(r"&dn=([^&]+)", raw)
        if mdn:
            dn = mdn.group(1)[:60]
        mhash = re.search(r"btih:([0-9a-fA-F]{6,})", raw)
        tail = f" btih:{mhash.group(1)[:8]}…" if mhash else ""
        return f"magnet:<{len(raw)} 字符>{tail}" + (f" dn={dn}" if dn else "")

    text = _MAGNET_RE.sub(_magnet, text)
    text = _TOKEN_RE.sub(lambda m: f"{m.group(1)}:***", text)
    return text


def fmt_bytes(n: Optional[float]) -> str:
    if not n or n <= 0:
        return "0B"
    units = ("B", "KB", "MB", "GB", "TB")
    v = float(n)
    for u in units:
        if v < 1024 or u == units[-1]:
            return f"{v:.0f}{u}" if u == "B" else f"{v:.1f}{u}"
        v /= 1024
    return f"{v:.1f}TB"


def fmt_speed(n: Optional[float]) -> str:
    return f"{fmt_bytes(n)}/s" if n else "0B/s"


def fmt_eta(seconds: Optional[float]) -> str:
    if seconds is None or seconds <= 0 or seconds > 86400 * 30:
        return "—"
    s = int(seconds)
    if s < 60:
        return f"{s}s"
    if s < 3600:
        return f"{s // 60}m{s % 60:02d}s"
    if s < 86400:
        return f"{s // 3600}h{(s % 3600) // 60:02d}m"
    return f"{s // 86400}d"


def pct(done: float, total: float) -> str:
    if not total:
        return "0%"
    return f"{min(100.0, done * 100.0 / total):.1f}%"


def fmt_duration(seconds: Optional[float]) -> str:
    """已经把时间/剩余时间：12s / 5m10s / 3h20m / 1d5h。"""
    if seconds is None or seconds < 0:
        return "—"
    s = int(seconds)
    if s < 60:
        return f"{s}s"
    if s < 3600:
        return f"{s // 60}m{s % 60:02d}s"
    if s < 86400:
        return f"{s // 3600}h{(s % 3600) // 60:02d}m"
    return f"{s // 86400}d{(s % 86400) // 3600}h"


def disk_usage_mb(path: str | os.PathLike) -> Optional[tuple[int, int, int]]:
    """(总量, 已用, 剩余) MB；取不到返回 None（UI 降级显示，不阻断）。"""
    try:
        usage = shutil.disk_usage(str(path))
    except Exception:
        return None
    return (
        int(usage.total / (1024 * 1024)),
        int(usage.used / (1024 * 1024)),
        int(usage.free / (1024 * 1024)),
    )


def now_ms() -> int:
    return int(time.time() * 1000)


def sleep_s(seconds: float):
    import asyncio

    return asyncio.sleep(seconds)


def free_disk_mb(path: str | os.PathLike) -> Optional[int]:
    """剩余磁盘 MB；取不到返回 None（不阻断流程，只告警）。"""
    try:
        st = os.statvfs(str(path)) if hasattr(os, "statvfs") else None
        if st:
            return int(st.f_bavail * st.f_frsize / (1024 * 1024))
    except Exception:
        pass
    try:
        usage = shutil.disk_usage(str(path))
        return int(usage.free / (1024 * 1024))
    except Exception:
        return None


def walk_files(root: str | os.PathLike) -> list[tuple[str, str, int]]:
    """递归列出普通文件 → [(绝对路径, 相对路径(posix), 大小)]，跳过 qB 临时文件。"""
    root_p = Path(root)
    out: list[tuple[str, str, int]] = []
    if not root_p.exists():
        return out
    for dirpath, _dirnames, filenames in os.walk(root_p):
        for name in filenames:
            abs_p = Path(dirpath) / name
            try:
                if abs_p.is_symlink() or not abs_p.is_file():
                    continue
                size = abs_p.stat().st_size
            except OSError:
                continue
            rel = abs_p.relative_to(root_p).as_posix()
            if is_temp_file(rel):
                continue
            out.append((str(abs_p), rel, size))
    out.sort(key=lambda x: x[1])
    return out


_TEMP_SUFFIXES = (".!qB", ".parts", ".part", ".aria2", ".!ut", ".tmp")


def is_temp_file(rel: str) -> bool:
    """qBittorrent / 其他下载器的未完成临时文件，永远不要上传。"""
    low = rel.lower()
    return any(low.endswith(s.lower()) for s in _TEMP_SUFFIXES) or "/.pad/" in low


def safe_rmtree(root: str | os.PathLike, target: str | os.PathLike) -> None:
    """删除目录，但目标必须严格位于 root 之下（防误删下载根/系统目录）。"""
    root_r = Path(root).resolve()
    target_r = Path(target).resolve()
    if target_r == root_r or root_r not in target_r.parents:
        raise ValueError(f"拒绝删除越界路径: {target_r}（根目录 {root_r}）")
    shutil.rmtree(target_r, ignore_errors=False)


def unique_name(base: str, taken: Iterable[str]) -> str:
    """目录重名时追加 (2) (3)。"""
    taken_l = {t.lower() for t in taken}
    if base.lower() not in taken_l:
        return base
    for i in range(2, 1000):
        cand = f"{base} ({i})"
        if cand.lower() not in taken_l:
            return cand
    return f"{base} ({now_ms()})"


def remove_torrent_source(source: str, data_dir: str) -> bool:
    """删掉 bot 落盘的 .torrent（只认 data_dir/torrents 下的文件，防越界）。"""
    try:
        torrents_dir = (Path(data_dir) / "torrents").resolve()
        p = Path(source).resolve()
    except (OSError, ValueError):
        return False
    if torrents_dir not in p.parents or not p.is_file():
        return False
    try:
        p.unlink()
        return True
    except OSError:
        return False


def sweep_torrent_sources(data_dir: str, keep_paths: Iterable[str], *, min_age_sec: int = 3600) -> int:
    """清掉没人引用的种子副本（终态任务记录被清理后会留下孤儿文件）。

    - 只动 data_dir/torrents 下的文件
    - keep_paths：仍被任务引用的路径
    - 只删 min_age_sec 之前的文件（避免误删刚收到还没登记的那一瞬间）
    """
    torrents_dir = Path(data_dir) / "torrents"
    if not torrents_dir.is_dir():
        return 0
    keep = {str(Path(p).resolve()) for p in keep_paths if p}
    now = time.time()
    removed = 0
    for p in torrents_dir.iterdir():
        try:
            if not p.is_file() or str(p.resolve()) in keep:
                continue
            if now - p.stat().st_mtime < min_age_sec:
                continue
            p.unlink()
            removed += 1
        except OSError:
            continue
    return removed
