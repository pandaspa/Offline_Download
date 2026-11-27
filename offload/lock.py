"""单实例锁：防止同一台机器上跑两个 offload 进程（会导致 Telegram getUpdates 409）。

用 fcntl.flock（Linux）；非 Linux 平台退化为 pid 文件检测，便于 Windows 上跑测试。
"""

from __future__ import annotations

import errno
import os
from pathlib import Path


class AlreadyRunning(RuntimeError):
    pass


class InstanceLock:
    def __init__(self, path: str | os.PathLike) -> None:
        self.path = Path(path)
        self._fh = None
        self._pid_file: Path | None = None

    def __enter__(self) -> "InstanceLock":
        self.acquire()
        return self

    def __exit__(self, *_exc) -> None:
        self.release()

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        try:
            import fcntl
        except ImportError:  # Windows / 测试环境
            self._acquire_portable()
            return
        fh = open(self.path, "a+")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            fh.close()
            if exc.errno in (errno.EACCES, errno.EAGAIN):
                raise AlreadyRunning(
                    f"已有 offload 进程在运行（锁文件 {self.path}）。"
                    "同一 bot token 双跑会让 Telegram 更新互相抢，请先停旧进程。"
                ) from exc
            raise
        self._fh = fh
        fh.seek(0)
        fh.truncate()
        fh.write(str(os.getpid()))
        fh.flush()

    def _acquire_portable(self) -> None:
        self._pid_file = self.path.with_suffix(self.path.suffix + ".pid")
        if self._pid_file.exists():
            try:
                old = int(self._pid_file.read_text().strip() or "0")
            except ValueError:
                old = 0
            if old and _pid_alive(old):
                raise AlreadyRunning(f"已有进程（pid {old}）持有锁 {self.path}")
        # 和 Linux 分支一样留下锁文件本身，便于从外部观察"锁被持有"
        self.path.touch(exist_ok=True)
        self._pid_file.write_text(str(os.getpid()))

    def release(self) -> None:
        if self._fh is not None:
            try:
                import fcntl

                fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
            except Exception:
                pass
            self._fh.close()
            self._fh = None
        if self._pid_file is not None:
            try:
                if self._pid_file.read_text().strip() == str(os.getpid()):
                    self._pid_file.unlink()
            except OSError:
                pass
            self._pid_file = None


def _pid_alive(pid: int) -> bool:
    if hasattr(os, "kill"):
        try:
            os.kill(pid, 0)
            return True
        except OSError:
            return False
    return False
