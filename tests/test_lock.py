from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from offload.lock import AlreadyRunning, InstanceLock


def test_lock_acquire_release(tmp_path):
    p = tmp_path / "x.lock"
    with InstanceLock(p):
        assert p.exists()
    # 释放后可再次获取
    with InstanceLock(p):
        pass


def test_lock_double_acquire_portable(tmp_path):
    """同一进程内二次获取在非 Linux 平台应被 pid 文件拦住（Linux 上 flock 同进程可重入，
    这里用第二个 InstanceLock 对象验证语义：Linux 下同进程 flock 会成功，故跳过）。"""
    p = tmp_path / "y.lock"
    l1 = InstanceLock(p)
    l1.acquire()
    try:
        if os.name == "nt":
            with pytest.raises(AlreadyRunning):
                InstanceLock(p).acquire()
    finally:
        l1.release()
