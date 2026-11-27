from __future__ import annotations

import os
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from offload import db as D  # noqa: E402


@pytest.fixture()
def store(tmp_path):
    s = D.DB(tmp_path / "t.db")
    yield s
    s.close()


def test_schema_and_runtime(store):
    assert store.get_runtime("schema_version") == str(D.SCHEMA_VERSION)
    store.set_runtime("k", "v")
    assert store.get_runtime("k") == "v"


def test_task_lifecycle(store):
    t = store.create_task(chat_id=1, kind=D.KIND_MAGNET, source="magnet:?xt=urn:btih:abc")
    assert t.status == D.PENDING and t.code and len(t.code) == 6
    t2 = store.set_status(t.id, D.DOWNLOADING)
    assert t2.started_at > 0
    store.update_task(t.id, qb_hash="abc", name="Show")
    t4 = store.set_status(t.id, D.DONE)
    assert t4.finished_at > 0
    assert store.get_task_by_code(t.code).status == D.DONE


def test_codes_unique(store):
    seen = {store.create_task(chat_id=1, kind=D.KIND_MAGNET, source="x").code for _ in range(200)}
    assert len(seen) == 200


def test_status_validation(store):
    t = store.create_task(chat_id=1, kind=D.KIND_MAGNET, source="x")
    with pytest.raises(D.DBError):
        store.set_status(t.id, "bogus")
    with pytest.raises(D.DBError):
        store.update_task(t.id, nonsense=1)


def test_files_roundtrip_and_preserve_marks(store):
    t = store.create_task(chat_id=1, kind=D.KIND_MAGNET, source="x")
    n = store.replace_files(t.id, [("a.mkv", 100), ("sub/b.srt", 10)])
    assert n == 2 and store.get_task(t.id).file_count == 2
    store.mark_file(t.id, "a.mkv", uploaded=True, verified=True, skipped=True)
    # 重新扫描：保留旧标记
    store.replace_files(t.id, [("a.mkv", 100), ("c.txt", 5)])
    rows = {r.rel: r for r in store.list_files(t.id)}
    assert rows["a.mkv"].verified and rows["a.mkv"].skipped
    assert rows["c.txt"].uploaded is False
    done, verified, total = store.file_progress(t.id)
    assert (done, verified, total) == (1, 1, 2)


def test_replace_files_clears_marks_when_size_changes(store):
    """同名文件大小变了 → 旧 verified/skipped 必须清掉（否则收尾判据被污染）。"""
    t = store.create_task(chat_id=1, kind=D.KIND_MAGNET, source="x")
    store.replace_files(t.id, [("a.mkv", 100), ("b.mkv", 50)])
    store.mark_file(t.id, "a.mkv", uploaded=True, verified=True)
    store.mark_file(t.id, "b.mkv", uploaded=True, verified=True)
    # 重下后同名文件大小变了（不同版本/不同发布）
    store.replace_files(t.id, [("a.mkv", 120), ("b.mkv", 50)])
    rows = {r.rel: r for r in store.list_files(t.id)}
    assert not rows["a.mkv"].verified and not rows["a.mkv"].uploaded
    assert rows["b.mkv"].verified and rows["b.mkv"].uploaded  # 大小没变 → 保留


def test_active_and_counts(store):
    a = store.create_task(chat_id=1, kind=D.KIND_MAGNET, source="x")
    b = store.create_task(chat_id=1, kind=D.KIND_MAGNET, source="y")
    store.set_status(b.id, D.DONE)
    assert store.active_count() == 1
    assert [t.id for t in store.list_active()] == [a.id]
    assert store.count_by_status()[D.DONE] == 1


def test_delete_terminal_keeps_newest(store):
    ids = [store.create_task(chat_id=1, kind=D.KIND_MAGNET, source=str(i)).id for i in range(5)]
    for tid in ids:
        store.set_status(tid, D.DONE)
        time.sleep(0.01)
    removed = store.delete_terminal(keep=2)
    assert removed == 3
    left = store.list_tasks(limit=0)
    assert len(left) == 2


def test_recover_interrupted(store):
    t = store.create_task(chat_id=1, kind=D.KIND_MAGNET, source="x")
    codes = store.recover_interrupted()
    assert codes == [t.code]
    # pending 任务重启后重新排队（不能标失败，否则重下的任务会被重启打死）
    task = store.get_task(t.id)
    assert task.status == D.PENDING
    assert store.recover_interrupted() == [t.code]


def test_chats(store):
    store.add_chat(111)
    store.add_chat(111)
    store.add_chat(222)
    assert store.is_authorized(111) and not store.is_authorized(333)
    assert store.list_chats() == ["111", "222"]
    store.remove_chat(111)
    assert not store.is_authorized(111)


def test_wal_files_exist(store):
    assert os.path.exists(store.path)
    assert os.path.exists(store.path + "-wal") or os.path.exists(store.path + "-shm")
