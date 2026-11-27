"""SQLite 持久化：任务状态唯一事实源。

- WAL + synchronous=NORMAL；所有写入经同一连接（worker 串行化）
- 时间戳一律 UTC 整数秒
- 崩溃恢复语义见 PLAN.md 4.3：pending 保持（重启后重新提交，qB 里已有条目会被认领）；
  uploading 保持，上传侧幂等续传
"""

from __future__ import annotations

import os
import secrets
import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional

# 任务状态（PLAN.md 二、状态机）
PENDING = "pending"
DOWNLOADING = "downloading"
UPLOADING = "uploading"
DONE = "done"
FAILED = "failed"
CANCELED = "canceled"

STATUSES = (PENDING, DOWNLOADING, UPLOADING, DONE, FAILED, CANCELED)
ACTIVE_STATUSES = (PENDING, DOWNLOADING, UPLOADING)
TERMINAL_STATUSES = (DONE, FAILED, CANCELED)

KIND_MAGNET = "magnet"
KIND_URL = "url"
KIND_TORRENT = "torrent"

SCHEMA_VERSION = 2

_SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    id                TEXT PRIMARY KEY,
    code              TEXT NOT NULL UNIQUE,
    chat_id           TEXT NOT NULL,
    kind              TEXT NOT NULL,
    source            TEXT NOT NULL,
    name              TEXT NOT NULL DEFAULT '',
    qb_hash           TEXT NOT NULL DEFAULT '',
    dir               TEXT NOT NULL DEFAULT '',
    status            TEXT NOT NULL,
    error             TEXT NOT NULL DEFAULT '',
    total_bytes       INTEGER NOT NULL DEFAULT 0,
    remote_path       TEXT NOT NULL DEFAULT '',
    file_count        INTEGER NOT NULL DEFAULT 0,
    paused            INTEGER NOT NULL DEFAULT 0,
    created_at        INTEGER NOT NULL,
    started_at        INTEGER NOT NULL DEFAULT 0,
    upload_started_at INTEGER NOT NULL DEFAULT 0,
    finished_at       INTEGER NOT NULL DEFAULT 0,
    updated_at        INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status, created_at);
CREATE INDEX IF NOT EXISTS idx_tasks_hash   ON tasks(qb_hash);

CREATE TABLE IF NOT EXISTS files (
    task_id  TEXT NOT NULL,
    rel      TEXT NOT NULL,
    size     INTEGER NOT NULL,
    uploaded INTEGER NOT NULL DEFAULT 0,
    verified INTEGER NOT NULL DEFAULT 0,
    skipped  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (task_id, rel),
    FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS chats (
    chat_id  TEXT PRIMARY KEY,
    added_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS runtime (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class DBError(RuntimeError):
    pass


@dataclass
class Task:
    id: str
    code: str
    chat_id: str
    kind: str
    source: str
    name: str
    qb_hash: str
    dir: str
    status: str
    error: str
    total_bytes: int
    remote_path: str
    file_count: int
    created_at: int
    started_at: int
    upload_started_at: int
    finished_at: int
    updated_at: int
    # 用户手动暂停（1 = 暂停）。暂停只影响调度，不改变 status：
    #   downloading + paused → 不再推进/不再自动判 stalled、并与 qB 同步 stop；
    #   uploading  + paused → 取消在跑的上传后台任务，保留本地文件与远端已传的部分。
    paused: int = 0

    @property
    def is_terminal(self) -> bool:
        return self.status in TERMINAL_STATUSES

    @property
    def is_active(self) -> bool:
        return self.status in ACTIVE_STATUSES and not self.paused


@dataclass
class FileRow:
    task_id: str
    rel: str
    size: int
    uploaded: bool = False
    verified: bool = False
    skipped: bool = False


def _now() -> int:
    return int(time.time())


def new_code() -> str:
    """短号：6 位大写字母数字，去掉易混字符 O/0/I/1。"""
    alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
    return "".join(secrets.choice(alphabet) for _ in range(6))


def new_id() -> str:
    return secrets.token_hex(12)


class DB:
    """线程安全的最小封装。调用方（worker/bot）都在事件循环线程上，锁只做兜底。"""

    def __init__(self, path: str | os.PathLike) -> None:
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.path, timeout=30, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA busy_timeout=30000")
        self._init_schema()

    # -------------------------------------------------------------- schema
    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(_SCHEMA)
            version = self.get_runtime("schema_version")
            if version is None:
                version = "0"  # 全新库：_SCHEMA 已是最新版，只需补写版本号
            elif int(version) > SCHEMA_VERSION:
                raise DBError(
                    f"数据库 schema v{version} 高于程序支持的 v{SCHEMA_VERSION}，"
                    "请升级程序或使用匹配版本的备份"
                )
            self._migrate(int(version))
            self.set_runtime("schema_version", str(SCHEMA_VERSION))

    def _migrate(self, from_version: int) -> None:
        """逐版本补齐结构变更（幂等；老库直接 ALTER，不重建表）。

        加列流程：_SCHEMA 加列 + Task 加字段 + 这里加一段 ALTER + 升 SCHEMA_VERSION。
        """
        if from_version < 2:
            # v1 → v2：交互式面板需要"用户暂停"这个维度。
            # 老库里没有该列；already-exists 的库不会走到这里（IF NOT EXISTS 已建好）。
            try:
                self._conn.execute(
                    "ALTER TABLE tasks ADD COLUMN paused INTEGER NOT NULL DEFAULT 0"
                )
            except sqlite3.OperationalError as exc:
                if "duplicate column" not in str(exc).lower():
                    raise
            with self._conn:
                self._conn.execute("UPDATE tasks SET paused=0 WHERE paused IS NULL")

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except sqlite3.Error:
                pass
            self._conn.close()

    # -------------------------------------------------------------- runtime
    def get_runtime(self, key: str, default: Optional[str] = None) -> Optional[str]:
        with self._lock:
            row = self._conn.execute("SELECT value FROM runtime WHERE key=?", (key,)).fetchone()
            return row["value"] if row else default

    def set_runtime(self, key: str, value: str) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO runtime(key, value) VALUES(?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(value)),
            )

    def delete_runtime(self, key: str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM runtime WHERE key=?", (key,))

    # -------------------------------------------------------------- chats
    def add_chat(self, chat_id: int | str) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO chats(chat_id, added_at) VALUES(?, ?) "
                "ON CONFLICT(chat_id) DO NOTHING",
                (str(chat_id), _now()),
            )

    def is_authorized(self, chat_id: int | str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM chats WHERE chat_id=?", (str(chat_id),)
            ).fetchone()
            return row is not None

    def list_chats(self) -> list[str]:
        with self._lock:
            return [r["chat_id"] for r in self._conn.execute("SELECT chat_id FROM chats ORDER BY added_at")]

    def remove_chat(self, chat_id: int | str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM chats WHERE chat_id=?", (str(chat_id),))

    # -------------------------------------------------------------- tasks
    def create_task(
        self,
        *,
        chat_id: int | str,
        kind: str,
        source: str,
        name: str = "",
        total_bytes: int = 0,
    ) -> Task:
        now = _now()
        tid = new_id()
        code = new_code()
        for _ in range(50):
            if not self.get_task_by_code(code):
                break
            code = new_code()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO tasks(id, code, chat_id, kind, source, name, total_bytes,"
                " status, created_at, updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (tid, code, str(chat_id), kind, source, name, int(total_bytes), PENDING, now, now),
            )
        task = self.get_task(tid)
        assert task is not None
        return task

    def get_task(self, task_id: str) -> Optional[Task]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            return Task(**dict(row)) if row else None

    def get_task_by_code(self, code: str) -> Optional[Task]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM tasks WHERE code=?", (code.strip().upper(),)
            ).fetchone()
            return Task(**dict(row)) if row else None

    def update_task(self, task_id: str, **fields) -> Task:
        allowed = set(Task.__dataclass_fields__) - {"id", "created_at"}
        bad = set(fields) - allowed
        if bad:
            raise DBError(f"未知任务字段：{', '.join(sorted(bad))}")
        fields["updated_at"] = _now()
        with self._lock, self._conn:
            sets = ", ".join(f"{k}=?" for k in fields)
            self._conn.execute(
                f"UPDATE tasks SET {sets} WHERE id=?", (*fields.values(), task_id)
            )
        task = self.get_task(task_id)
        if task is None:
            raise DBError(f"任务不存在：{task_id}")
        return task

    def set_status(
        self,
        task_id: str,
        status: str,
        *,
        error: str = "",
        expect: Optional[Iterable[str]] = None,
        clear_paused: bool = False,
        **fields,
    ) -> Task:
        """改状态；`expect` 给定时只在当前状态命中才写（否则原样返回当前任务）。

        状态写和"用户取消"是同一个事件循环里的两段代码，中间总有 await
        （qB 调用、HTTP 请求）。没有条件写的话，worker 在收尾时会把用户刚取消
        的任务改回 uploading/done。`expect` 把"读状态 + 写状态"合成一次 UPDATE，
        让取消永远胜出。
        """
        if status not in STATUSES:
            raise DBError(f"非法状态：{status}")
        allowed = tuple(expect) if expect is not None else None
        task_fields = set(Task.__dataclass_fields__) - {"id", "created_at"}
        bad = set(fields) - task_fields
        if bad:
            raise DBError(f"未知任务字段：{', '.join(sorted(bad))}")

        now = _now()
        patch: dict = {"status": status, "error": error, **fields}
        if clear_paused or status in TERMINAL_STATUSES:
            # 终态不该带着"暂停"标记：否则重试拉回 pending 后会被 _keep_paused 又停掉
            patch.setdefault("paused", 0)
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT status, started_at, upload_started_at FROM tasks WHERE id=?"
                ,(task_id,)
            ).fetchone()
            if row is None:
                raise DBError(f"任务不存在：{task_id}")
            if allowed is not None and row["status"] not in allowed:
                return self.get_task(task_id)  # type: ignore[return-value]
            if status == DOWNLOADING and "started_at" not in patch and not row["started_at"]:
                patch["started_at"] = now
            elif status == UPLOADING and "upload_started_at" not in patch and not row[
                "upload_started_at"
            ]:
                patch["upload_started_at"] = now
            elif status in TERMINAL_STATUSES:
                patch["finished_at"] = now
            patch["updated_at"] = now

            sets = ", ".join(f"{k}=?" for k in patch)
            where = "id=?"
            args: list = [*patch.values(), task_id]
            if allowed is not None:
                marks = ",".join("?" for _ in allowed)
                where += f" AND status IN ({marks})"
                args.extend(allowed)
            changed = self._conn.execute(
                f"UPDATE tasks SET {sets} WHERE {where}", args
            ).rowcount
            if not changed:
                # 另一个协程刚好把状态改了（例如用户取消）：保持现状
                return self.get_task(task_id)  # type: ignore[return-value]
        task = self.get_task(task_id)
        assert task is not None
        return task

    def list_tasks(
        self,
        *,
        statuses: Optional[Iterable[str]] = None,
        limit: int = 30,
        chat_id: Optional[int | str] = None,
        newest_first: bool = True,
    ) -> list[Task]:
        sql = "SELECT * FROM tasks"
        where: list[str] = []
        args: list = []
        if statuses:
            marks = ",".join("?" for _ in statuses)
            where.append(f"status IN ({marks})")
            args.extend(list(statuses))
        if chat_id is not None:
            where.append("chat_id=?")
            args.append(str(chat_id))
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY created_at DESC, rowid DESC" if newest_first else " ORDER BY created_at ASC"
        if limit > 0:
            sql += " LIMIT ?"
            args.append(limit)
        with self._lock:
            return [Task(**dict(r)) for r in self._conn.execute(sql, args)]

    def list_active(self) -> list[Task]:
        return self.list_tasks(statuses=ACTIVE_STATUSES, limit=0, newest_first=False)

    def active_count(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM tasks WHERE status IN (?,?,?)", ACTIVE_STATUSES
            ).fetchone()
            return int(row["n"])

    def count_by_status(self) -> dict[str, int]:
        with self._lock:
            rows = self._conn.execute("SELECT status, COUNT(*) AS n FROM tasks GROUP BY status")
            return {r["status"]: int(r["n"]) for r in rows}

    def delete_task(self, task_id: str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM files WHERE task_id=?", (task_id,))
            self._conn.execute("DELETE FROM tasks WHERE id=?", (task_id,))

    def delete_terminal(
        self,
        *,
        keep: int = 0,
        keep_failed_with_files: bool = True,
        stats: Optional[dict] = None,
    ) -> int:
        """删除终态任务记录（不动文件）。keep>0 时保留最近 keep 条。

        keep_failed_with_files=True 时，**本地仍有文件**的 failed 任务不删：
        记录一删，用户就没法再重试（远端已传的会跳过），downloads/<短号>
        也变成没人认领的孤儿目录。这类任务要在控制台里"取消 → 删除"处理。
        """
        with self._lock, self._conn:
            rows = self._conn.execute(
                "SELECT id, status, dir FROM tasks WHERE status IN (?,?,?) "
                "ORDER BY finished_at DESC, rowid DESC",
                TERMINAL_STATUSES,
            ).fetchall()
            removed = 0
            kept = 0
            skipped = 0
            for r in rows:
                if kept < keep:
                    kept += 1
                    continue
                if (
                    keep_failed_with_files
                    and r["status"] == FAILED
                    and r["dir"]
                    and Path(r["dir"]).is_dir()
                ):
                    skipped += 1
                    continue
                tid = r["id"]
                self._conn.execute("DELETE FROM files WHERE task_id=?", (tid,))
                # 进度消息的 message_id 也一起清掉，否则 runtime 表随任务数无限增长
                self._conn.execute("DELETE FROM runtime WHERE key=?", (f"progress_msg:{tid}",))
                self._conn.execute("DELETE FROM tasks WHERE id=?", (tid,))
                removed += 1
            if stats is not None:
                stats["removed"] = removed
                stats["skipped_failed"] = skipped
                stats["kept"] = kept
            return removed

    def prune_terminal(self, keep: int) -> int:
        return self.delete_terminal(keep=keep)

    def remote_path_taken(self, remote_path: str, *, exclude_id: str) -> bool:
        """远端目录是否已被别的任务占用（同名同日的两个任务会撞同一个目录）。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM tasks WHERE remote_path=? AND id<>? LIMIT 1",
                (remote_path, exclude_id),
            ).fetchone()
            return row is not None

    def count_failed_with_files(self) -> int:
        """本地仍有文件的失败任务数（控制台下载列表里的 ❌ 项）。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT dir FROM tasks WHERE status=?", (FAILED,)
            ).fetchall()
        return sum(1 for r in rows if r["dir"] and Path(r["dir"]).is_dir())

    # -------------------------------------------------------------- files
    def replace_files(self, task_id: str, rows: Iterable[tuple[str, int]]) -> int:
        """写入文件清单（按 rel+size 保留旧的 uploaded/verified/skipped 标记）。

        大小变了就清标记：qB 重下/文件被换掉后大小不同，旧 verified 绝不能沿用
        （否则"目录空 + 全部 verified"的收尾判断会把没传完的任务直接判 done）。
        """
        with self._lock, self._conn:
            old = {
                r["rel"]: (r["size"], r["uploaded"], r["verified"], r["skipped"])
                for r in self._conn.execute(
                    "SELECT rel, size, uploaded, verified, skipped FROM files WHERE task_id=?",
                    (task_id,),
                )
            }
            self._conn.execute("DELETE FROM files WHERE task_id=?", (task_id,))
            data = []
            for rel, size in rows:
                prev = old.get(rel)
                if prev is not None and prev[0] == int(size):
                    up, ver, skip = prev[1], prev[2], prev[3]
                else:
                    up = ver = skip = 0
                data.append((task_id, rel, int(size), up, ver, skip))
            self._conn.executemany(
                "INSERT INTO files(task_id, rel, size, uploaded, verified, skipped) "
                "VALUES(?,?,?,?,?,?)",
                data,
            )
            self._conn.execute(
                "UPDATE tasks SET file_count=?, updated_at=? WHERE id=?",
                (len(data), _now(), task_id),
            )
            return len(data)

    def list_files(self, task_id: str) -> list[FileRow]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM files WHERE task_id=? ORDER BY rel", (task_id,)
            )
            return [
                FileRow(
                    task_id=r["task_id"],
                    rel=r["rel"],
                    size=r["size"],
                    uploaded=bool(r["uploaded"]),
                    verified=bool(r["verified"]),
                    skipped=bool(r["skipped"]),
                )
                for r in rows
            ]

    def mark_file(
        self,
        task_id: str,
        rel: str,
        *,
        uploaded: Optional[bool] = None,
        verified: Optional[bool] = None,
        skipped: Optional[bool] = None,
    ) -> None:
        patch = {}
        if uploaded is not None:
            patch["uploaded"] = int(uploaded)
        if verified is not None:
            patch["verified"] = int(verified)
        if skipped is not None:
            patch["skipped"] = int(skipped)
        if not patch:
            return
        with self._lock, self._conn:
            sets = ", ".join(f"{k}=?" for k in patch)
            self._conn.execute(
                f"UPDATE files SET {sets} WHERE task_id=? AND rel=?",
                (*patch.values(), task_id, rel),
            )

    def files_all_verified(self, task_id: str) -> bool:
        """该任务的所有文件是否都已上传并校验（或远端已存在而跳过）。

        用途：崩溃恢复时区分"删完本地但还没落 done"（重删即可完成）
        和"真的把下载文件弄丢了"（必须重下）。空表返回 False。
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS total, "
                "SUM(CASE WHEN verified=1 OR skipped=1 THEN 1 ELSE 0 END) AS ok "
                "FROM files WHERE task_id=?",
                (task_id,),
            ).fetchone()
        total = int(row["total"] or 0)
        return bool(total) and int(row["ok"] or 0) == total

    def file_progress(self, task_id: str) -> tuple[int, int, int]:
        """返回 (已上传文件数, 已验证文件数, 总文件数)。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS total, "
                "SUM(CASE WHEN uploaded=1 OR skipped=1 THEN 1 ELSE 0 END) AS done, "
                "SUM(CASE WHEN verified=1 OR skipped=1 THEN 1 ELSE 0 END) AS verified "
                "FROM files WHERE task_id=?",
                (task_id,),
            ).fetchone()
            return int(row["done"] or 0), int(row["verified"] or 0), int(row["total"] or 0)

    # -------------------------------------------------------------- recovery
    def recover_interrupted(self) -> list[str]:
        """进程启动时处理 `pending` 任务，返回它们的短号（供日志）。

        pending 意味着"还没提交给 qB"，重启后重试提交是安全的：
        qB 里若已经存在该种子，worker 会认领现有条目而不是判失败
        （见 Worker._adopt_existing）。所以这里**不再**把它们标失败——
        否则 /redownload 排队的任务会被一次重启永久打死。
        """
        now = _now()
        codes: list[str] = []
        with self._lock, self._conn:
            rows = self._conn.execute(
                "SELECT id, code FROM tasks WHERE status=?", (PENDING,)
            ).fetchall()
            for r in rows:
                codes.append(r["code"])
                self._conn.execute(
                    "UPDATE tasks SET updated_at=? WHERE id=?", (now, r["id"])
                )
        return codes


def open_db(path: str | os.PathLike) -> DB:
    return DB(path)
