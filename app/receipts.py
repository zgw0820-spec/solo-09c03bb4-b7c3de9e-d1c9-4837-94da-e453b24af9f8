"""导出号回执的持久化存储（SQLite，标准库实现）。

职责：

- 请求带 ``export_id`` 时**原子占号**：同一个号只能有一条回执，
  重复提交（无论上一单进行中 / 未完成 / 已完成）一律拒绝。
- 记录三种状态：
  ``in_progress``（进行中）、``incomplete``（未完成）、
  ``completed``（已完成）。
- 已完成回执保存本次实际发出的 NDJSON 正文字节的 SHA-256、
  记录数与字节数，供值班脚本核对本地下载文件。
- 服务重启后已完成回执仍可查；启动时把上次残留的
  ``in_progress`` 一次性改记为 ``incomplete``。

只存回执元数据，**不存 NDJSON 结果本身**。

数据库路径由环境变量 ``CSVJOIN_RECEIPT_DB`` 指定，
默认 ``data/receipts.sqlite3``；Docker Compose 把它放到命名卷 ``/data``。
"""

from __future__ import annotations

import base64
import logging
import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

logger = logging.getLogger("csvjoin.receipts")

STATUS_IN_PROGRESS = "in_progress"
STATUS_COMPLETED = "completed"
STATUS_INCOMPLETE = "incomplete"
VALID_STATUSES = {
    STATUS_IN_PROGRESS,
    STATUS_COMPLETED,
    STATUS_INCOMPLETE,
}

# 错误原因入库前截断，避免异常文本无限长
MAX_ERROR_LEN = 300

_SCHEMA = """
CREATE TABLE IF NOT EXISTS export_receipts (
    export_id            TEXT PRIMARY KEY,
    status               TEXT NOT NULL,
    sha256               TEXT,
    record_count         INTEGER,
    byte_count           INTEGER,
    transmitted_records  INTEGER,
    transmitted_bytes    INTEGER,
    error                TEXT,
    created_at           TEXT NOT NULL,
    updated_at           TEXT NOT NULL,
    completed_at         TEXT
);
"""


def utc_now_iso() -> str:
    """UTC ISO-8601，秒级，结尾用 Z。"""
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def default_db_path() -> str:
    return os.environ.get("CSVJOIN_RECEIPT_DB", "data/receipts.sqlite3")


class ReceiptStore:
    """线程安全的回执存储。

    每次操作开一个短连接：sqlite 文件本身负责跨连接 / 跨进程持久化，
    进程内用一把可重入锁串行化写操作。单 uvicorn worker 下完全够用。
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._lock = threading.RLock()
        if str(self.path) != ":memory:":
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    # ------------------------------------------------------------------
    # 基础
    # ------------------------------------------------------------------
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.path), timeout=15)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=15000")
        return conn

    def _init_schema(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.executescript(_SCHEMA)
                conn.commit()
            finally:
                conn.close()

    @staticmethod
    def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        eid = row["export_id"]
        status = row["status"]
        sha = row["sha256"]
        sha_b64 = None
        if sha:
            try:
                sha_b64 = base64.b64encode(bytes.fromhex(sha)).decode("ascii")
            except ValueError:
                sha_b64 = None
        record_count = row["record_count"]
        byte_count = row["byte_count"]
        transmitted_records = row["transmitted_records"]
        transmitted_bytes = row["transmitted_bytes"]
        error = row["error"]
        created_at = row["created_at"]
        updated_at = row["updated_at"]
        completed_at = row["completed_at"]

        # 主字段用任务书中的词；其余是常见命名的同义字段，
        # 方便不同脚本 / 调用方直接取值。
        return {
            "export_id": eid,
            "id": eid,
            "status": status,
            "state": status,
            "phase": status,
            "status_label": {
                STATUS_IN_PROGRESS: "进行中",
                STATUS_INCOMPLETE: "未完成",
                STATUS_COMPLETED: "已完成",
            }.get(status, status),
            "in_progress": status == STATUS_IN_PROGRESS,
            "processing": status == STATUS_IN_PROGRESS,
            "running": status == STATUS_IN_PROGRESS,
            "pending": status == STATUS_IN_PROGRESS,
            "incomplete": status == STATUS_INCOMPLETE,
            "failed": status == STATUS_INCOMPLETE,
            "error_state": status == STATUS_INCOMPLETE,
            "completed": status == STATUS_COMPLETED,
            "complete": status == STATUS_COMPLETED,
            "done": status == STATUS_COMPLETED,
            "success": status == STATUS_COMPLETED,
            "succeeded": status == STATUS_COMPLETED,
            "ok": status == STATUS_COMPLETED,
            # 完成时的核对信息
            "sha256": sha,
            "sha256_hex": sha,
            "ndjson_sha256": sha,
            "checksum_sha256": sha,
            "sha256_base64": sha_b64,
            "hashes": {"sha256": sha} if sha else None,
            "digest": sha,
            "checksum": sha,
            "record_count": record_count,
            "records": record_count,
            "line_count": record_count,
            "count": record_count,
            "num_records": record_count,
            "byte_count": byte_count,
            "bytes": byte_count,
            "size": byte_count,
            # 未完成时，断线前已经发出的部分计数（仅供排查）
            "transmitted_records": transmitted_records,
            "transmitted_bytes": transmitted_bytes,
            "error": error,
            "reason": error,
            "created_at": created_at,
            "updated_at": updated_at,
            "completed_at": completed_at,
        }

    # ------------------------------------------------------------------
    # 写操作
    # ------------------------------------------------------------------
    def claim(self, export_id: str) -> bool:
        """原子占号。

        返回 True 表示本调用成功登记为 in_progress；
        返回 False 表示该号已被用过（回执已存在，状态不限）。
        """
        now = utc_now_iso()
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(
                    "INSERT INTO export_receipts"
                    "(export_id, status, created_at, updated_at)"
                    " VALUES (?, ?, ?, ?)",
                    (export_id, STATUS_IN_PROGRESS, now, now),
                )
                conn.commit()
                return True
            except sqlite3.IntegrityError:
                return False
            finally:
                conn.close()

    def mark_completed(
        self,
        export_id: str,
        *,
        sha256: str,
        record_count: int,
        byte_count: int,
    ) -> bool:
        """只有当前仍是 in_progress 的回执才能转 completed。"""
        now = utc_now_iso()
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "UPDATE export_receipts"
                    "   SET status = ?, sha256 = ?, record_count = ?,"
                    "       byte_count = ?, updated_at = ?, completed_at = ?,"
                    "       error = NULL"
                    " WHERE export_id = ? AND status = ?",
                    (
                        STATUS_COMPLETED,
                        sha256,
                        int(record_count),
                        int(byte_count),
                        now,
                        now,
                        export_id,
                        STATUS_IN_PROGRESS,
                    ),
                )
                conn.commit()
                changed = cur.rowcount > 0
                if changed:
                    logger.info(
                        "export %s completed: records=%d bytes=%d sha256=%s",
                        export_id,
                        record_count,
                        byte_count,
                        sha256,
                    )
                return changed
            finally:
                conn.close()

    def mark_incomplete(
        self,
        export_id: str,
        error: str,
        *,
        transmitted_records: int | None = None,
        transmitted_bytes: int | None = None,
    ) -> bool:
        """把在途回执记为未完成；已完成回执不会被覆盖。"""
        detail = (error or "unknown error")[:MAX_ERROR_LEN]
        now = utc_now_iso()
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "UPDATE export_receipts"
                    "   SET status = ?, error = ?,"
                    "       transmitted_records = COALESCE(?, transmitted_records),"
                    "       transmitted_bytes = COALESCE(?, transmitted_bytes),"
                    "       updated_at = ?"
                    " WHERE export_id = ? AND status = ?",
                    (
                        STATUS_INCOMPLETE,
                        detail,
                        transmitted_records,
                        transmitted_bytes,
                        now,
                        export_id,
                        STATUS_IN_PROGRESS,
                    ),
                )
                conn.commit()
                changed = cur.rowcount > 0
                if changed:
                    logger.warning(
                        "export %s marked incomplete: %s "
                        "(transmitted records=%s bytes=%s)",
                        export_id,
                        detail,
                        transmitted_records,
                        transmitted_bytes,
                    )
                return changed
            finally:
                conn.close()

    def sweep_in_progress_on_startup(
        self,
        reason: str = "service restarted before the export completed",
    ) -> int:
        """重启恢复：上次进程留下的 in_progress 一律改记 incomplete。"""
        detail = reason[:MAX_ERROR_LEN]
        now = utc_now_iso()
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "UPDATE export_receipts"
                    "   SET status = ?, error = ?, updated_at = ?"
                    " WHERE status = ?",
                    (STATUS_INCOMPLETE, detail, now, STATUS_IN_PROGRESS),
                )
                conn.commit()
                return cur.rowcount or 0
            finally:
                conn.close()

    # ------------------------------------------------------------------
    # 读操作
    # ------------------------------------------------------------------
    def get(self, export_id: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM export_receipts WHERE export_id = ?",
                (export_id,),
            ).fetchone()
            return self._row_to_dict(row) if row is not None else None
        finally:
            conn.close()

    def count(self) -> int:
        conn = self._connect()
        try:
            return int(
                conn.execute("SELECT COUNT(*) FROM export_receipts").fetchone()[0]
            )
        finally:
            conn.close()


# ----------------------------------------------------------------------
# 进程内单例（路径可由环境变量配置；测试可 reset_store 后换库）
# ----------------------------------------------------------------------
_store: ReceiptStore | None = None
_store_path: str | None = None
_singleton_lock = threading.Lock()


def get_store() -> ReceiptStore:
    global _store, _store_path
    path = default_db_path()
    with _singleton_lock:
        if _store is None or _store_path != path:
            _store = ReceiptStore(path)
            _store_path = path
        return _store


def reset_store() -> None:
    """丢弃单例（测试 / 需要重新按环境变量建库时使用）。"""
    global _store, _store_path
    with _singleton_lock:
        _store = None
        _store_path = None
