"""模拟 Kubernetes API Server 的 SQLite 存储（Job 对象 + 请求日志）。

与控制器数据库是**两个独立的 SQLite 文件**，对应两个容器/进程：
控制器重启不会清空这里已经“建成”的 Job —— 这正是丢回执场景下
控制器重启后能通过查询对账、避免重复创建的基础。
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .label_selector import build_sql_where, parse_selector, selector_matches


def now_real_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class JobAlreadyExists(Exception):
    def __init__(self, name: str, slot_uid: str):
        super().__init__(f"Job {name} already exists (slot={slot_uid})")
        self.name = name
        self.slot_uid = slot_uid


class K8sStore:
    def __init__(self, db_path: str | Path):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        # 读取计量：list_jobs 实际反序列化了多少份“完整 Job 清单”
        # （_row_to_job 会 json.loads 整个 manifest）。用于验证 labelSelector
        # 下推后筛选只读取命中清单，首次查询与零命中同样计量。
        self._list_calls = 0
        self._filtered_list_calls = 0
        self._full_manifest_reads_total = 0
        self._last_list: dict[str, Any] | None = None
        self.init_schema()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS k8s_jobs (
                    name TEXT PRIMARY KEY,
                    namespace TEXT NOT NULL,
                    slot_uid TEXT NOT NULL UNIQUE,
                    manifest TEXT NOT NULL,
                    created_real TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS k8s_request_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    real_time TEXT NOT NULL,
                    method TEXT NOT NULL,
                    path TEXT NOT NULL,
                    status INTEGER,
                    detail TEXT
                );
                """
            )

    # ---------------------------------------------------------------- jobs
    def insert_job(self, manifest: dict[str, Any]) -> dict[str, Any]:
        meta = manifest.get("metadata", {}) or {}
        name = meta.get("name")
        namespace = meta.get("namespace", "default")
        labels = meta.get("labels", {}) or {}
        slot_uid = labels.get("drill/slot-uid")
        if not name:
            raise ValueError("metadata.name is required")
        if not slot_uid:
            raise ValueError("metadata.labels['drill/slot-uid'] is required for drill jobs")
        with self._lock:
            try:
                self._conn.execute(
                    "INSERT INTO k8s_jobs(name, namespace, slot_uid, manifest, created_real) "
                    "VALUES (?,?,?,?,?)",
                    (name, namespace, slot_uid, json.dumps(manifest, ensure_ascii=False),
                     now_real_iso()),
                )
            except sqlite3.IntegrityError as exc:
                row = self._conn.execute(
                    "SELECT name, slot_uid FROM k8s_jobs WHERE name=? OR slot_uid=?",
                    (name, slot_uid),
                ).fetchone()
                if row:
                    raise JobAlreadyExists(row["name"], row["slot_uid"]) from exc
                raise JobAlreadyExists(name, slot_uid) from exc
        return self.get_job(name)  # type: ignore[return-value]

    def get_job(self, name: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM k8s_jobs WHERE name=?", (name,)).fetchone()
        return self._row_to_job(row) if row else None

    def find_by_slot(self, slot_uid: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM k8s_jobs WHERE slot_uid=?", (slot_uid,)
            ).fetchone()
        return self._row_to_job(row) if row else None

    def list_jobs(self, namespace: str | None = None,
                  label_selector: str | None = None) -> list[dict[str, Any]]:
        """列出 Job，保持 ``ORDER BY name`` 的原返回顺序。

        带 ``label_selector`` 时，标签谓词下推到 SQL（对同一行的
        ``manifest`` JSON 取 ``metadata.labels`` 判定），SQL 只返回命中行，
        随后才反序列化这些行的完整清单；因此一次筛选读取的完整清单数等于
        命中数（零命中为 0），而不是命名空间全部 Job 数。

        标签判定与返回清单来自同一条 SQL 语句读到的同一已提交行；
        所有读写都在同一把锁内串行，不会与创建/清空交错出半成品状态。

        极旧 SQLite 没有 JSON1 函数时降级为“按命名空间取行 + Python 参考
        匹配”，此时计量中的 ``pushed_down=False``、``manifests_read`` 为
        实际反序列化的全部行。
        """
        started = time.perf_counter()
        requirements = parse_selector(label_selector) if label_selector else []

        def _query(where_extra: str, params: list[Any]) -> list[sqlite3.Row]:
            sql = (
                "SELECT name, namespace, slot_uid, manifest, created_real "
                "FROM k8s_jobs WHERE 1=1"
            )
            query_params: list[Any] = []
            if namespace:
                sql += " AND namespace=?"
                query_params.append(namespace)
            sql += where_extra
            query_params.extend(params)
            sql += " ORDER BY name"
            with self._lock:
                return self._conn.execute(sql, query_params).fetchall()

        pushed_down = True
        try:
            where_sql, selector_params = build_sql_where(requirements)
            rows = _query(where_sql, selector_params)
        except sqlite3.OperationalError as exc:
            # 仅在 SQLite 缺少 json_extract（无 JSON1）时降级
            if "json" not in str(exc).lower() and "no such function" not in str(exc).lower():
                raise
            pushed_down = False
            rows = _query("", [])

        # 只有 SQL 返回的行才会被反序列化为完整 Job 清单
        jobs = [self._row_to_job(r) for r in rows]
        manifests_read = len(rows)

        if not pushed_down and requirements:
            jobs = [
                j for j in jobs
                if selector_matches(
                    requirements,
                    (j.get("metadata", {}) or {}).get("labels", {}) or {},
                )
            ]

        stats = {
            "selector": label_selector or None,
            "clause_count": len(requirements),
            "namespace": namespace or None,
            "pushed_down": pushed_down and bool(requirements),
            "sql_rows": len(rows),
            "manifests_read": manifests_read,
            "items_returned": len(jobs),
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
        }
        with self._lock:
            self._list_calls += 1
            if requirements:
                self._filtered_list_calls += 1
            self._full_manifest_reads_total += manifests_read
            self._last_list = stats
        return jobs

    def list_metrics(self) -> dict[str, Any]:
        """返回列表读取计量（供 /sim/metrics 与演练核对使用）。"""
        with self._lock:
            return {
                "db_path": self.db_path,
                "list_calls": self._list_calls,
                "filtered_list_calls": self._filtered_list_calls,
                "full_manifest_reads_total": self._full_manifest_reads_total,
                "last_list": dict(self._last_list) if self._last_list else None,
                "jobs_count": self.count(),
            }

    def count(self) -> int:
        with self._lock:
            return int(self._conn.execute("SELECT COUNT(*) AS c FROM k8s_jobs").fetchone()["c"])

    def reset(self) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM k8s_jobs")
            self._conn.execute("DELETE FROM k8s_request_log")

    # ------------------------------------------------------------- request log
    def log_request(self, method: str, path: str, status: int | None,
                    detail: str | None = None) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO k8s_request_log(real_time, method, path, status, detail) "
                "VALUES (?,?,?,?,?)",
                (now_real_iso(), method, path, status, detail),
            )

    def list_requests(self, limit: int = 500) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM k8s_request_log ORDER BY id ASC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) for r in rows]

    # -------------------------------------------------------------- helpers
    @staticmethod
    def _row_to_job(row: sqlite3.Row) -> dict[str, Any]:
        manifest = json.loads(row["manifest"])
        created = row["created_real"]
        manifest.setdefault("metadata", {})["creationTimestamp"] = created
        # 演练中的巡检 Job 创建后即视为成功
        manifest["status"] = {
            "phase": "Succeeded",
            "active": 0,
            "succeeded": 1,
            "failed": 0,
            "completionTime": created,
        }
        return manifest
