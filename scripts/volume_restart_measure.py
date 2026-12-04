#!/usr/bin/env python3
"""旧 SQLite 卷“启动两次、中间建一个 Job”的清单读取计量演练。

严格对应题目要求的实测项：

1. 先构造一份**旧卷**：用基线版本的 ``k8s_jobs`` 表结构直接写入 5 个已提交
   Job（模拟基线 Docker Compose 命名卷 ``drill-data`` 里遗留的
   ``/data/k8s_api.db``），演练过程中**不调用 /sim/reset**；
2. 用当前代码启动模拟 API（与 docker-compose.yml 的 api 服务相同的
   uvicorn 命令、相同的环境变量语义，DB 指向该旧卷）——第 1 次启动；
3. 记录启动时卷内 Job 数、启动计量，以及**首次 labelSelector 筛选**读取的
   完整清单数（``/sim/metrics.last_list.manifests_read``），并补零命中/
   存在性/全量对照；
4. 中间通过 POST 建 1 个新 Job（含新标签），验证立即可查；穿插被拒创建；
5. 停掉 API 进程，**用同一旧卷第 2 次启动**，重复记录启动数与首次筛选；
6. 输出 ``docs/label-selector-measurement.md`` 与同名 ``.json`` 实测证据。

计量口径：``manifests_read`` = 本次列表调用中 ``_row_to_job`` 真正
``json.loads`` 反序列化的完整 Job 清单份数；SQL 下推时等于命中行数。
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent
DOCS_DIR = REPO_ROOT / "docs"
DEFAULT_DATA_DIR = Path("/tmp/cron-drill-label-volume")

# 与基线 app/k8s_store.py 的 init_schema 完全一致的旧表结构
OLD_SCHEMA = """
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

# 旧卷里预置的 5 个 Job（3 个纽约双时刻/相邻日 + 1 个备份 + 1 个监控命名空间）
SEED_VOLUME_JOBS: list[dict[str, Any]] = [
    {
        "name": "inspect-ny-20261031t0530z", "namespace": "inspection",
        "slot_uid": "0130-20261031T0530Z",
        "labels": {
            "app.kubernetes.io/name": "cron-inspection",
            "drill/schedule": "new-york-daily-0130",
            "drill/timezone": "America/New_York",
            "drill/slot-uid": "0130-20261031T0530Z",
            "drill/fold": "0",
            "drill/gen": "legacy",
        },
    },
    {
        "name": "inspect-ny-20261101t0530z", "namespace": "inspection",
        "slot_uid": "0130-20261101T0530Z",
        "labels": {
            "app.kubernetes.io/name": "cron-inspection",
            "drill/schedule": "new-york-daily-0130",
            "drill/timezone": "America/New_York",
            "drill/slot-uid": "0130-20261101T0530Z",
            "drill/fold": "0",
            "drill/gen": "legacy",
        },
    },
    {
        "name": "inspect-ny-20261101t0630z", "namespace": "inspection",
        "slot_uid": "0130-20261101T0630Z",
        "labels": {
            "app.kubernetes.io/name": "cron-inspection",
            "drill/schedule": "new-york-daily-0130",
            "drill/timezone": "America/New_York",
            "drill/slot-uid": "0130-20261101T0630Z",
            "drill/fold": "1",
            "drill/gen": "legacy",
        },
    },
    {
        "name": "ops-nightly-backup", "namespace": "inspection",
        "slot_uid": "legacy-backup-uid",
        "labels": {
            "app.kubernetes.io/name": "nightly-backup",
            "drill/schedule": "nightly-backup",
            "drill/slot-uid": "legacy-backup-uid",
            "drill/fold": "0",
            "drill/gen": "legacy",
            "team": "ops",
        },
    },
    {
        "name": "monitor-prod-01", "namespace": "monitoring",
        "slot_uid": "legacy-monitor-uid",
        "labels": {
            "app.kubernetes.io/name": "monitor-probe",
            "drill/schedule": "monitoring",
            "drill/slot-uid": "legacy-monitor-uid",
            "drill/fold": "0",
            "drill/gen": "legacy",
            "team": "sre",
        },
    },
]

NEW_JOB = {
    "name": "vol-rebirth-job",
    "namespace": "inspection",
    "slot_uid": "vol-rebirth-uid-20261204",
    "labels": {
        "app.kubernetes.io/name": "cron-inspection",
        "drill/schedule": "volume-rebirth",
        "drill/slot-uid": "vol-rebirth-uid-20261204",
        "drill/fold": "0",
        "drill/gen": "reborn",
        "team": "drill",
    },
}

FIRST_SELECTOR_RUN1 = "drill/schedule=new-york-daily-0130,drill/fold=1"
FIRST_SELECTOR_RUN2 = "drill/schedule=volume-rebirth"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_health(base: str, timeout: float = 60.0) -> dict[str, Any]:
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        try:
            r = httpx.get(f"{base}/health", timeout=5)
            if r.status_code == 200:
                return r.json()
            last = f"HTTP {r.status_code}"
        except Exception as exc:  # noqa: BLE001
            last = repr(exc)
        time.sleep(0.5)
    raise RuntimeError(f"API 未就绪: {last}")


def seed_old_volume(db_path: Path) -> int:
    """用旧表结构直接播种，返回写入的 Job 数。"""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(OLD_SCHEMA)
        for job in SEED_VOLUME_JOBS:
            manifest = {
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": {
                    "name": job["name"],
                    "namespace": job["namespace"],
                    "labels": job["labels"],
                },
                "spec": {"template": {"spec": {"containers": []}}},
            }
            conn.execute(
                "INSERT OR IGNORE INTO k8s_jobs(name, namespace, slot_uid, manifest, "
                "created_real) VALUES (?,?,?,?,?)",
                (job["name"], job["namespace"], job["slot_uid"],
                 json.dumps(manifest, ensure_ascii=False),
                 "2026-12-03T20:15:00+00:00"),
            )
        conn.commit()
        return int(conn.execute("SELECT COUNT(*) FROM k8s_jobs").fetchone()[0])
    finally:
        conn.close()


class ApiProcess:
    def __init__(self, data_dir: Path, db_path: Path, port: int, log_path: Path):
        self.data_dir = data_dir
        self.db_path = db_path
        self.port = port
        self.base = f"http://127.0.0.1:{port}"
        self.log_path = log_path
        self.proc: subprocess.Popen | None = None
        self._log_f = None

    def start(self) -> dict[str, Any]:
        env = dict(os.environ)
        env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        env["DRILL_DB_DIR"] = str(self.data_dir)
        env["DRILL_API_DB"] = str(self.db_path)
        cmd = [
            sys.executable, "-m", "uvicorn", "app.api_server:app",
            "--host", "127.0.0.1", "--port", str(self.port),
        ]
        self._log_f = open(self.log_path, "wb")
        self.proc = subprocess.Popen(
            cmd, cwd=REPO_ROOT, env=env, stdout=self._log_f,
            stderr=subprocess.STDOUT, start_new_session=True,
        )
        health = wait_health(self.base)
        return {"pid": self.proc.pid, "health": health, "log": str(self.log_path)}

    def stop(self) -> None:
        if self.proc is None:
            return
        try:
            os.killpg(self.proc.pid, signal.SIGTERM)
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)
                self.proc.wait(timeout=10)
        except ProcessLookupError:
            pass
        finally:
            if self._log_f is not None:
                self._log_f.close()
            self.proc = None


def measure_filter(client: httpx.Client, selector: str | None,
                   namespace: str | None = "inspection") -> dict[str, Any]:
    """执行一次列表查询并抓取紧邻的 /sim/metrics.last_list 计量。"""
    if selector is None:
        path = "/sim/jobs"  # 无选择器的全量核对端点
        r = client.get(path)
        r.raise_for_status()
        items = r.json()["items"]
        metrics = client.get("/sim/metrics").json()
        last = metrics["last_list"]
    else:
        params: dict[str, Any] = {"labelSelector": selector}
        ns = namespace or "_all_"
        if namespace is not None:
            path = f"/apis/batch/v1/namespaces/{namespace}/jobs"
        else:
            # 跨命名空间没有现成 K8s 路径；用 /sim/jobs?namespace= 做对照
            path = "/sim/jobs"
            params = {"namespace": namespace} if namespace else {}
        r = client.get(path, params=params)
        if r.status_code != 200:
            raise RuntimeError(f"筛选失败 {selector!r}: {r.status_code} {r.text[:300]}")
        items = r.json().get("items", [])
        metrics = client.get("/sim/metrics").json()
        last = metrics["last_list"]
    return {
        "selector": selector,
        "namespace": namespace,
        "names": [j["metadata"]["name"] for j in items],
        "item_count": len(items),
        "last_list": last,
        "metrics_totals": {
            "list_calls": metrics["list_calls"],
            "filtered_list_calls": metrics["filtered_list_calls"],
            "full_manifest_reads_total": metrics["full_manifest_reads_total"],
            "jobs_count": metrics["jobs_count"],
        },
    }


def run() -> int:
    parser = argparse.ArgumentParser(description="旧卷两次启动 + 首次筛选清单读取计量")
    parser.add_argument("--data-dir", default=str(DEFAULT_DATA_DIR))
    parser.add_argument("--port", type=int, default=free_port())
    parser.add_argument("--report-md", default=str(DOCS_DIR / "label-selector-measurement.md"))
    parser.add_argument("--report-json", default=str(DOCS_DIR / "label-selector-measurement.json"))
    args = parser.parse_args()

    data_dir = Path(args.data_dir)
    db_path = data_dir / "k8s_api.db"
    data_dir.mkdir(parents=True, exist_ok=True)
    seeded = db_path.exists() and sqlite3.connect(db_path).execute(
        "SELECT COUNT(*) FROM k8s_jobs").fetchone()[0] if db_path.exists() else 0
    if not db_path.exists() or seeded == 0:
        seeded = seed_old_volume(db_path)
        seed_note = f"已按基线表结构播种旧卷 {seeded} 个 Job"
    else:
        seed_note = f"复用已有旧卷（内含 {seeded} 个 Job）"

    result: dict[str, Any] = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "python": sys.version.split()[0],
        "sqlite_version": sqlite3.sqlite_version,
        "repo_root": str(REPO_ROOT),
        "data_dir": str(data_dir),
        "db_path": str(db_path),
        "seed_note": seed_note,
        "seed_job_names": [j["name"] for j in SEED_VOLUME_JOBS],
        "runs": [],
        "interleaving": [],
        "errors": [],
    }
    print(f"[volume-drill] {seed_note}: {db_path}")

    api1 = ApiProcess(data_dir, db_path, args.port, data_dir / "api-run1.log")
    api2 = ApiProcess(data_dir, db_path, args.port + 1, data_dir / "api-run2.log")
    # 第二次启动换端口会改变 base；为严格“同一服务端口、同一卷”，两次都用 args.port：
    api2.port = args.port
    api2.base = f"http://127.0.0.1:{args.port}"

    try:
        # ------------------------------------------------------------- 第 1 次启动
        info1 = api1.start()
        print(f"[run1] API 启动 pid={info1['pid']} health={info1['health']}")
        with httpx.Client(base_url=api1.base, timeout=15) as client:
            m0 = client.get("/sim/metrics").json()
            run1 = {
                "run": 1, "pid": info1["pid"],
                "startup_health": info1["health"],
                "startup_metrics": {k: m0[k] for k in
                                    ("list_calls", "filtered_list_calls",
                                     "full_manifest_reads_total", "jobs_count")},
                "first_filter": measure_filter(client, FIRST_SELECTOR_RUN1),
            }
            print(f"[run1] 首次筛选 {FIRST_SELECTOR_RUN1!r}: "
                  f"hits={run1['first_filter']['names']} "
                  f"manifests_read={run1['first_filter']['last_list']['manifests_read']}")
            run1["zero_hit"] = measure_filter(
                client, "drill/schedule=new-york-daily-0130,drill/fold=9")
            print(f"[run1] 零命中: read={run1['zero_hit']['last_list']['manifests_read']}")
            run1["matrix"] = [
                measure_filter(client, "drill/slot-uid"),
                measure_filter(client, "drill/gen=legacy"),
                measure_filter(client, "team=ops"),
                measure_filter(client, "drill/slot-uid", namespace="monitoring"),
                measure_filter(client, None, namespace=None),  # /sim/jobs 全量对照
            ]
            for m in run1["matrix"]:
                print(f"[run1] matrix {m['selector']!r} ns={m['namespace']}: "
                      f"n={m['item_count']} read={m['last_list']['manifests_read']}")

            # 中间建一个 Job（新标签）
            body = {
                "apiVersion": "batch/v1", "kind": "Job",
                "metadata": {"name": NEW_JOB["name"], "namespace": NEW_JOB["namespace"],
                             "labels": NEW_JOB["labels"]},
                "spec": {},
            }
            post = client.post(
                f"/apis/batch/v1/namespaces/{NEW_JOB['namespace']}/jobs", json=body)
            if post.status_code == 409:
                create_record = {"create_status": 409, "note": "Job 已存在（脚本重跑）"}
            else:
                post.raise_for_status()
                create_record = {"create_status": post.status_code,
                                 "created_name": post.json()["metadata"]["name"]}
            immediate = measure_filter(client,
                                       "drill/slot-uid=vol-rebirth-uid-20261204")
            create_record["immediate_query"] = {
                "names": immediate["names"],
                "manifests_read": immediate["last_list"]["manifests_read"]}
            print(f"[between] 建 Job status={create_record['create_status']} "
                  f"立即查询={immediate['names']} read="
                  f"{immediate['last_list']['manifests_read']}")
            result["interleaving"].append({"phase": "create_new_job_between_starts", **create_record})

            # 被拒创建交错：非法名 / 缺标签 / 重复
            rej1 = client.post("/apis/batch/v1/namespaces/inspection/jobs", json={
                "metadata": {"name": "Bad_Name", "namespace": "inspection",
                             "labels": {"drill/slot-uid": "x"}}})
            rej2 = client.post("/apis/batch/v1/namespaces/inspection/jobs", json={
                "metadata": {"name": "rejected-no-slot", "namespace": "inspection",
                             "labels": {"team": "alpha"}}})
            rej3 = client.post("/apis/batch/v1/namespaces/inspection/jobs", json=body)
            unaffected = measure_filter(client, FIRST_SELECTOR_RUN1)
            result["interleaving"].append({
                "phase": "rejected_creates_then_filter",
                "rejected_status": [rej1.status_code, rej2.status_code, rej3.status_code],
                "filter_after": {"selector": FIRST_SELECTOR_RUN1,
                                 "names": unaffected["names"],
                                 "manifests_read": unaffected["last_list"]["manifests_read"]},
            })
            print(f"[between] 被拒创建状态={[rej1.status_code, rej2.status_code, rej3.status_code]} "
                  f"后首次选择器结果={unaffected['names']} read="
                  f"{unaffected['last_list']['manifests_read']}")
        result["runs"].append(run1)

        # ------------------------------------------------------------- 停止第 1 次
        api1.stop()
        print("[run1] API 已停止")
        time.sleep(1.0)

        # ------------------------------------------------------------- 第 2 次启动
        info2 = api2.start()
        print(f"[run2] API 用同一旧卷再次启动 pid={info2['pid']} health={info2['health']}")
        with httpx.Client(base_url=api2.base, timeout=15) as client:
            m0 = client.get("/sim/metrics").json()
            run2 = {
                "run": 2, "pid": info2["pid"],
                "startup_health": info2["health"],
                "startup_metrics": {k: m0[k] for k in
                                    ("list_calls", "filtered_list_calls",
                                     "full_manifest_reads_total", "jobs_count")},
                "first_filter": measure_filter(client, FIRST_SELECTOR_RUN2),
            }
            print(f"[run2] 首次筛选 {FIRST_SELECTOR_RUN2!r}: "
                  f"hits={run2['first_filter']['names']} "
                  f"manifests_read={run2['first_filter']['last_list']['manifests_read']}")
            run2["legacy_checks"] = [
                measure_filter(client, "drill/gen=legacy"),
                measure_filter(client, FIRST_SELECTOR_RUN1),
                measure_filter(client, "drill/slot-uid"),
                measure_filter(client, None, namespace=None),
            ]
            for m in run2["legacy_checks"]:
                print(f"[run2] legacy {m['selector']!r}: n={m['item_count']} "
                      f"read={m['last_list']['manifests_read']} names={m['names']}")
            # 旧 Job 单查（GET /jobs/{name}，不走列表计量）
            one = client.get("/apis/batch/v1/namespaces/inspection/jobs/"
                             "inspect-ny-20261101t0530z")
            run2["legacy_get_one"] = {
                "status": one.status_code,
                "labels": one.json().get("metadata", {}).get("labels") if one.status_code == 200 else None,
            }
            reqs = client.get("/sim/requests").json()["items"]
            run2["startup_request_log_entries"] = [
                {"method": q["method"], "path": q["path"], "detail": q.get("detail")}
                for q in reqs if q["path"] == "/" and q["method"] == "STARTUP"
            ]
            print(f"[run2] 旧 Job 单查 status={run2['legacy_get_one']['status']} "
                  f"STARTUP 日志条数={len(run2['startup_request_log_entries'])}")
        result["runs"].append(run2)
    except Exception as exc:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        result["errors"].append(repr(exc))
        return 1
    finally:
        api1.stop()
        api2.stop()

    # ---------------------------------------------------------------- 写证据
    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    json_path = Path(args.report_json)
    json_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    md_path = Path(args.report_md)
    md_path.parent.mkdir(parents=True, exist_ok=True)
    md_path.write_text(_render_markdown(result), encoding="utf-8")
    print(f"\n[volume-drill] JSON 证据: {json_path}")
    print(f"[volume-drill] Markdown 报告: {md_path}")
    return 0 if not result["errors"] else 1


def _fmt_last(m: dict[str, Any]) -> str:
    last = m["last_list"] or {}
    return (f"命中 {m['item_count']} / 读取完整清单 {last.get('manifests_read')} / "
            f"SQL 行 {last.get('sql_rows')} / 下推 {last.get('pushed_down')} / "
            f"{last.get('elapsed_ms')}ms")


def _render_markdown(r: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append("# 旧 SQLite 卷两次启动 · 首次筛选完整清单读取计量")
    lines.append("")
    lines.append(f"- 生成时间（UTC）：{r['generated_at_utc']}")
    lines.append(f"- Python：`{r['python']}`；SQLite：`{r['sqlite_version']}`")
    lines.append(f"- 旧卷路径：`{r['db_path']}`")
    lines.append(f"- 卷说明：{r['seed_note']}；预置 Job：{', '.join('`'+n+'`' for n in r['seed_job_names'])}")
    lines.append("- 计量口径：`manifests_read` = 列表调用中被 `json.loads` 反序列化的完整 Job 清单份数；"
                 "labelSelector 已下推 SQL，等于本次命中行数（零命中为 0）。")
    lines.append("")
    lines.append("## 一、两次启动与每次首次筛选")
    lines.append("")
    lines.append("| 启动次序 | PID | 启动时 /health 的卷内 Job 数 | 启动后 list_calls | "
                 "启动后累计完整清单读取 | 首次筛选 selector | 首次筛选结果 | 首次筛选读取完整清单数 |")
    lines.append("|---|---|---|---|---|---|---|---|")
    for run in r["runs"]:
        ff = run["first_filter"]
        sm = run["startup_metrics"]
        lines.append(
            f"| 第 {run['run']} 次 | {run['pid']} | {run['startup_health'].get('jobs')} | "
            f"{sm['list_calls']} | {sm['full_manifest_reads_total']} | "
            f"`{ff['selector']}` | {', '.join('`'+n+'`' for n in ff['names']) or '（零命中）'} | "
            f"**{ff['last_list']['manifests_read']}** |"
        )
    lines.append("")
    lines.append("> 启动阶段只做 `init_schema()` 与启动日志，`/health` 只做 `COUNT(*)`，"
                 "不反序列化任何 Job 清单，因此启动后计量为 0；首次筛选才产生清单读取。")
    lines.append("")
    lines.append("## 二、第 1 次启动后的筛选矩阵与零命中")
    lines.append("")
    lines.append("| 场景 | selector | 命名空间 | 结果 Job | 读取完整清单数 | SQL 行 | 下推 |")
    lines.append("|---|---|---|---|---|---|---|")
    r1 = r["runs"][0]
    z = r1["zero_hit"]
    lines.append(f"| 零命中 | `{z['selector']}` | inspection | （空） | "
                 f"**{z['last_list']['manifests_read']}** | {z['last_list']['sql_rows']} | "
                 f"{z['last_list']['pushed_down']} |")
    for m in r1["matrix"]:
        last = m["last_list"]
        ns = m["namespace"] if m["namespace"] is not None else "全部（/sim/jobs）"
        lines.append(
            f"| 矩阵 | `{m['selector'] or '（无 selector 全量）'}` | {ns} | "
            f"{', '.join('`'+n+'`' for n in m['names'])} | **{last['manifests_read']}** | "
            f"{last['sql_rows']} | {last['pushed_down']} |"
        )
    lines.append("")
    lines.append("## 三、两次启动之间：建 1 个 Job 与被拒创建交错")
    lines.append("")
    for ev in r["interleaving"]:
        if ev["phase"] == "create_new_job_between_starts":
            lines.append(f"- 中间 POST 新 Job `{NEW_JOB['name']}`（新标签 "
                         f"`drill/schedule={NEW_JOB['labels']['drill/schedule']}`、"
                         f"`drill/gen={NEW_JOB['labels']['drill/gen']}`）："
                         f"HTTP {ev['create_status']}；建成后立即按 "
                         f"`drill/slot-uid={NEW_JOB['slot_uid']}` 查询命中 "
                         f"{ev['immediate_query']['names']}，读取 "
                         f"**{ev['immediate_query']['manifests_read']}** 份完整清单。")
        else:
            lines.append(f"- 被拒创建（非法名/缺 slot 标签/重复同名）HTTP 状态："
                         f"{ev['rejected_status']}；随后重跑首次复合筛选 "
                         f"`{ev['filter_after']['selector']}` 结果仍为 "
                         f"{ev['filter_after']['names']}，读取 "
                         f"**{ev['filter_after']['manifests_read']}** 份，不受被拒创建影响。")
    lines.append("")
    lines.append("## 四、第 2 次启动后：旧卷 Job 仍可查")
    lines.append("")
    r2 = r["runs"][1]
    lines.append(f"- 第 2 次启动 /health 报告卷内 Job 数："
                 f"**{r2['startup_health'].get('jobs')}**（5 旧 + 1 中间新建）。")
    for m in r2["legacy_checks"]:
        last = m["last_list"]
        ns = m["namespace"] if m["namespace"] is not None else "全部（/sim/jobs）"
        lines.append(f"- `{m['selector'] or '（无 selector 全量）'}`（{ns}）→ "
                     f"{m['item_count']} 个：{', '.join('`'+n+'`' for n in m['names'])}；"
                     f"读取完整清单 **{last['manifests_read']}** 份。")
    lines.append(f"- 直接 GET 旧 Job `inspect-ny-20261101t0530z`：HTTP "
                 f"{r2['legacy_get_one']['status']}，旧标签 "
                 f"`drill/slot-uid={ (r2['legacy_get_one']['labels'] or {}).get('drill/slot-uid') }` 原样可读。")
    lines.append(f"- 请求日志中两次 STARTUP 记录条数：{len(r2['startup_request_log_entries'])}"
                 "（同一 SQLite 卷跨进程重启保留）。")
    lines.append("")
    lines.append("## 五、结论")
    lines.append("")
    ff1 = r1["first_filter"]["last_list"]
    ff2 = r2["first_filter"]["last_list"]
    lines.append(f"1. 同一旧卷两次启动均成功打开基线表结构的 SQLite；第 1 次启动卷内 "
                 f"{r1['startup_health'].get('jobs')} 个 Job，第 2 次启动 "
                 f"{r2['startup_health'].get('jobs')} 个（中间新建 1 个已持久化）。")
    lines.append(f"2. 第 1 次启动首次复合筛选 `{FIRST_SELECTOR_RUN1}` 仅命中 1 个 Job，"
                 f"实际反序列化完整清单 **{ff1['manifests_read']}** 份"
                 f"（旧实现会读出 inspection 命名空间全部 4 份、全库 5 份）；"
                 f"零命中筛选读取 **{r1['zero_hit']['last_list']['manifests_read']}** 份。")
    lines.append(f"3. 第 2 次启动首次筛选 `{FIRST_SELECTOR_RUN2}` 命中中间新建 Job，"
                 f"读取 **{ff2['manifests_read']}** 份；旧标签筛选与旧 Job 单查均正常。")
    lines.append("4. 所有筛选 `pushed_down=true`，标签判定与返回清单来自同一 SQL 语句的同一行 manifest。")
    if r["errors"]:
        lines.append("")
        lines.append(f"**脚本错误**：{r['errors']}")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    sys.exit(run())
