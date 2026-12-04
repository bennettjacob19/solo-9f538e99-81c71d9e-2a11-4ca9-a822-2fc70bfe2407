#!/usr/bin/env python3
"""在已运行的双服务栈上做 labelSelector 优化演示（对应 Docker Compose 启动后的 /docs 操作）。

前置（与 docker-compose.yml 相同的两个 uvicorn 命令）：

    # 模拟 API（:8001，Swagger 在 /docs）
    DRILL_API_DB=/tmp/cron-drill-compose-demo/data/k8s_api.db \\
      /tmp/cron-drill-venv/bin/python -m uvicorn app.api_server:app \\
      --host 0.0.0.0 --port 8001
    # 控制器（:8000，Swagger 在 /docs）
    DRILL_CONTROLLER_DB=/tmp/cron-drill-compose-demo/data/controller.db \\
    K8S_API_BASE_URL=http://127.0.0.1:8001 \\
      /tmp/cron-drill-venv/bin/python -m uvicorn app.main:app \\
      --host 0.0.0.0 --port 8000

然后：

    /tmp/cron-drill-venv/bin/python scripts/docs_demo.py | tee docs/label-selector-docs-demo.log

脚本只依赖 httpx，全部调用都是 Swagger UI “Try it out” 会发出的同一批 HTTP 请求。
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Any

import httpx

API_BASE_DEFAULT = "http://127.0.0.1:8001"
CTL_BASE_DEFAULT = "http://127.0.0.1:8000"


def line(title: str) -> None:
    print(f"\n{'=' * 78}\n{title}\n{'=' * 78}")


def show(label: str, value: Any) -> None:
    if isinstance(value, (dict, list)):
        print(f"{label}: {json.dumps(value, ensure_ascii=False, indent=2)[:1600]}")
    else:
        print(f"{label}: {value}")


def wait_ready(client: httpx.Client, url: str, name: str, timeout: float = 60) -> None:
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        try:
            r = client.get(url, timeout=5)
            if r.status_code == 200:
                print(f"[ready] {name} {url} -> 200")
                return
            last = f"HTTP {r.status_code}"
        except Exception as exc:  # noqa: BLE001
            last = repr(exc)
        time.sleep(0.5)
    raise SystemExit(f"{name} 未就绪 {url}: {last}")


def demo_api_docs_and_selectors(api: httpx.Client) -> None:
    line("A. 模拟 API 的 /docs 与 OpenAPI（http://localhost:8001/docs）")
    docs = api.get("/docs")
    print(f"GET /docs -> {docs.status_code}; Swagger UI 标记={'swagger' in docs.text.lower()}")
    spec = api.get("/openapi.json").json()
    op = spec["paths"]["/apis/batch/v1/namespaces/{namespace}/jobs"]["get"]
    param = next(p for p in op["parameters"] if p["name"] == "labelSelector")
    print("labelSelector 参数 location=", param["in"], "required=", param.get("required"))
    print("description 摘要:", param["description"].replace("\n", " ")[:220], "...")
    examples = param.get("examples") or param.get("schema", {}).get("examples") or {}
    print("Swagger 内置示例:", list(examples.keys()))

    line("B. 准备受控数据（POST /sim/reset 后经 K8s API 建 4 个 Job）")
    api.post("/sim/reset")
    seeds = [
        ("demo-alpha-01", "inspection", {
            "drill/slot-uid": "demo-uid-alpha-01", "drill/schedule": "daily-0130",
            "drill/fold": "0", "team": "alpha"}),
        ("demo-alpha-02", "inspection", {
            "drill/slot-uid": "demo-uid-alpha-02", "drill/schedule": "daily-0130",
            "drill/fold": "1", "team": "alpha"}),
        ("demo-gold-01", "inspection", {
            "drill/slot-uid": "demo-uid-gold-01", "drill/schedule": "daily-0130",
            "drill/fold": "1", "team": "alpha", "tier": "gold"}),
        ("demo-ops-01", "inspection", {
            "drill/slot-uid": "demo-uid-ops-01", "drill/schedule": "nightly-backup",
            "drill/fold": "0", "team": "ops"}),
    ]
    for name, ns, labels in seeds:
        body = {"apiVersion": "batch/v1", "kind": "Job",
                "metadata": {"name": name, "namespace": ns, "labels": labels}, "spec": {}}
        r = api.post(f"/apis/batch/v1/namespaces/{ns}/jobs", json=body)
        print(f"POST {name} -> {r.status_code}")
    print("GET /health ->", api.get("/health").json())

    line("C. 在 /docs 中逐个尝试 labelSelector（等值/存在/逗号并列/零命中）")
    cases = [
        "drill/slot-uid=demo-uid-alpha-02",
        "drill/schedule=daily-0130,drill/fold=1",
        "team=alpha,tier",
        "!tier,team=alpha",
        "team",
        "drill/schedule=zero-hit",
    ]
    for selector in cases:
        r = api.get("/apis/batch/v1/namespaces/inspection/jobs",
                     params={"labelSelector": selector})
        data = r.json()
        names = [j["metadata"]["name"] for j in data.get("items", [])]
        metrics = api.get("/sim/metrics").json()["last_list"]
        print(f"\nlabelSelector={selector!r}")
        print(f"  HTTP {r.status_code} kind={data.get('kind')} "
              f"resourceVersion={data.get('metadata', {}).get('resourceVersion')} "
              f"items={names}")
        print(f"  读取计量: manifests_read={metrics['manifests_read']} "
              f"sql_rows={metrics['sql_rows']} pushed_down={metrics['pushed_down']} "
              f"elapsed_ms={metrics['elapsed_ms']}")

    line("D. 非法选择器 -> 400 K8s Status；创建被拒不影响筛选；新 Job 立即可查")
    bad = api.get("/apis/batch/v1/namespaces/inspection/jobs",
                  params={"labelSelector": "=broken"})
    print("非法选择器:", bad.status_code, bad.json().get("reason"),
          "-", bad.json().get("message"))
    before = [j["metadata"]["name"] for j in api.get(
        "/apis/batch/v1/namespaces/inspection/jobs",
        params={"labelSelector": "team=alpha"}).json()["items"]]
    r1 = api.post("/apis/batch/v1/namespaces/inspection/jobs",
                  json={"metadata": {"name": "Bad_Name", "namespace": "inspection",
                                    "labels": {"drill/slot-uid": "x"}}, "spec": {}})
    r2 = api.post("/apis/batch/v1/namespaces/inspection/jobs",
                  json={"metadata": {"name": "demo-alpha-01", "namespace": "inspection",
                                    "labels": {"drill/slot-uid": "demo-uid-alpha-01"}},
                        "spec": {}})
    after = [j["metadata"]["name"] for j in api.get(
        "/apis/batch/v1/namespaces/inspection/jobs",
        params={"labelSelector": "team=alpha"}).json()["items"]]
    print(f"被拒创建: 非法名={r1.status_code} 重复={r2.status_code}；"
          f"筛选 before={before} after={after}")
    fresh = api.post("/apis/batch/v1/namespaces/inspection/jobs", json={
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": "demo-fresh-01", "namespace": "inspection",
                     "labels": {"drill/slot-uid": "demo-uid-fresh", "team": "gamma"}},
        "spec": {}})
    hit = api.get("/apis/batch/v1/namespaces/inspection/jobs",
                  params={"labelSelector": "team=gamma"}).json()["items"]
    print(f"新建 demo-fresh-01 -> {fresh.status_code}；立即 team=gamma 命中="
          f"{[j['metadata']['name'] for j in hit]}")


def demo_controller_receipt_lost(ctl: httpx.Client, api: httpx.Client) -> None:
    line("E. 控制器链路：丢回执后重启对账（控制器 :8000 /docs 的同一套操作）")
    health = ctl.get("/api/health").json()
    print("控制器健康:", health["controller"], "| API 可达:",
          health["api_server"].get("reachable"), "| api:", health["api_base_url"])

    cfg = {
        "timezone": "America/New_York", "local_time": "01:30",
        "dates": ["2026-11-01"], "initial_clock": "2026-11-01T04:00:00Z",
        "outage_start": "2026-11-01T05:00:00Z",
        "outage_end": "2026-11-01T07:30:00Z",
        "catchup_deadline": "2026-11-01T12:00:00Z", "namespace": "inspection",
    }
    r = ctl.post("/api/drill/config", json=cfg)
    print("POST /api/drill/config ->", r.status_code,
          "slots=", [s["job_name"] for s in r.json()["slots"]],
          "api_reset=", r.json()["api_reset"].get("reset"))
    ctl.post("/api/clock/advance", json={"to": "2026-11-01T07:30:00Z"})
    print("时钟推进到 2026-11-01T07:30Z")
    fault_resp = ctl.post("/api/fault", json={"mode": "drop_response_after_commit", "one_shot": True}).json()
    print("故障武装:", fault_resp["fault"]["mode"], "active=", fault_resp["fault"]["active"])

    r1 = ctl.post("/api/controller/round", json={"quota": 4, "note": "docs-demo 丢回执轮"}).json()
    print("\n第 1 轮:", r1["summary"])
    for c in r1["calls"]:
        print(f"  call#{c['seq']} {c['kind']:6} {c['op']:12} "
              f"slot={c.get('slot_uid')} HTTP={c.get('http_status')} result={c['result']}")
    slots = {s["slot_uid"]: s for s in ctl.get("/api/slots").json()["items"]}
    u1 = "0130-20261101T0530Z"
    print("第一个计划点状态:", slots[u1]["status"], "| last_result:", slots[u1]["last_result"])
    jobs = api.get("/sim/jobs").json()["items"]
    print("模拟 API 实际 Job:", sorted(j["metadata"]["name"] for j in jobs))

    print("\nPOST /api/controller/restart（进程内运行时重载；真实进程重启见 self_test S5）")
    rr = ctl.post("/api/controller/restart", json={}).json()
    print("restarted=", rr["restarted"], "pid=", rr["pid"], "slots_persisted=", rr["slots_persisted"])

    r2 = ctl.post("/api/controller/round", json={"quota": 3, "note": "docs-demo 重启对账"}).json()
    print("\n对账轮:", r2["summary"])
    for c in r2["calls"]:
        print(f"  call#{c['seq']} {c['kind']:6} {c['op']:12} "
              f"slot={c.get('slot_uid')} HTTP={c.get('http_status')} result={c['result']}")
    slots = {s["slot_uid"]: s for s in ctl.get("/api/slots").json()["items"]}
    print("对账后第一个计划点:", slots[u1]["status"], "| last_result:", slots[u1]["last_result"],
          "| actual=", slots[u1].get("job_name_actual"))
    metrics = api.get("/sim/metrics").json()["last_list"]
    print("API 最后一次列表计量（对账查询）:",
          f"selector={metrics['selector']} read={metrics['manifests_read']} "
          f"returned={metrics['items_returned']} pushed={metrics['pushed_down']}")
    jobs = api.get("/sim/jobs").json()["items"]
    print("对账后 API Job 数:", len(jobs), "（无重复创建）")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api-base", default=API_BASE_DEFAULT)
    parser.add_argument("--controller-base", default=CTL_BASE_DEFAULT)
    args = parser.parse_args()

    api = httpx.Client(base_url=args.api_base, timeout=30)
    ctl = httpx.Client(base_url=args.controller_base, timeout=60)
    try:
        wait_ready(api, "/health", "模拟 API")
        wait_ready(ctl, "/api/health", "控制器")
        demo_api_docs_and_selectors(api)
        demo_controller_receipt_lost(ctl, api)
        line(f"演示完成：模拟 API /docs = {args.api_base}/docs；"
             f"控制器 /docs = {args.controller_base}/docs")
        print("全部演示步骤执行完毕。")
        return 0
    except Exception as exc:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        print("DEMO_FAILED:", repr(exc), file=sys.stderr)
        return 1
    finally:
        api.close()
        ctl.close()


if __name__ == "__main__":
    sys.exit(main())
