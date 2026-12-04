"""模拟 Kubernetes API Server（Batch/v1 Job）。

仅实现演练需要的最小表面：

* ``GET  /health``
* ``GET  /apis/batch/v1/namespaces/{ns}/jobs``（支持完整 ``labelSelector``：
  等值 ``key=value``/``key==value``、不等值 ``key!=value``、存在 ``key``、
  不存在 ``!key``、逗号并列 AND；筛选下推 SQLite，只读取命中的完整清单）
* ``POST /apis/batch/v1/namespaces/{ns}/jobs``（按 name 与 slot 标签双重去重）
* ``GET  /apis/batch/v1/namespaces/{ns}/jobs/{name}``
* ``POST /sim/reset``、``GET /sim/jobs``、``GET /sim/requests``、
  ``GET /sim/metrics``（演练核对与清单读取计量用）

它是**独立进程/容器**，控制器通过 HTTP 调用它；调用额度由控制器每轮计数。
"""

from __future__ import annotations

import re
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware

from . import settings
from .k8s_store import JobAlreadyExists, K8sStore
from .label_selector import LabelSelectorError

_LABEL_SLOT = "drill/slot-uid"
_NAME_RE = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")

# 供 /docs 参数说明与脚本复用的选择器语法说明
_LABEL_SELECTOR_DESCRIPTION = (
    "K8s 风格标签选择器；多个逗号分隔的条件按 AND 处理，"
    "且必须由同一个 Job 同时满足。支持：\n\n"
    "- 等值：`drill/slot-uid=0130-20261101T0530Z` 或 `key==value`；\n"
    "- 不等值：`drill/fold!=1`；\n"
    "- 标签存在：`drill/slot-uid`；标签不存在：`!tier`；\n"
    "- 逗号并列：`drill/schedule=new-york-daily-0130,drill/fold=1`。\n\n"
    "筛选在 SQLite 内按同一行 manifest 的 labels 下推完成，"
    "响应格式与顺序（按 name 升序）保持不变；语法非法返回 400。"
)
_LABEL_SELECTOR_EXAMPLES = {
    "equality_slot": {
        "summary": "按幂等 slot-uid 等值查询（控制器丢回执对账所用）",
        "value": "drill/slot-uid=0130-20261101T0530Z",
    },
    "compound_and": {
        "summary": "逗号并列：同一 Job 同时满足 schedule 与 fold",
        "value": "drill/schedule=new-york-daily-0130,drill/fold=1",
    },
    "existence": {
        "summary": "标签存在性（带 drill/slot-uid 的全部 Job）",
        "value": "drill/slot-uid",
    },
    "not_exists": {
        "summary": "标签不存在（没有 tier 的 Job）",
        "value": "!tier",
    },
    "zero_hit": {
        "summary": "零命中示例（返回 items=[]，仍为 200）",
        "value": "drill/schedule=does-not-exist",
    },
}

store = K8sStore(settings.API_DB)


@asynccontextmanager
async def lifespan(app: FastAPI):
    store.init_schema()
    store.log_request("STARTUP", "/", 200, f"simulated k8s api ready, db={settings.API_DB}")
    yield


app = FastAPI(
    title="模拟 Kubernetes API Server — CronJob 补跑演练",
    version="1.0.0",
    description=(
        "本地演练用的 K8s Batch/v1 Job API 替身。控制器（app.main）通过 HTTP 调用本服务；"
        "所有请求与 Job 持久化在独立 SQLite 文件中。"
    ),
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def log_requests(request: Request, call_next):
    try:
        response = await call_next(request)
        status = response.status_code
    except Exception as exc:  # noqa: BLE001
        store.log_request(request.method, request.url.path, 500, repr(exc))
        raise
    if request.url.path.startswith(("/apis/", "/sim/")):
        # 保留查询串（含 labelSelector），便于在 /sim/requests 中核对
        # 每次筛选实际使用的选择器；POST 等无查询串时仍只记路径。
        logged_path = request.url.path
        if request.url.query:
            logged_path = f"{logged_path}?{request.url.query}"
        store.log_request(request.method, logged_path, status)
    return response


def _k8s_error(status: int, reason: str, message: str, code: int | None = None) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={
            "kind": "Status",
            "apiVersion": "v1",
            "metadata": {},
            "status": "Failure",
            "reason": reason,
            "message": message,
            "code": code or status,
        },
    )


@app.get("/health", tags=["模拟 API"])
def health() -> dict[str, Any]:
    return {"status": "ok", "service": "simulated-k8s-api", "jobs": store.count()}


@app.get("/sim/state", tags=["演练核对"])
def sim_state() -> dict[str, Any]:
    return {"jobs_count": store.count(), "jobs": store.list_jobs(), "requests": store.list_requests()}


@app.get("/sim/jobs", tags=["演练核对"])
def sim_jobs(namespace: str | None = None) -> dict[str, Any]:
    jobs = store.list_jobs(namespace=namespace)
    return {"count": len(jobs), "items": jobs}


@app.get("/sim/requests", tags=["演练核对"])
def sim_requests() -> dict[str, Any]:
    reqs = store.list_requests()
    return {"count": len(reqs), "items": reqs}


@app.get("/sim/metrics", tags=["演练核对"],
         summary="列表读取计量：各次筛选读取的完整清单数（验证下推效果）")
def sim_metrics() -> dict[str, Any]:
    return store.list_metrics()


@app.post("/sim/reset", tags=["演练核对"])
def sim_reset() -> dict[str, Any]:
    store.reset()
    store.log_request("POST", "/sim/reset", 200, "all jobs and request logs cleared")
    return {"reset": True, "jobs_count": store.count()}


@app.get("/apis/batch/v1/namespaces/{namespace}/jobs", tags=["K8s API"],
         summary="列出命名空间内的 Job（支持 labelSelector 等值/存在/逗号并列 AND）")
def list_jobs(
    namespace: str,
    labelSelector: str | None = Query(
        default=None,
        description=_LABEL_SELECTOR_DESCRIPTION,
        examples=_LABEL_SELECTOR_EXAMPLES,
    ),
) -> JSONResponse:
    try:
        items = store.list_jobs(namespace=namespace, label_selector=labelSelector)
    except LabelSelectorError as exc:
        return _k8s_error(
            400, "BadRequest", f"无法解析 labelSelector {labelSelector!r}: {exc}",
        )
    return JSONResponse(
        status_code=200,
        content={
            "apiVersion": "batch/v1",
            "kind": "JobList",
            "metadata": {"resourceVersion": "1"},
            "items": items,
        },
    )


@app.post("/apis/batch/v1/namespaces/{namespace}/jobs", tags=["K8s API"])
async def create_job(namespace: str, request: Request) -> JSONResponse:
    try:
        body = await request.json()
    except Exception:  # noqa: BLE001
        return _k8s_error(400, "BadRequest", "request body must be JSON")

    metadata = body.get("metadata") or {}
    name = metadata.get("name")
    if not name or not _NAME_RE.match(name) or len(name) > 63:
        return _k8s_error(
            422, "Invalid",
            f"Job name {name!r} 不符合 K8s 命名规则（小写字母/数字/连字符，<=63）",
        )
    if metadata.get("namespace") and metadata["namespace"] != namespace:
        return _k8s_error(422, "Invalid", "metadata.namespace 与路径 namespace 不一致")
    labels = metadata.get("labels") or {}
    if not labels.get(_LABEL_SLOT):
        return _k8s_error(422, "Invalid", f"缺少标签 {_LABEL_SLOT}（演练幂等键）")

    # 以路径 namespace 为准落库
    body.setdefault("metadata", {})["namespace"] = namespace
    try:
        job = store.insert_job(body)
    except JobAlreadyExists as exc:
        return _k8s_error(
            409, "AlreadyExists",
            f"Job {exc.name} 已存在（slot={exc.slot_uid}）；每个计划点最多一个 Job",
        )
    except ValueError as exc:
        return _k8s_error(422, "Invalid", str(exc))

    return JSONResponse(status_code=201, content=job)


@app.get("/apis/batch/v1/namespaces/{namespace}/jobs/{name}", tags=["K8s API"])
def get_job(namespace: str, name: str) -> JSONResponse:
    job = store.get_job(name)
    if job is None or job.get("metadata", {}).get("namespace") != namespace:
        return _k8s_error(404, "NotFound", f"Job {name} not found in namespace {namespace}")
    return JSONResponse(status_code=200, content=job)
