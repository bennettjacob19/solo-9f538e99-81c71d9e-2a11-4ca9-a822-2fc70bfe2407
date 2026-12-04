"""labelSelector 优化测试：

* 解析器语法：等值（``=``/``==``）、不等值（``!=``）、存在（``key``）、
  不存在（``!key``）、逗号并列 AND、非法语法报错；
* K8sStore 下推筛选：结果与纯 Python 参考实现一致、保持 name 升序、
  计量 ``manifests_read`` 恰为命中的完整清单数（首次/零命中同理）；
* 旧 SQLite 卷（基线表结构 + 直接写入的已提交 Job）仍可查；
* 清空后重建同名 Job、按新标签筛选；
* HTTP 层（TestClient）：返回格式/顺序不变、非法选择器 400、
  创建被拒不影响筛选、新 Job 立即可查、/docs 与 OpenAPI 文档化。
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.k8s_store import K8sStore
from app.label_selector import (
    LabelSelectorError,
    parse_selector,
    selector_matches,
)

NAMESPACE = "inspection"


def make_manifest(name: str, labels: dict[str, str],
                  namespace: str = NAMESPACE) -> dict[str, Any]:
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": labels,
        },
        "spec": {"template": {"spec": {"containers": []}}},
    }


SEED_JOBS: list[dict[str, Any]] = [
    make_manifest("sel-alpha-01", {
        "drill/slot-uid": "sel-uid-alpha-01",
        "drill/schedule": "new-york-daily-0130",
        "drill/fold": "0", "team": "alpha",
    }),
    make_manifest("sel-alpha-02", {
        "drill/slot-uid": "sel-uid-alpha-02",
        "drill/schedule": "new-york-daily-0130",
        "drill/fold": "1", "team": "alpha",
    }),
    make_manifest("sel-beta-01", {
        "drill/slot-uid": "sel-uid-beta-01",
        "drill/schedule": "other-schedule",
        "drill/fold": "0", "team": "beta",
    }),
    make_manifest("sel-multi-01", {
        "drill/slot-uid": "sel-uid-multi-01",
        "drill/schedule": "new-york-daily-0130",
        "drill/fold": "1", "team": "alpha", "tier": "gold",
    }),
    make_manifest("sel-other-ns", {
        "drill/slot-uid": "sel-uid-mon-01",
        "drill/schedule": "new-york-daily-0130",
        "drill/fold": "1", "team": "sre",
    }, namespace="monitoring"),
]


# --------------------------------------------------------------------- parser
@pytest.mark.parametrize(
    "selector,expected",
    [
        ("drill/slot-uid=u1", [("drill/slot-uid", "eq", "u1")]),
        ("drill/slot-uid==u1", [("drill/slot-uid", "eq", "u1")]),
        ("drill/fold!=1", [("drill/fold", "neq", "1")]),
        ("team", [("team", "exists", None)]),
        ("!tier", [("tier", "not_exists", None)]),
        ("a=b,c=d", [("a", "eq", "b"), ("c", "eq", "d")]),
        (" a = b , c==d ", [("a", "eq", "b"), ("c", "eq", "d")]),
        ("drill/schedule=daily,drill/fold=1,team=alpha",
         [("drill/schedule", "eq", "daily"),
          ("drill/fold", "eq", "1"),
          ("team", "eq", "alpha")]),
        ("key=", [("key", "eq", "")]),
    ],
)
def test_parse_selector_syntax(selector: str, expected: list[tuple]):
    reqs = parse_selector(selector)
    assert [(r.key, r.operator, r.value) for r in reqs] == expected


@pytest.mark.parametrize("bad", ["=value", "= ", "bad key=v", "!", "! ", "key~v",
                                 "a=b,", ","])
def test_parse_selector_rejects_invalid(bad: str):
    # 末尾逗号在 parse_selector 层被容忍（与旧实现一致）；纯逗号才报错。
    if bad == "a=b,":
        assert [r.key for r in parse_selector(bad)] == ["a"]
    else:
        with pytest.raises(LabelSelectorError):
            parse_selector(bad)


def test_empty_selector_means_no_constraints():
    assert parse_selector(None) == []
    assert parse_selector("") == []
    assert parse_selector("   ") == []


def test_reference_matcher_and_same_job_and_semantics():
    labels = {"a": "1", "b": "x"}
    assert selector_matches("a=1,b=x", labels)
    assert not selector_matches("a=1,b=y", labels)  # 逗号条件须同一 Job 全满足
    assert selector_matches("a", labels)
    assert not selector_matches("c", labels)
    assert selector_matches("!c", labels)
    assert not selector_matches("!b", labels)
    assert selector_matches("a!=2", labels)   # 键存在且值不同
    assert selector_matches("missing!=x", labels)  # K8s 语义：缺失按 "" 比较
    assert not selector_matches("missing!=", labels)  # 值为空串时缺失不满足


# --------------------------------------------------------------------- store
@pytest.fixture()
def store(tmp_path: Path) -> K8sStore:
    db = K8sStore(tmp_path / "k8s_api.db")
    for manifest in SEED_JOBS:
        db.insert_job(manifest)
    yield db
    db.close()


@pytest.mark.parametrize(
    "selector,expected_names",
    [
        ("drill/slot-uid=sel-uid-alpha-02", ["sel-alpha-02"]),
        ("drill/slot-uid==sel-uid-alpha-02", ["sel-alpha-02"]),
        ("drill/schedule=new-york-daily-0130,drill/fold=1",
         ["sel-alpha-02", "sel-multi-01"]),
        ("team=alpha,tier", ["sel-multi-01"]),
        ("!tier,team=alpha", ["sel-alpha-01", "sel-alpha-02"]),
        ("drill/fold!=0", ["sel-alpha-02", "sel-multi-01"]),
        ("team", ["sel-alpha-01", "sel-alpha-02", "sel-beta-01", "sel-multi-01"]),
        ("!tier", ["sel-alpha-01", "sel-alpha-02", "sel-beta-01"]),
        ("drill/schedule=nope", []),
    ],
)
def test_store_selector_matrix_matches_reference_and_order(
        store: K8sStore, selector: str, expected_names: list[str]):
    items = store.list_jobs(namespace=NAMESPACE, label_selector=selector)
    # 立即抓取本次筛选的计量（之后的参考全量查询会覆盖 last_list）
    last = store.list_metrics()["last_list"]
    names = [j["metadata"]["name"] for j in items]
    assert names == expected_names  # SQL ORDER BY name 与原格式顺序

    reference = [
        j["metadata"]["name"]
        for j in store.list_jobs(namespace=NAMESPACE)
        if selector_matches(selector, j["metadata"]["labels"])
    ]
    assert names == reference

    # 每个返回 Job 都确实满足全部条件（同一 Job 满足逗号并列）
    for job in items:
        assert selector_matches(selector, job["metadata"]["labels"])

    assert last["selector"] == selector
    assert last["pushed_down"] is True
    assert last["items_returned"] == len(expected_names)
    # 关键优化计量：只反序列化命中行的完整清单（零命中为 0）
    assert last["manifests_read"] == len(expected_names)
    assert last["sql_rows"] == len(expected_names)


def test_first_query_and_zero_hit_read_only_hits(tmp_path: Path):
    """全新进程式计量：首次筛选与零命中都只读取命中完整清单。"""
    db = K8sStore(tmp_path / "fresh.db")
    for m in SEED_JOBS:
        db.insert_job(m)
    metrics_before = db.list_metrics()
    assert metrics_before["list_calls"] == 0
    assert metrics_before["full_manifest_reads_total"] == 0

    first = db.list_jobs(namespace=NAMESPACE,
                         label_selector="drill/schedule=new-york-daily-0130,drill/fold=1")
    st = db.list_metrics()["last_list"]
    assert [j["metadata"]["name"] for j in first] == ["sel-alpha-02", "sel-multi-01"]
    assert st["manifests_read"] == 2  # 而不是命名空间全部 4 个

    empty = db.list_jobs(namespace=NAMESPACE, label_selector="drill/schedule=absent")
    assert empty == []
    st0 = db.list_metrics()["last_list"]
    assert st0["manifests_read"] == 0 and st0["items_returned"] == 0

    total = db.list_metrics()["full_manifest_reads_total"]
    assert total == 2  # 两次筛选累计只解析了 2 份命中清单
    db.close()


def test_namespace_isolation_unchanged(store: K8sStore):
    items = store.list_jobs(namespace="monitoring",
                            label_selector="drill/schedule=new-york-daily-0130")
    assert [j["metadata"]["name"] for j in items] == ["sel-other-ns"]
    insp = store.list_jobs(namespace=NAMESPACE, label_selector="drill/slot-uid")
    assert all(j["metadata"]["namespace"] == NAMESPACE for j in insp)


def test_response_manifests_remain_full(store: K8sStore):
    items = store.list_jobs(namespace=NAMESPACE,
                            label_selector="drill/slot-uid=sel-uid-multi-01")
    assert len(items) == 1
    job = items[0]
    # 沿用原返回：完整清单 + 存储层注入的 creationTimestamp/status
    assert job["kind"] == "Job"
    assert job["spec"]["template"]["spec"]["containers"] == []
    assert job["metadata"]["creationTimestamp"]
    assert job["status"]["phase"] == "Succeeded"
    assert job["metadata"]["labels"]["tier"] == "gold"


def test_reset_then_recreate_same_name_uses_new_labels(tmp_path: Path):
    db = K8sStore(tmp_path / "reuse.db")
    old = make_manifest("sel-reuse", {
        "drill/slot-uid": "reuse-old-uid", "drill/gen": "old",
    })
    db.insert_job(old)
    assert [j["metadata"]["name"] for j in
            db.list_jobs(label_selector="drill/gen=old")] == ["sel-reuse"]

    db.reset()  # 演练清空

    # 同名 Job 以全新标签重建（新的一轮演练）
    new = make_manifest("sel-reuse", {
        "drill/slot-uid": "reuse-new-uid", "drill/gen": "new",
    })
    db.insert_job(new)

    assert db.list_jobs(label_selector="drill/gen=old") == []  # 旧标签不再命中
    fresh = db.list_jobs(label_selector="drill/gen=new")
    assert [j["metadata"]["name"] for j in fresh] == ["sel-reuse"]
    assert fresh[0]["metadata"]["labels"]["drill/slot-uid"] == "reuse-new-uid"
    hit = db.list_jobs(label_selector="drill/slot-uid=reuse-new-uid")
    assert len(hit) == 1 and hit[0]["metadata"]["labels"]["drill/gen"] == "new"
    db.close()


def test_old_sqlite_volume_jobs_still_queryable(tmp_path: Path):
    """模拟基线版本留下的旧 SQLite 卷：旧表结构 + 直接提交的 Job 行。"""
    db_path = tmp_path / "old-volume" / "k8s_api.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE k8s_jobs (
            name TEXT PRIMARY KEY,
            namespace TEXT NOT NULL,
            slot_uid TEXT NOT NULL UNIQUE,
            manifest TEXT NOT NULL,
            created_real TEXT NOT NULL
        );
        CREATE TABLE k8s_request_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            real_time TEXT NOT NULL,
            method TEXT NOT NULL,
            path TEXT NOT NULL,
            status INTEGER,
            detail TEXT
        );
        """
    )
    legacy_jobs = [
        ("inspect-ny-20261101t0530z", "inspection", "0130-20261101T0530Z",
         make_manifest("inspect-ny-20261101t0530z", {
             "drill/slot-uid": "0130-20261101T0530Z",
             "drill/schedule": "new-york-daily-0130", "drill/fold": "0",
             "drill/version": "baseline",
         })),
        ("inspect-ny-20261101t0630z", "inspection", "0130-20261101T0630Z",
         make_manifest("inspect-ny-20261101t0630z", {
             "drill/slot-uid": "0130-20261101T0630Z",
             "drill/schedule": "new-york-daily-0130", "drill/fold": "1",
             "drill/version": "baseline",
         })),
    ]
    for name, ns, uid, manifest in legacy_jobs:
        conn.execute(
            "INSERT INTO k8s_jobs(name, namespace, slot_uid, manifest, created_real) "
            "VALUES (?,?,?,?,?)",
            (name, ns, uid, json.dumps(manifest, ensure_ascii=False),
             "2026-12-03T20:00:00+00:00"),
        )
    conn.commit()
    conn.close()

    # 新代码直接打开旧卷：不做破坏性迁移，旧 Job 全部可查、可筛选
    db = K8sStore(db_path)
    assert db.count() == 2
    all_jobs = db.list_jobs(namespace="inspection")
    assert [j["metadata"]["name"] for j in all_jobs] == [
        "inspect-ny-20261101t0530z", "inspect-ny-20261101t0630z"]
    compound = db.list_jobs(
        namespace="inspection",
        label_selector="drill/schedule=new-york-daily-0130,drill/fold=1",
    )
    assert [j["metadata"]["name"] for j in compound] == [
        "inspect-ny-20261101t0630z"]
    by_uid = db.list_jobs(
        label_selector="drill/slot-uid=0130-20261101T0530Z")
    assert len(by_uid) == 1
    assert by_uid[0]["metadata"]["labels"]["drill/version"] == "baseline"
    assert db.list_jobs(label_selector="drill/version=missing") == []
    db.close()


# --------------------------------------------------------------------- HTTP API
@pytest.fixture()
def api_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    import app.api_server as api_module

    test_store = K8sStore(tmp_path / "api-http.db")
    monkeypatch.setattr(api_module, "store", test_store)
    with TestClient(api_module.app) as client:
        yield client, test_store
    test_store.close()


def _post_job(client: TestClient, manifest: dict[str, Any],
              namespace: str | None = None) -> Any:
    ns = namespace or manifest["metadata"]["namespace"]
    return client.post(
        f"/apis/batch/v1/namespaces/{ns}/jobs", json=manifest)


def _seed_all(client: TestClient) -> None:
    """把 SEED_JOBS 按各自 manifest 的 namespace 落库（路径 namespace 为准）。"""
    for manifest in SEED_JOBS:
        r = _post_job(client, manifest)
        assert r.status_code == 201, r.text


def test_http_list_envelope_format_and_order(api_client):
    client, _ = api_client
    _seed_all(client)

    r = client.get(
        f"/apis/batch/v1/namespaces/{NAMESPACE}/jobs",
        params={"labelSelector": "team=alpha"},
    )
    assert r.status_code == 200
    data = r.json()
    # 沿用原返回格式
    assert set(data.keys()) == {"apiVersion", "kind", "metadata", "items"}
    assert data["apiVersion"] == "batch/v1"
    assert data["kind"] == "JobList"
    assert data["metadata"] == {"resourceVersion": "1"}
    assert [j["metadata"]["name"] for j in data["items"]] == [
        "sel-alpha-01", "sel-alpha-02", "sel-multi-01"]
    # 未筛选列表同样保持 name 升序
    all_r = client.get(f"/apis/batch/v1/namespaces/{NAMESPACE}/jobs")
    assert [j["metadata"]["name"] for j in all_r.json()["items"]] == sorted(
        j["metadata"]["name"] for j in SEED_JOBS if j["metadata"]["namespace"] == NAMESPACE)


@pytest.mark.parametrize(
    "selector,expected",
    [
        ("drill/slot-uid=sel-uid-alpha-02", ["sel-alpha-02"]),
        ("drill/schedule=new-york-daily-0130,drill/fold=1",
         ["sel-alpha-02", "sel-multi-01"]),
        ("team=alpha,tier", ["sel-multi-01"]),
        ("!tier", ["sel-alpha-01", "sel-alpha-02", "sel-beta-01"]),
        ("drill/slot-uid", ["sel-alpha-01", "sel-alpha-02", "sel-beta-01", "sel-multi-01"]),
        ("drill/schedule=absent", []),
    ],
)
def test_http_selector_syntaxes(api_client, selector: str, expected: list[str]):
    client, store = api_client
    _seed_all(client)

    r = client.get(f"/apis/batch/v1/namespaces/{NAMESPACE}/jobs",
                   params={"labelSelector": selector})
    assert r.status_code == 200, r.text
    data = r.json()
    assert [j["metadata"]["name"] for j in data["items"]] == expected

    metrics = client.get("/sim/metrics").json()
    last = metrics["last_list"]
    assert last["selector"] == selector
    assert last["manifests_read"] == len(expected)
    assert last["pushed_down"] is True
    assert metrics["jobs_count"] == 5


def test_http_invalid_selector_returns_k8s_400(api_client):
    client, _ = api_client
    r = client.get(f"/apis/batch/v1/namespaces/{NAMESPACE}/jobs",
                   params={"labelSelector": "=broken"})
    assert r.status_code == 400
    body = r.json()
    assert body["kind"] == "Status" and body["status"] == "Failure"
    assert body["reason"] == "BadRequest" and body["code"] == 400
    assert "labelSelector" in body["message"]


def test_http_rejected_creates_do_not_affect_filter(api_client):
    client, _ = api_client
    valid = make_manifest("keep-job", {"drill/slot-uid": "keep-uid", "team": "alpha"})
    assert _post_job(client, valid).status_code == 201

    def alpha_names() -> list[str]:
        r = client.get(f"/apis/batch/v1/namespaces/{NAMESPACE}/jobs",
                      params={"labelSelector": "team=alpha"})
        assert r.status_code == 200
        return [j["metadata"]["name"] for j in r.json()["items"]]

    assert alpha_names() == ["keep-job"]

    # 1) 非法命名 -> 422，不落库
    bad_name = make_manifest("Bad_Name", {"drill/slot-uid": "x", "team": "alpha"})
    r = _post_job(client, bad_name)
    assert r.status_code == 422 and r.json()["reason"] == "Invalid"

    # 2) 缺少演练幂等标签 -> 422
    missing_label = make_manifest("no-slot-label", {"team": "alpha"})
    r = _post_job(client, missing_label)
    assert r.status_code == 422

    # 3) 同名同 slot 重复创建 -> 409
    r = _post_job(client, valid)
    assert r.status_code == 409 and r.json()["reason"] == "AlreadyExists"

    # 筛选结果与计量均不受被拒创建影响
    assert alpha_names() == ["keep-job"]
    last = client.get("/sim/metrics").json()["last_list"]
    assert last["selector"] == "team=alpha"
    assert last["items_returned"] == 1 and last["manifests_read"] == 1
    assert client.get("/health").json()["jobs"] == 1


def test_http_new_job_immediately_queryable(api_client):
    client, _ = api_client
    fresh = make_manifest("fresh-job", {
        "drill/slot-uid": "fresh-uid-001", "team": "gamma",
        "drill/schedule": "just-created",
    })
    r = _post_job(client, fresh)
    assert r.status_code == 201

    by_uid = client.get(
        f"/apis/batch/v1/namespaces/{NAMESPACE}/jobs",
        params={"labelSelector": "drill/slot-uid=fresh-uid-001"})
    assert by_uid.status_code == 200
    assert [j["metadata"]["name"] for j in by_uid.json()["items"]] == ["fresh-job"]

    by_label = client.get(
        f"/apis/batch/v1/namespaces/{NAMESPACE}/jobs",
        params={"labelSelector": "team=gamma,drill/schedule=just-created"})
    assert [j["metadata"]["name"] for j in by_label.json()["items"]] == ["fresh-job"]
    assert client.get("/sim/metrics").json()["last_list"]["manifests_read"] == 1


def test_http_reset_recreate_same_name_new_labels(api_client):
    client, _ = api_client
    old = make_manifest("reuse-name", {
        "drill/slot-uid": "reuse-old", "drill/gen": "old"})
    assert _post_job(client, old).status_code == 201
    assert client.get(
        f"/apis/batch/v1/namespaces/{NAMESPACE}/jobs",
        params={"labelSelector": "drill/gen=old"}).json()["items"][0]["metadata"]["name"] \
        == "reuse-name"

    assert client.post("/sim/reset").status_code == 200

    new = make_manifest("reuse-name", {
        "drill/slot-uid": "reuse-new", "drill/gen": "new"})
    assert _post_job(client, new).status_code == 201

    old_filter = client.get(
        f"/apis/batch/v1/namespaces/{NAMESPACE}/jobs",
        params={"labelSelector": "drill/gen=old"})
    assert old_filter.json()["items"] == []
    new_filter = client.get(
        f"/apis/batch/v1/namespaces/{NAMESPACE}/jobs",
        params={"labelSelector": "drill/gen=new"})
    items = new_filter.json()["items"]
    assert len(items) == 1 and items[0]["metadata"]["name"] == "reuse-name"
    assert items[0]["metadata"]["labels"]["drill/slot-uid"] == "reuse-new"


def test_api_docs_openapi_documented_and_metrics(api_client):
    client, _ = api_client
    docs = client.get("/docs")
    assert docs.status_code == 200 and "swagger" in docs.text.lower()

    spec = client.get("/openapi.json").json()
    path_item = spec["paths"]["/apis/batch/v1/namespaces/{namespace}/jobs"]["get"]
    selector_params = [p for p in path_item["parameters"] if p["name"] == "labelSelector"]
    assert len(selector_params) == 1
    desc = selector_params[0].get("description", "")
    assert "逗号" in desc and "存在" in desc and "=" in desc

    metrics = client.get("/sim/metrics").json()
    assert {
        "list_calls", "filtered_list_calls", "full_manifest_reads_total",
        "last_list", "jobs_count", "db_path",
    }.issubset(metrics.keys())
