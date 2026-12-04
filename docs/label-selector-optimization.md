# labelSelector 优化 · 实现说明与实测报告

- 日期：2026-12-04（UTC）
- 范围：模拟 Kubernetes API Server 的 Job 列表 `labelSelector` 优化，
  以及围绕“丢回执后的查询 / 筛选与创建、清空交错 / 旧 SQLite 卷两次启动”
  的自测与实测证据。
- 关联文件：`app/label_selector.py`（新增）、`app/k8s_store.py`、
  `app/api_server.py`、`tests/test_label_selector.py`（新增）、
  `tests/conftest.py`（新增）、`scripts/self_test.py`（新增 S7）、
  `scripts/volume_restart_measure.py`（新增）、`scripts/docs_demo.py`（新增）。
- 配套原始证据：
  - [`selftest-report.md`](selftest-report.md)：端到端自测逐项结果（**85/85 通过**）；
  - [`selftest-console.log`](selftest-console.log)：完整控制台输出（含 S4/S5 真实重启 PID）；
  - [`label-selector-measurement.md`](label-selector-measurement.md) /
    [`label-selector-measurement.json`](label-selector-measurement.json)：
    旧卷两次启动计量的脚本生成证据；
  - [`label-selector-docs-demo.log`](label-selector-docs-demo.log)：
    双服务栈上 `/docs` 演示与丢回执对账全流程转录。

---

## 1. 背景与问题

控制器在“创建 Job 后丢回执”（`drop_response_after_commit`）后，会把计划点
置为 `uncertain`；重启/下一轮先按幂等标签查询
`GET /apis/batch/v1/namespaces/inspection/jobs?labelSelector=drill/slot-uid=<uid>`
对账。基线实现中，模拟 API 的 `K8sStore.list_jobs` 先
`SELECT * ... ORDER BY name` 读出**同一命名空间的全部 Job 行**，
逐行 `json.loads` 反序列化完整清单（`_row_to_job`），再用
`K8sStore._match_selector` 在 Python 里做仅支持 `key=value` 与裸键存在的
过滤。命名空间内 Job 越多，一次点查读取/解析的完整清单越多；且选择器语法
不完整（无 `==`、`!=`、`!key` 的明确语义、非法语法被静默处理）。

本次优化目标（对应任务逐条）：

1. `labelSelector` 支持**标签等值**（`=`/`==`）、**标签存在**（`key`、`!key`）
   与**逗号并列**；多个条件必须由**同一个 Job** 同时满足（AND）；附带支持
   `key!=value`。
2. **沿用原返回格式与顺序**（`JobList` 信封、`metadata.resourceVersion`、
   `items` 内完整 Job 清单、按 `name` 升序）。
3. 服务就绪后，筛选**只读取命中的完整清单**；首次查询与零命中同样适用。
4. **标签与返回清单来自同一份已提交状态**（同一 SQL 语句、同一行 manifest、
   同一把存储锁）。
5. 新 Job 建成后立即可查；**创建被拒（422/409）时筛选结果不受影响**。
6. 演练**清空（`/sim/reset`）后重建同名 Job** 时，按**新标签**筛选正确。
7. **旧 SQLite 卷里的 Job 仍可查**（不改表结构、不做破坏性迁移）。
8. 用 Docker Compose 起两项服务并在模拟 API 的 `/docs` 演示；完成改动核对、
   丢回执查询自测、筛选与创建/清空交错自测；用同一旧卷启动两次、中间建一个
   Job，记录每次启动及首次筛选读取的完整清单数；写清实现、实测、待补。

---

## 2. 实现内容

### 2.1 新增 `app/label_selector.py`：解析器 + SQL 谓词 + 参考匹配

- 语法：逗号切分子句（容忍空项），每子句解析为 `LabelRequirement`：
  - `key=value`、`key==value` → `eq`（值允许含 `/`、`=` 之后的任意字符，
    仅按首个操作符切分）；
  - `key!=value` → `neq`，Python/SQL 语义与 K8s 一致（键缺失按空串比较）；
  - 裸 `key` → `exists`；`!key` → `not_exists`；
  - 键字符集校验 `[A-Za-z0-9_./-]`（覆盖 `drill/slot-uid`、
    `app.kubernetes.io/name`），非法子句抛 `LabelSelectorError`。
- `LabelRequirement.sql_predicate()` 把条件翻译成对**同一 `manifest` 列**的
  SQLite JSON 谓词：
  - 等值：`json_extract(manifest, ?) = ?`
  - 不等：`COALESCE(json_extract(manifest, ?), '') != ?`
  - 存在：`json_extract(manifest, ?) IS NOT NULL`
  - 不存在：`json_extract(manifest, ?) IS NULL`
  - JSON 路径形如 `$.metadata.labels."drill/slot-uid"`（键段双引号包裹，
    支持 `.` 与 `/`），**路径与值全部以绑定参数传入**，不拼 SQL 文本。
- `selector_matches()` 提供纯 Python 参考判定，供测试交叉校验与无 JSON1
  环境降级。

### 2.2 `app/k8s_store.py`：谓词下推 + 读取计量 + 一致性

- `list_jobs(namespace, label_selector)` 现在：
  1. 解析选择器；
  2. 把命名空间条件与标签谓词拼进**同一条**
     `SELECT name, namespace, slot_uid, manifest, created_real FROM k8s_jobs
     WHERE ... ORDER BY name`；
  3. 只对 SQL 返回的行调用 `_row_to_job`（即只 `json.loads` 命中行的完整
     manifest）；
  4. 记录本次列表统计 `last_list`：`selector / clause_count / namespace /
     pushed_down / sql_rows / manifests_read / items_returned / elapsed_ms`；
     进程级累计 `list_calls / filtered_list_calls /
     full_manifest_reads_total`。
- **一致性**：标签判定的 `json_extract(manifest,…)` 与返回的 `manifest`
  来自同一 SELECT 读到的同一行；SQLite 单语句即一个一致性快照；
  `K8sStore` 的 `threading.RLock` 串行化所有读写（`insert_job` 的插入与
  提交在锁内，`reset` 的删除也在锁内），筛选不会看到“新标签 + 旧清单”或
  清空半途状态。插入为 autocommit 提交，后续查询立即可见。
- **旧卷兼容**：表结构 `CREATE TABLE IF NOT EXISTS` 与列保持不变，新代码
  直接打开基线版本留下的 `k8s_api.db`；谓词只读取既有 `manifest` JSON。
  若运行在极端旧的、无 JSON1 的 SQLite 上，捕获 `OperationalError` 后降级为
  “按命名空间取行 + Python 参考匹配”（计量标 `pushed_down=false`）。
- 新增 `list_metrics()`；删除旧的仅等值 `_match_selector`（逻辑迁入
  `label_selector.py`，语义更完整且有测试对照）。

### 2.3 `app/api_server.py`：/docs 文档、400、计量端点、请求审计

- 列表端点的 `labelSelector` 改为显式 `Query(...)`，带中文语法说明与 5 个
  Swagger 示例（等值 slot-uid、逗号并列、存在、不存在、零命中）；
  OpenAPI 中参数描述与 `schema.examples` 均可见（演示日志 A 节已确认
  5 个示例键）。
- 选择器语法错误返回 **K8s 风格 400 `Status`**（`reason=BadRequest`），
  而不是 500 或静默全量。
- 新增 `GET /sim/metrics`（标签“演练核对”）返回上述读取计量，供演练核对与
  本报告取证；**列表响应体格式一字未改**，计量只走独立端点。
- 请求日志中间件对 `/apis/`、`/sim/` 请求在路径后保留原始查询串
  （如 `…/jobs?labelSelector=drill%2Fgen%3Dnew`），`/sim/requests`
  可审计每次筛选实际使用的选择器；POST 无查询串时仍只记路径，既有
  S4/S5 对 POST 日志的断言不受影响。
- 创建端点的既有校验/去重不变：非法名 422、缺 `drill/slot-uid` 422、
  name 或 slot 唯一冲突 409——被拒创建不写库，筛选结果自然不变。

### 2.4 测试与自测脚本

- `tests/test_label_selector.py`（**45 项**）：解析器 9 组语法参数化、
  非法语法、空选择器、参考匹配语义；store 层 9 组选择器矩阵并与 Python
  参考实现逐名比对、顺序与计量断言（`manifests_read == 命中数`、首次与
  零命中）、命名空间隔离、完整清单字段保留、清空后同名重建按新标签筛选、
  **旧表结构 SQLite 卷直接可查**；HTTP 层用 `TestClient`（每测试独立
  临时库 + monkeypatch 替换模块全局 store）验证信封/顺序、6 组 HTTP 选择器、
  400、被拒创建不影响筛选、新 Job 立即可查、清空重建、`/docs`+OpenAPI+
  `/sim/metrics`。
- `tests/conftest.py`：pytest 会话把两个 SQLite 库隔离到 `/tmp`，不污染仓库。
- `scripts/self_test.py` 新增 **S7** 场景（33 项检查）：对运行中的模拟 API
  直接验证语法矩阵、每项的下推计量、OpenAPI 文档、400、422/422/409 交错、
  新 Job 立即可查、两次清空与同名重建的新旧标签筛选、请求日志审计；
  S0–S6 原有 52 项保持不变（S5 仍是“丢回执 → 真实 kill/重启控制器进程 →
  1 次 `query/ok_found` 对账、不重复 POST”）。
- `scripts/volume_restart_measure.py`：题目点名的**旧卷两次启动计量**脚本
  （见第 4 节），自动播种基线表结构旧卷、两次拉起真实 uvicorn 子进程、
  输出 Markdown/JSON 证据。
- `scripts/docs_demo.py`：对已运行的双服务栈执行 `/docs` 同款 HTTP 调用的
  演示驱动（A–D 模拟 API 选择器演示，E 控制器丢回执对账全链路），
  输出转录到 `docs/label-selector-docs-demo.log`。

控制器侧（`k8s_client.find_slot_job`、`reconcile._process_slot`）无需改动：
它本来就用 `labelSelector=drill/slot-uid=<uid>` 发起查询，新解析器与下推
对该选择器完全兼容——S5 与演示 E 节实测对账查询 `read=1`。

---

## 3. 自动化测试结果（本环境真实执行）

环境：Linux 容器（Debian 12 用户态）、Python 3.11.2、SQLite 3.40.1
（JSON1 可用）、FastAPI 0.115.6、Uvicorn 0.34.0、httpx 0.28.1、
Pydantic 2.10.4、pytest 8.3.4；依赖按 `requirements.txt` 锁定版本装入
`/tmp/cron-drill-venv`（系统 Python 无 pip/ensurepip，用 get-pip 引导）。

### 3.1 单元/逻辑测试

```text
$ /tmp/cron-drill-venv/bin/python -m pytest tests/ -q
.............................................................................................. [100%]
58 passed, 1 warning
```

- `tests/test_timeplan.py`：7 passed（基线）
- `tests/test_reconcile.py`：6 passed（基线，含丢回执重启对账去重）
- `tests/test_label_selector.py`：45 passed（本次新增）

### 3.2 端到端自测（真实 HTTP + S4/S5 真实 kill/重启控制器进程）

```text
$ /tmp/cron-drill-venv/bin/python -u scripts/self_test.py > docs/selftest-console.log 2>&1
EXIT=0
合计 85/85 项检查通过，失败 0 项
```

- 报告：[`docs/selftest-report.md`](selftest-report.md)（生成于
  2026-12-04 22:15:33 UTC，模式 `spawn-local`）。
- 基线 S0–S6 的 52 项全部仍通过；新增 S7 的 33 项全部通过。关键 S7 计量
  摘录（每次筛选 `manifests_read` 均等于命中数、`pushed_down=True`）：

| 选择器 | 命中 Job | 读取完整清单数 |
|---|---|---|
| `drill/slot-uid=sel-uid-alpha-02` | sel-alpha-02 | 1 |
| `drill/schedule=new-york-daily-0130,drill/fold=1` | sel-alpha-02, sel-multi-01 | 2 |
| `team=alpha,tier` | sel-multi-01 | 1 |
| `!tier,team=alpha` | sel-alpha-01, sel-alpha-02 | 2 |
| `drill/fold!=0` | sel-alpha-02, sel-multi-01 | 2 |
| `team`（inspection 全部） | 4 个 | 4 |
| `!tier` | 3 个 | 3 |
| `drill/schedule=does-not-exist`（零命中） | 无 | **0** |

交错类断言全部通过：非法名/缺标签/重复分别 422/422/409 后
`team=alpha` 筛选仍是原 3 个且 `read=3`；新建 `sel-fresh-01` 后复合筛选
立即命中且 `read=1`；两次 `/sim/reset` 后同名 `sel-reuse` 先以
`drill/gen=old`（旧 uid `reuse-old-uid`）存在，清空重建为
`drill/gen=new`（新 uid `reuse-new-uid`）后旧标签零命中（`read=0`）、
新标签命中 1 个且返回标签确为新状态；请求日志记录到 15 条带
`labelSelector` 的查询（含 3 条复合选择器），清空重建后仍有 2 条审计记录。

### 3.3 丢回执后的查询（题目点名自测）

`self_test.py` S5（真实 kill 控制器 uvicorn 进程并重新拉起，
控制台记录 pid 403→409）：

- 武装 `drop_response_after_commit` 后第一轮：第一个时刻
  `query/ok_empty` → `create` 返回 201 但客户端抛
  `error_receipt_lost_after_commit`，计划点 `uncertain`；第二个时刻正常
  `created`；API 侧确有 2 个 Job、请求日志 2 条 POST。
- 控制器真实重启后对账轮 `quota=3`：**只发 1 次
  `GET .../jobs?labelSelector=drill/slot-uid=0130-20261101T0530Z`，
  结果 `ok_found`**，计划点变 `created / reconciled_by_query`；
  全程第一个时刻只有 1 次 create 调用，API 仍 2 个 Job、无重复 POST。

在 3.4 的常驻双服务栈上，`scripts/docs_demo.py` E 节复演同一链路
（进程内重启端点），对账查询后 `/sim/metrics.last_list` 实测：

```text
selector=drill/slot-uid=0130-20261101T0530Z read=1 returned=1 pushed=True
对账后 API Job 数: 2 （无重复创建）
```

---

## 4. 同一旧卷启动两次 · 首次筛选读取完整清单数（题目指定记录）

脚本：`scripts/volume_restart_measure.py`；原始证据：
[`label-selector-measurement.md`](label-selector-measurement.md)、
[`label-selector-measurement.json`](label-selector-measurement.json)。

做法：在 `/tmp/cron-drill-label-volume/k8s_api.db` 用**基线表结构**
（`k8s_jobs` 五列 + `k8s_request_log`，与基线
`app/k8s_store.py` 的 DDL 一致）直接写入 5 个已提交旧 Job
（`inspect-ny-20261031t0530z`、`inspect-ny-20261101t0530z`、
`inspect-ny-20261101t0630z`、`ops-nightly-backup` 在 inspection；
`monitor-prod-01` 在 monitoring；均带 `drill/gen=legacy` 等旧标签），
全程不 reset；然后用当前代码以与 Compose `api` 服务相同的 uvicorn 命令
（`app.api_server:app --host 127.0.0.1 --port <port>`，
`DRILL_API_DB` 指向该卷）启动两次，中间停进程、建 1 个新 Job。

**题目要求记录的核心数字：**

| 启动 | 进程 PID | 启动时卷内 Job 数（`/health.jobs`） | 启动后列表调用 / 累计完整清单读取 | 该次启动后**首次筛选** selector | 首次命中 | **首次筛选读取完整清单数** |
|---|---|---|---|---|---|---|
| 第 1 次 | 312 | **5** | 0 / 0（启动只建表+写 STARTUP 日志，`/health` 仅 `COUNT(*)`） | `drill/schedule=new-york-daily-0130,drill/fold=1` | `inspect-ny-20261101t0630z`（1 个） | **1** |
| 第 2 次（同一卷，中间已建 1 Job） | 318 | **6** | 0 / 0（新进程计量清零，SQLite 数据保留） | `drill/schedule=volume-rebirth` | `vol-rebirth-job`（1 个，中间新建） | **1** |

对照与交错实测（均来自同一脚本输出/报告）：

- 第 1 次启动后零命中复合选择器
  `…,drill/fold=9` → `items=[]`，**读取 0 份**；
- 第 1 次矩阵：`drill/slot-uid`（inspection 存在性）→ 4 个读 4；
  `drill/gen=legacy` → 4 读 4；`team=ops` → 1 读 1；
  monitoring 命名空间 `drill/slot-uid` → 1 读 1；
  无选择器的 `/sim/jobs` 全量对照 → 5 个读 **5**（即旧实现/全量路径的
  读取量）；
- 两次启动之间 POST `vol-rebirth-job`（新标签
  `drill/schedule=volume-rebirth`、`drill/gen=reborn`、
  slot `vol-rebirth-uid-20261204`）→ 201，立即按 slot-uid 查询命中、
  读 1；穿插被拒创建 `Bad_Name`(422)、缺 slot 标签(422)、重复同名(409)
  后，首次复合筛选仍只返回 `inspect-ny-20261101t0630z`、读 1；
- 第 2 次启动后旧卷 Job 仍可查：`drill/gen=legacy` → 4 个旧 Job 读 4；
  旧复合选择器 → 1 读 1；inspection `drill/slot-uid` → 5 个（4 旧 +
  新 Job）读 5；全量 `/sim/jobs` → 6 读 6；直接
  `GET /jobs/inspect-ny-20261101t0530z` → 200 且旧标签
  `drill/slot-uid=0130-20261101T0530Z` 原样；请求日志中有 2 条
  `STARTUP` 记录。

结论：优化后筛选的完整清单读取数 = 命中数，与卷内总量/命名空间总量无关；
首次查询、零命中、第二次进程启动后的首次筛选均成立；旧卷数据与新标签
重建路径均正确。

---

## 5. Docker Compose 与 /docs 演示

### 5.1 Compose 文件核对

`docker-compose.yml` 未改服务拓扑（本次改动不引入新依赖、不改启动命令；
新模块 `app/label_selector.py` 位于 `COPY app ./app` 范围内，镜像自动包含；
`requirements.txt` 无需变更——解析器只用标准库）。已用 PyYAML 解析并做
结构断言：

- 服务 `api`：`uvicorn app.api_server:app --host 0.0.0.0 --port 8001`，
  环境 `DRILL_DB_DIR=/data`、`DRILL_API_DB=/data/k8s_api.db`，
  卷 `drill-data:/data`，端口 `127.0.0.1:8001:8001`，带 healthcheck；
- 服务 `controller`：`uvicorn app.main:app … --port 8000`，
  `K8S_API_BASE_URL=http://api:8001`，同一命名卷，
  `depends_on: api: condition: service_healthy`，带 healthcheck；
- 命名卷 `drill-data` 即题目所说“旧 SQLite 卷”的载体：基线镜像首次运行
  写入的 `/data/k8s_api.db` 在 `docker compose restart` / 重建容器后保留，
  本次新代码打开它即可查（第 4 节已用等价文件实证）。

在有 Docker Engine 的环境中，完整复核命令：

```bash
docker compose up --build          # 起 api(:8001) + controller(:8000)
# 浏览器打开 http://localhost:8001/docs ，GET /apis/batch/v1/namespaces/{namespace}/jobs
# 的 labelSelector 参数已带语法说明与 5 个示例，可直接 Try it out
/tmp/.../python scripts/self_test.py --docker   # 85 项 E2E（脚本自动 compose up -d 与 restart controller）
python scripts/volume_restart_measure.py        # 旧卷两次启动计量（也可在容器外对同一卷文件跑）
python scripts/docs_demo.py                    # 对 8001/8000 常驻栈的演示转录
```

### 5.2 本沙箱的等价实跑（Docker 引擎不可用）

本执行环境本身是一个无 Docker 引擎的容器：`docker`/`docker-compose`/
`podman` 二进制不存在、无 `/var/run/docker.sock`、当前用户 `node`(uid 1000)
无 sudo、`unshare -Ur` 被内核拒绝（`Operation not permitted`），因此
**无法在此机器执行 `docker compose up`**（与基线交付 README 第七节记录的
限制相同）。作为等价验证，我用与 Compose **完全相同的 uvicorn 模块/主机/
端口/环境变量语义**（仅把容器网络名 `api:8001` 换为 `127.0.0.1:8001`、
把 `/data` 卷换为 `/tmp/cron-drill-compose-demo/data` 共享目录）在本机
拉起两项服务并实测：

- `http://127.0.0.1:8001/docs` → 200，Swagger UI 含新参数说明与 5 个示例；
  `http://127.0.0.1:8000/docs` → 200；
- `GET /health` 与控制器 `GET /api/health` 均 200 且
  `api_server.reachable=true`；
- `scripts/docs_demo.py` 全程退出码 0，转录见
  [`label-selector-docs-demo.log`](label-selector-docs-demo.log)：
  A–D 节 6 组选择器的名称与读取计量、400、422/409 交错、新 Job 立即可查；
  E 节完成“配置→推进时钟→武装丢回执→quota=4 轮（uncertain）→
  重启运行时→quota=3 对账轮 1 次 `ok_found`→2 Job 无重复”，
  对账查询计量 `read=1/pushed=True`。
- 此外 `scripts/self_test.py` 的 spawn-local 模式会自动拉起同样的两个
  uvicorn 进程并对 S4/S5 做**真实进程 kill/重启**，85/85 通过。

---

## 6. 改动核对清单（完工前自查）

- [x] 解析器支持等值（`=`/`==`）、存在（`key`/`!key`）、逗号并列 AND，
      并有 `!=`；多条件同一 Job 满足——45 项新测试 + S7 33 项检查覆盖。
- [x] 返回信封/字段/`resourceVersion`/完整 items/`ORDER BY name` 不变
      （HTTP 测试逐键断言；85 项 E2E 全过）。
- [x] 筛选只反序列化命中完整清单：store 计量与 `/sim/metrics`、S7、
      旧卷脚本三处独立取证，`manifests_read == 命中数`，首次/零命中/
      第二次启动首次均成立（1、0、1）。
- [x] 标签与清单同一份已提交状态：同一 SQL 语句同一行 manifest 的
      `json_extract` 与列读取；存储锁串行化读写；测试与交错场景未现错位。
- [x] 新 Job 建成立即可查（POST 201 后同进程/重启后查询均命中）。
- [x] 创建被拒（422 非法名/缺标签、409 重复）后筛选结果与计量不变。
- [x] 清空后同名重建按新标签筛选（store 测试 + HTTP 测试 + S7 三重覆盖）。
- [x] 旧 SQLite 卷 Job 仍可查（旧 DDL 直接播种的文件测试 + 两次启动实测）。
- [x] 丢回执后的查询自测：S5 真实进程重启对账 85/85 中的关键 11 项全过；
      docs_demo E 节复演并给出 `read=1` 计量。
- [x] `python -m compileall app scripts tests` 通过；`pytest 58/58`；
      `self_test.py` 退出码 0、85/85。
- [x] 仓库内未产生 `data/` 或 `*.db`（测试/演示数据均在 `/tmp`；
      证据文档写入 `docs/`）。
- [ ] 未执行 `git commit`（用户未要求；按惯例改动保留在工作区）。

---

## 7. 待补项与已知限制（如实说明）

1. **Docker Compose 未在本沙箱实际执行**：环境无 docker 引擎/CLI、无
   docker socket、无 sudo、user namespace 被拒，无法 `docker compose up`。
   已完成的等价验证：相同 uvicorn 命令与环境语义的双进程常驻栈
   （`docs_demo.py` 全流程 0 退出）、spawn 模式 85/85（含真实控制器
   进程重启）、compose YAML 结构断言。在有 Docker 的环境请按第 5.1 节
   命令复核，尤其是 `self_test.py --docker`（脚本 Docker 模式会自动
   `compose up --build -d` 与 `compose restart controller`，该路径在
   本机仍未验证）。
2. **选择器语法范围**：本次实现题目要求的等值/存在/逗号并列，并附带
   `==` 与 `!=`；未实现 K8s set-based 的 `key in (a,b)` /
   `key notin (a,b)`（演练与控制器只需要等值与存在）。如后续需要，可在
   `label_selector.py` 增加 `in/notin` 子句并翻译为
   `json_extract(...) IN (?,…)` / `NOT IN`，测试框架已备好。
3. **读取计量是演练观测设施**：`/sim/metrics` 与 `last_list` 为进程内
   计数器（API 进程重启清零，累计值不持久化），不属于 K8s API 标准；
   它不改变任何既有响应。题目要求的“记下每次启动及首次筛选读取的完整
   清单数”已由 `volume_restart_measure.py` 在每次进程启动后读取并落盘
   到 `docs/label-selector-measurement.{md,json}`。
4. **JSON1 依赖与降级**：下推使用 SQLite JSON 函数；Python 3.11 自带
   SQLite 3.40.1 与官方 `python:3.11-slim`（bookworm，SQLite 3.40）均
   支持。代码保留无 JSON1 时的 Python 过滤降级（此时读取数为命名空间
   全量、`pushed_down=false`），但该降级路径未在真实旧 SQLite 上演练。
5. **未做浏览器级 Swagger 点击自动化**：已验证 `/docs` 返回 200、
   Swagger UI 标记、OpenAPI 参数描述与 5 个示例；演示脚本发出的就是
   Swagger “Try it out” 产生的同形 HTTP 请求。
6. **旧卷证据位于 `/tmp`**：`/tmp/cron-drill-label-volume/k8s_api.db`
   是脚本生成的模拟旧卷（脚本可随时用 `--data-dir` 重建）；
   `docs/label-selector-measurement.json` 保存了全部计数与名称，
   不依赖该临时文件仍存在。真实 Docker 卷 `cron-drill_drill-data` 中的
   旧库需在有 Docker 的环境用第 4 节脚本对卷内文件或直接起栈复核。
7. 沿用基线限制：故障注入是传输层语义模拟（无真实 TCP RST/ toxiproxy）；
   无后台 worker；模拟 API 只覆盖 Job 最小表面；未配置 ruff/mypy/CI。
