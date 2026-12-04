# 纽约 01:30 CronJob 补跑演练（FastAPI + SQLite + Docker Compose）

控制器恢复后，值班员需要补跑**纽约当地每天 01:30** 的 Kubernetes 巡检。
本仓库用 FastAPI + SQLite 在本地做了一个可反复演练的 CronJob 补跑台：

- 在 `/docs` 填写**停摆区间**与**补跑时限**，然后**推进虚拟时钟**；
- 正确处理 2026 年纽约秋季拨回日（**2026-11-01**）的**两个 01:30**，它们对应
  两个不同的 UTC 瞬间，分别建一个 Job；
- 每个计划时刻**最多建一个 Job**（确定性命名 + 数据库唯一键 + 先查后建对账）；
- 超过补跑时限仍未建成的计划点**跳过**；
- 可注入两类故障并重启控制器：
  1. 创建请求**未落库就断开**；
  2. Job **建成后丢失回执**；
- 恢复按**轮（round）**进行，每轮可设 **API Server 调用额度**，查询与创建都扣额度，
  用尽即停、下一轮继续；
- 查询接口展示**各计划点是否实际建成**以及**每一轮的逐次调用台账**。

---

## 一、做成了什么（交付内容）

### 1. 双 01:30 的时区建模（本题核心）

美国夏令时在 11 月第一个周日 02:00（EDT, UTC-4）拨回 01:00（EST, UTC-5）。
2026-11-01 当天纽约挂钟 `01:30` 出现两次，`app/timeplan.py` 用标准库 `zoneinfo`
（PEP 495 `fold`）把它们映射为两个不同的 UTC 瞬间：

| 纽约本地 01:30 | 时区 | UTC 偏移 | fold | 对应 UTC 瞬间 | 稳定 Job 名 |
|---|---|---|---|---|---|
| 第一次（拨回前） | EDT | UTC-4（-240 分钟） | 0 | **2026-11-01 05:30:00Z** | `inspect-ny-20261101t0530z` |
| 第二次（拨回后） | EST | UTC-5（-300 分钟） | 1 | **2026-11-01 06:30:00Z** | `inspect-ny-20261101t0630z` |

每个瞬间生成稳定的 `slot_uid`（如 `0130-20261101T0530Z`）与 Job 名；
多日计划（如 `2026-10-31 / 11-01 / 11-02`）共 4 个时刻，相邻日偏移也正确
（10-31 仍 EDT 05:30Z，11-02 已是 EST 06:30Z）。

### 2. 两个 FastAPI 服务、两个 SQLite 库（对应“控制器 ↔ API Server”）

| 服务 | 入口 | 端口 | 数据库 | 职责 |
|---|---|---|---|---|
| `api`（模拟 Kubernetes API Server） | `app/api_server.py` | 8001 | `/data/k8s_api.db` | 实现 Batch/v1 Job 的 `GET 列表（labelSelector：`=`/`==` 等值、`!=`、`key` 存在、`!key` 不存在、逗号并列 AND，谓词下推 SQLite 只读取命中完整清单）/ POST 创建 / GET 单个；Job 表 `name` 主键 + `drill/slot-uid` 唯一；记录 API 请求日志（含查询串）；提供 `/sim/jobs`、`/sim/requests`、`/sim/metrics`（清单读取计量）、`/sim/reset` |
| `controller`（演练控制器） | `app/main.py` | 8000 | `/data/controller.db` | `/docs` 操作面；场景配置、虚拟时钟、故障注入、轮次执行、重启、全部查询与 Markdown 报告 |

控制器通过真实 HTTP（`httpx`）调用 API 服务，Compose 内地址为
`http://api:8001`，本地双进程为 `http://127.0.0.1:8001`。
**控制器重启不触碰 API 库**——这是“建成后丢回执，重启后靠查询对账去重”的基础。

控制器 SQLite 表：`config`（场景参数）、`clock_state`（虚拟时钟）、
`schedule_slots`（计划点与状态）、`rounds`（轮次与额度用量）、
`api_calls`（逐次调用台账：查询/创建、HTTP 状态、结果、是否实际发出、扣费）、
`fault_state`（故障武装状态）、`controller_events`（启动/重启/配置/时钟事件）。
所有状态落盘，进程重启后完整恢复。

### 3. 轮次、额度与过期规则（`app/reconcile.py`）

每轮 `POST /api/controller/round {"quota": N}`：

1. **过期清扫（本地决策，不扣 API 额度）**：已到点但未建成、且当前虚拟时钟
   `now > catchup_deadline` 的计划点标记 `skipped_expired`；尚未到点的不处理。
2. 按 UTC 顺序取到点且可重试（`scheduled/failed/uncertain`）的计划点。
3. 每个计划点**先查询**（按 `drill/slot-uid` 标签）：
   - 查到 Job → 直接对账为 `created`（`reconciled_by_query`），不再创建；
   - 查不到 → **再创建**；
   - 每次查询/创建尝试都扣 1 额度（失败调用也记录、也扣费）；
   - 每次调用前检查额度，用尽立即结束本轮，轮次状态 `quota_exhausted`，
     未完成动作下一轮（可设新额度）继续。

### 4. 两类故障注入与重启恢复（`app/k8s_client.py`）

| 故障模式 | 精确语义 | 控制器状态流转 | 重启后行为 |
|---|---|---|---|
| `disconnect_before_write` | 下一次创建在**发出请求之前**模拟连接断开（台账 `request_sent=0`）；API 收不到请求、无 Job、无 POST 日志 | 该点 `failed` | 重启后下轮查询为空 → 重新创建成功；API 中最终只有 2 个 Job，无重复 |
| `drop_response_after_commit` | 下一次创建的 POST **真实到达 API 并 201 落库**，但成功回执被丢弃，客户端抛“回执丢失”（台账保留 `http_status=201`） | 该点 `uncertain` | 重启后下轮只发 1 次查询即 `ok_found` → 对账 `created`；**不再 POST**，每时刻仍只有 1 个 Job |

重启方式有两种，状态都在 SQLite：

- `/docs` 调 `POST /api/controller/restart`（进程内重载运行时并写事件）；
- 真实进程重启：`docker compose restart controller`（或自测脚本在本地
  kill 并重新拉起控制器 uvicorn 进程，已实测）。

### 5. 查询视图

- `GET /api/overview`：配置 + 时钟/停摆状态 + 各状态计数 + 全部计划点 + 轮次 + 故障 + 事件；
- `GET /api/slots`：每个计划点的 UTC 瞬间、时区缩写/fold、Job 名、状态、实际 Job、所属轮次；
- `GET /api/rounds` 与 `GET /api/rounds/{id}`：每轮额度、已用调用数、查询/创建分项、逐次台账；
- `GET /api/calls?round_id=&slot_uid=`：全部 API 调用明细；
- `GET /api/report`：直接返回中文 Markdown 演练报告（计划点表 + 每轮调用表）；
- 模拟 API 侧 `GET http://localhost:8001/sim/jobs`、`/sim/requests` 可独立核对“是否真的建成/请求是否到达”。

### 6. labelSelector 优化：语法完整化 + 筛选下推 + 读取计量（本次增强）

控制器为**丢回执的计划点**对账时，查询形如
`GET /apis/batch/v1/namespaces/inspection/jobs?labelSelector=drill/slot-uid=<uid>`。
旧实现会读出同命名空间全部 Job 的完整清单再在 Python 里过滤，且只支持
`key=value` 与裸键存在。本次改造（详见
[`docs/label-selector-optimization.md`](docs/label-selector-optimization.md)）：

- 新增 `app/label_selector.py`：支持 `key=value`/`key==value` 等值、
  `key!=value` 不等、`key` 存在、`!key` 不存在、**逗号并列 AND（多个条件
  须由同一个 Job 满足）**；非法语法返回 K8s 风格 400。
- `K8sStore.list_jobs` 把标签谓词翻译成对同一行 `manifest` 的
  `json_extract` SQL 谓词（键/值全部参数绑定），**SQL 只返回命中行、
  只反序列化命中的完整清单**；返回信封、字段与 `ORDER BY name` 顺序不变。
  标签判定与返回清单来自同一 SQL 语句的同一已提交行，配合存储锁与
  autocommit，保证“标签和清单来自同一份已提交状态”。
- 新增 `GET /sim/metrics`：`last_list.manifests_read` 表示本次筛选实际
  读取的完整清单份数（= 命中数；首次查询与零命中同样成立），并累计
  `full_manifest_reads_total`。
- 旧 SQLite 卷无需迁移：表结构未变，新代码直接打开基线卷；无 JSON1 的
  极端环境自动降级为 Python 参考匹配。
- 实测：`pytest` **58 passed**（新增 `tests/test_label_selector.py` 45 项）；
  `scripts/self_test.py` 新增 S7 后 **85/85 通过**；
  `scripts/volume_restart_measure.py` 用同一旧卷启动两次、中间建 1 Job，
  记录首次筛选读取数为 **第 1 次 1 份（5 个旧 Job 的卷、复合选择器命中 1）、
  零命中 0 份；第 2 次启动卷内 6 Job、首次新标签筛选 1 份**
  （证据 [`docs/label-selector-measurement.md`](docs/label-selector-measurement.md)）；
  双服务栈 `/docs` 演示转录见
  [`docs/label-selector-docs-demo.log`](docs/label-selector-docs-demo.log)。

---

## 二、用 Docker Compose 启动（推荐交付方式）

前置：安装 Docker Engine 与 Compose v2（`docker compose` 子命令）。

```bash
# 在仓库根目录 /workspace
docker compose up --build          # 首次构建并启动 api(:8001) + controller(:8000)
```

启动后：

- 控制器演练台（**值班员操作入口**）：<http://localhost:8000/docs>
- 模拟 Kubernetes API 的 Swagger：<http://localhost:8001/docs>
- 健康检查：`curl http://localhost:8000/api/health`（控制器会顺带检查 api 可达性）

常用运维命令：

```bash
docker compose logs -f controller   # 看控制器日志
docker compose restart controller  # 真实重启控制器（SQLite 卷 drill-data 保留状态）
docker compose down                # 停止；数据卷保留
docker compose down -v             # 停止并删除演练数据库（彻底重置）
```

两个服务共用同一个镜像（`Dockerfile`，基于 `python:3.11-slim` + 锁版本依赖），
仅启动命令不同；两个 SQLite 文件都在命名卷 `drill-data` 的 `/data` 下
（`controller.db` 与 `k8s_api.db` 分离）。`api` 配置了 healthcheck，
`controller` 通过 `depends_on: condition: service_healthy` 等待 API 就绪。

---

## 三、没有 Docker 时的本地运行（本仓库自测采用的方式）

需要 Python 3.11+（系统自带 3.11 即可，时区数据用系统 `zoneinfo`）。

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

**方式 A：一键端到端自测（推荐先跑这个）**——脚本会自动用当前 Python 拉起
模拟 API 与控制器两个 uvicorn 进程（临时 SQLite 目录、随机端口），
并在故障场景中**真实 kill/重启控制器进程**：

```bash
.venv/bin/python scripts/self_test.py
# 可选：--docker 改用 docker compose；--base-url/--api-base 对接已运行的栈
```

**方式 B：手动起双进程，再按第四节在 /docs 操作**：

```bash
PYTHON=.venv/bin/python ./scripts/run_local.sh
# 控制器 http://127.0.0.1:8000/docs ，模拟 API http://127.0.0.1:8001
```

随后可对常驻栈跑远程模式自测（重启走 `/api/controller/restart` 端点）：

```bash
.venv/bin/python scripts/self_test.py --base-url http://127.0.0.1:8000 \
    --api-base http://127.0.0.1:8001 --report /tmp/selftest-remote.md
```

单元/逻辑测试（不依赖网络与 Docker，用临时 SQLite + 内存 Fake API）：

```bash
PYTHONPATH=. .venv/bin/python -m pytest tests/ -q
```

---

## 四、在 `/docs` 里的值班操作剧本（逐步）

打开 <http://localhost:8000/docs>（本地方式为对应端口的 `/docs`）。
`POST /api/drill/config` 的请求体已内置两个 Swagger 示例，默认示例就是
2026-11-01 拨回双时刻场景，可直接 Execute，也可改停摆区间与补跑时限。

### 步骤 1：填停摆区间与补跑时限，生成计划

`POST /api/drill/config`（默认值如下，等价于 Swagger 预填示例）：

```json
{
  "timezone": "America/New_York",
  "local_time": "01:30",
  "dates": ["2026-11-01"],
  "initial_clock": "2026-11-01T04:00:00Z",
  "outage_start": "2026-11-01T05:00:00Z",
  "outage_end": "2026-11-01T07:30:00Z",
  "catchup_deadline": "2026-11-01T12:00:00Z",
  "namespace": "inspection"
}
```

- `outage_start/outage_end`：控制器停摆区间（UTC），覆盖两个计划点
  （05:30Z、06:30Z）；
- `catchup_deadline`：补跑时限（UTC 绝对截止时刻）；
- 提交后返回两个 `slots`，含各自 UTC、`tz_abbr`、`fold` 与 Job 名；
  同时会清空上一轮演练在模拟 API 中的残留 Job。

> 若要演示“过期未建跳过”，把 `catchup_deadline` 改成早于恢复时刻，
> 例如 `2026-11-01T06:00:00Z`（Swagger 第二个示例）。

### 步骤 2：推进时钟到恢复时刻

`POST /api/clock/advance`：

```json
{ "to": "2026-11-01T07:30:00Z" }
```

也可用 `{"minutes": 120}` 相对推进。返回会提示是否跨过 `outage_end`、
哪些计划点变为到点。**时钟未到 `outage_end` 时跑轮次会被 409 拒绝**
（控制器仍在停摆区间）。

### 步骤 3（可选）：注入故障

- 模拟“创建请求未落库就断开”：`POST /api/fault`
  `{"mode": "disconnect_before_write", "one_shot": true}`
- 模拟“建成后丢回执”：`{"mode": "drop_response_after_commit", "one_shot": true}`
- 关闭：`{"mode": "off"}`

故障是一次性的，只作用于下一次创建；`GET /api/fault` 可查武装状态。

### 步骤 4：按额度跑恢复轮次

`POST /api/controller/round`，例如 `{"quota": 2, "note": "恢复第一轮"}`。
响应包含 `round`（状态、`calls_used`、摘要）、`calls`（逐次调用）、
`outcomes`（每个计划点的动作与结果）。

推荐节奏（与自测 S1 一致）：

1. 先 `quota=2` 跑第一轮：第一个时刻的“查询 + 创建”恰好用满 2 次，
   轮次 `quota_exhausted`，第二个时刻未开始；
2. 再 `quota=2` 跑第二轮：第二个时刻建成；
3. `GET /api/slots` 确认两个 `created`；`GET /api/overview` 看全貌；
   或直接 `GET /api/report` 看 Markdown 报告。

### 步骤 5：故障演练中的重启与补跑

- **断开场景**：武装 `disconnect_before_write` → 跑 `quota=4`
  （第一个点查询成功、创建断开记 `failed`；第二个点正常建成）→
  `POST /api/controller/restart`（或 `docker compose restart controller`）→
  再跑 `quota=2`：查询发现第一个点无 Job → 创建补跑成功。
- **丢回执场景**：武装 `drop_response_after_commit` → 跑 `quota=4`
  （第一个点 `uncertain`，但 API 侧 Job 已存在）→ 重启控制器 →
  跑 `quota=3`：只发 1 次查询即对账命中，不重复创建。

### 步骤 6：核对

```bash
curl -s http://localhost:8000/api/slots | python -m json.tool
curl -s http://localhost:8000/api/rounds | python -m json.tool
curl -s http://localhost:8000/api/rounds/1 | python -m json.tool
curl -s http://localhost:8000/api/report        # Markdown
curl -s http://localhost:8001/sim/jobs         # 模拟 API 中实际建成的 Job
curl -s http://localhost:8001/sim/requests     # API 收到的请求日志（佐证断开的 POST 未到达）
```

---

## 五、实测结果（本环境真实执行）

实测环境：Linux 7.0（x86_64）、Python 3.11.2、FastAPI 0.115.6、
Uvicorn 0.34.0、httpx 0.28.1、Pydantic 2.10.4、pytest 8.3.4；
系统带 `America/New_York` 时区数据。

### 1. 自动化测试

- `pytest tests/ -q`：**58 passed**
  - `tests/test_timeplan.py`（7 项）：拨回日双瞬间/偏移/fold、Job 名稳定、
    相邻日偏移、多日排序、2025 年拨回同样双时刻、ISO 解析；
  - `tests/test_reconcile.py`（6 项）：双时刻额度跨轮、额度 1 卡在查询后、
    断开+重启+补跑、丢回执+重启对账去重、过期跳过、分阶段时钟部分过期；
  - `tests/test_label_selector.py`（45 项，本次新增）：选择器语法矩阵与
    非法 400、SQL 下推结果与 Python 参考一致、`manifests_read==命中数`
    （首次/零命中）、顺序/信封不变、被拒创建不影响筛选、新 Job 立即可查、
    清空后同名重建按新标签筛选、旧表结构 SQLite 卷可查、TestClient HTTP 层
    与 `/docs`/OpenAPI/`/sim/metrics`。
  - 其中“重启”用关闭并重新打开同一 SQLite 文件模拟进程重启，
    内存 Fake API 跨重启保留 Job。

### 2. 端到端自测（真实 HTTP + 真实进程重启）

`scripts/self_test.py` 默认 `spawn-local` 模式自动拉起两个 uvicorn 进程，
**85/85 项检查全部通过**（退出码 0），覆盖 S0–S7（S7 为本次新增的
labelSelector 专项，33 项）：

| 场景 | 验证点 | 结果 |
|---|---|---|
| S0 | `/docs` 200 且含 Swagger；`/openapi.json` 含全部 10 个端点 | ✅ |
| S1 | 双 01:30 = 05:30Z(EDT,-240,f0)/06:30Z(EST,-300,f1)；额度 2 两轮续跑；API 恰 2 Job；重复轮次 0 调用不重建 | ✅ 15 项 |
| S2 | 截止 06:00、07:30 恢复：两点均 `skipped_expired`，0 调用、0 Job | ✅ |
| S3 | 截止 06:15/06:20 恢复：05:30 点过期跳过、06:30 点未到点保持 scheduled；推进后第二个也过期 | ✅ |
| S4 | **断开未落库**：台账 `request_sent=0`、API 仅 1 Job、POST 日志仅 1 条；**真实 kill 控制器进程（pid 383→389）并重启**；重启后状态恢复；补跑先 `ok_empty` 再 `ok`；最终 2 Job 无重复 | ✅ 13 项 |
| S5 | **建成丢回执**：失败调用保留 HTTP 201；API 侧已有 2 Job、2 条 POST；**真实重启（pid 389→395）**；对账轮仅 1 次 `query/ok_found`；第一点全程仅 1 次创建调用 | ✅ 11 项 |
| S6 | 三日 4 时刻；每轮额度 3 经 4 轮（3/3/3/2 次调用）全部建成；Job 名含 `20261031t0530z / 20261101t0530z / 20261101t0630z / 20261102t0630z`；每轮不超额度 | ✅ |
| S7 | **labelSelector 优化专项（33 项）**：`=`/`==`/`!=`/裸键/`!key`/逗号 AND 矩阵与独立参考判定一致；每项计量 `manifests_read==命中数`（零命中 0）且 `pushed_down=true`；信封/顺序不变；非法选择器 400；422/422/409 被拒创建后筛选不变；新 Job 立即可查；两次清空后同名 `sel-reuse` 按新标签（`reuse-new-uid`）命中、旧标签零命中；请求日志含选择器审计 | ✅ |

证据文件：

- 逐项结果表（脚本生成）：[`docs/selftest-report.md`](docs/selftest-report.md)（本次为 **85/85**）
- 完整控制台输出（含 S4/S5 两次真实重启的 PID 与全部 PASS 明细）：
  [`docs/selftest-console.log`](docs/selftest-console.log)
- labelSelector 优化专题（实现内容/实测/待补）：
  [`docs/label-selector-optimization.md`](docs/label-selector-optimization.md)
- 旧卷两次启动计量（题目指定数字）：
  [`docs/label-selector-measurement.md`](docs/label-selector-measurement.md)
  与原始数据 [`docs/label-selector-measurement.json`](docs/label-selector-measurement.json)
- 双服务栈 `/docs` 演示 + 丢回执对账转录：
  [`docs/label-selector-docs-demo.log`](docs/label-selector-docs-demo.log)
  （驱动脚本 `scripts/docs_demo.py`；旧卷计量脚本
  `scripts/volume_restart_measure.py`）
- 另以 `scripts/run_local.sh` 起常驻栈、用 `--base-url/--api-base` 远程模式
  跑同一套脚本（该模式重启走 `POST /api/controller/restart`）；本次还用与
  Compose 相同的 uvicorn 命令/环境语义在本机起双栈跑 `scripts/docs_demo.py`，
  退出码 0。
- 手工边界检查：错误停摆顺序/空推进/`quota=0`/非法故障模式均 422，
  未到恢复时刻跑轮次 409，未知轮次 404，`GET /api/report` 返回中文 Markdown；
  `docker-compose.yml` 通过 YAML 解析与服务/依赖/环境变量/卷结构校验。

**题目点名的自测均已实测通过**：双时刻分别建成（S1/S6），
断开后重启补跑且不重复（S4）；丢回执重启对账（S5，对账查询即优化后的
`drill/slot-uid=` 选择器，计量读取 1 份命中清单）；筛选与创建、清空交错
（S7 + 旧卷计量脚本 + docs_demo D/E 节）。

---

## 六、交付文件清单与改动核对

```
/workspace
├── Dockerfile                  # python:3.11-slim + requirements；两服务共用镜像
├── docker-compose.yml          # api + controller 两服务、健康检查、depends_on、命名卷
├── requirements.txt            # fastapi/uvicorn[standard]/httpx/pydantic（实测版本锁定）
├── requirements-dev.txt        # pytest
├── .dockerignore / .gitignore
├── README.md                   # 本说明（做成 / 实测 / 待补）
├── app/
│   ├── settings.py             # 环境变量与默认演练场景
│   ├── timeplan.py             # 纽约 DST 双 01:30 -> UTC 瞬间（含往返校验）
│   ├── schemas.py              # /docs 请求模型与校验
│   ├── controller_db.py        # 控制器 SQLite（config/clock/slots/rounds/calls/fault/events）
│   ├── k8s_store.py            # 模拟 API SQLite（k8s_jobs + 请求日志，唯一约束；选择器 SQL 下推与读取计量）
│   ├── label_selector.py       # 【新增】labelSelector 解析器 + SQL JSON 谓词 + Python 参考匹配
│   ├── k8s_client.py           # httpx 客户端、两类故障注入、Job 清单构造
│   ├── reconcile.py            # 轮次引擎：过期清扫/额度/先查后建/状态流转
│   ├── api_server.py           # 模拟 K8s API FastAPI（:8001，完整 labelSelector 文档/400、/sim/metrics）
│   └── main.py                 # 控制器 FastAPI（:8000，/docs 与全部查询端点）
├── scripts/
│   ├── self_test.py            # 85 项 E2E（S0–S7；spawn 自动双进程+真实重启 / remote / --docker）
│   ├── volume_restart_measure.py# 【新增】旧卷两次启动+首次筛选完整清单读取计量，产出 docs/label-selector-measurement.*
│   ├── docs_demo.py            # 【新增】对常驻双栈执行 /docs 同款选择器演示 + 丢回执对账
│   └── run_local.sh            # 本地双进程一键启动
├── tests/
│   ├── conftest.py             # 【新增】pytest 临时 SQLite 环境隔离
│   ├── test_timeplan.py        # 7 项时区测试
│   ├── test_reconcile.py       # 6 项轮次/故障/重启测试
│   └── test_label_selector.py  # 【新增】45 项选择器/下推/交错/旧卷/HTTP 测试
└── docs/
    ├── selftest-report.md      # 最近一次 E2E 逐项报告（85/85）
    ├── selftest-console.log    # 最近一次 E2E 完整控制台日志
    ├── label-selector-optimization.md  # 【新增】本次优化的实现/实测/待补专报
    ├── label-selector-measurement.md   # 【新增】旧卷两次启动计量表（脚本生成）
    ├── label-selector-measurement.json# 【新增】计量原始数据
    └── label-selector-docs-demo.log    # 【新增】/docs 双栈演示转录
```

交付前已核对：`python -m compileall app scripts tests` 与两应用导入均通过；
`pytest` **58/58**；E2E **85/85**（退出码 0）；旧卷计量脚本与
`docs_demo.py` 均退出码 0；工作区无残留测试进程、仓库内不产生 `data/`
或 `*.db`（测试/演示/旧卷数据均在 `/tmp`，证据落 `docs/`）。

---

## 七、待补事项与已知限制（如实说明）

1. **Docker Compose 未在本沙箱实际执行**：该环境没有 `docker`/`docker-compose`
   二进制、无 docker socket、当前用户非 root 且无 sudo，`unshare -Ur` 被内核
   拒绝（无法 rootless Docker）。因此 `docker compose up --build` 尚未在此机器
   实跑；已完成的等价验证是：用与 Compose 完全相同的 uvicorn 启动命令、相同的
   环境变量语义（仅 API 地址由容器名 `api:8001` 换为 `127.0.0.1:8001`、
   `/data` 卷换为共享 `/tmp` 目录）跑通双服务栈，`scripts/docs_demo.py`
   对其完成 `/docs` 选择器演示与丢回执对账（退出码 0，转录
   `docs/label-selector-docs-demo.log`）；`scripts/self_test.py` spawn 模式
   85/85（含真实控制器进程重启）；`docker-compose.yml` 已通过 YAML 与
   服务/依赖/环境变量/卷结构校验，依赖版本与本地实测安装一致。在有 Docker
   的环境请执行 `docker compose up --build` 后运行
   `.venv/bin/python scripts/self_test.py --docker`（脚本的 Docker 模式已
   实现，会自动 `compose up --build -d` 并用 `docker compose restart controller`
   做重启，但该路径在本机未能验证）；旧卷两次启动计量可运行
   `python scripts/volume_restart_measure.py`。
2. **故障是确定性的传输层模拟**：`disconnect_before_write` 采用“不发出请求 +
   抛出模拟断连”的方式（台账与 API 请求日志可证明未到达/未落库），
   没有制造真实 TCP RST、半开连接或网络分区；`drop_response_after_commit`
   则是真实 HTTP 提交成功后丢弃客户端回执。若需要更强保真，可在模拟 API 侧
   加断连中间件或引入 toxiproxy。
3. **虚拟时钟手动推进、轮次显式触发**：这是题目“推进时钟 + 每轮设额度”的
   演练形态，没有后台定时 worker 自动跑轮；接入真实 CronJob 控制器时，
   `run_round` 的对账逻辑可直接复用，时钟换成真实时间与 `startingDeadlineSeconds`。
4. **模拟 K8s API 只覆盖 Job 最小表面**（list/create/get +
   等值/存在/逗号并列 labelSelector（含 `==`/`!=`）与 K8s 风格 400/409/404
   响应、`/sim/metrics` 读取计量），不执行容器、不涉及 RBAC/etcd/真实
   CronJob 控制器；选择器尚未实现 set-based `in/notin`；Job 清单中的
   `bitnami/kubectl` 巡检命令不会真正拉取执行。
5. 未配置 ruff/mypy/CI；未做浏览器级 Swagger 点击自动化（已校验 `/docs`
   返回 200、OpenAPI 含端点与预填示例）。
6. 默认剧本固定在 **2026-11-01**（2026 年拨回日）；`timezone/local_time/dates`
   均已参数化，其他年份/时区可在配置中直接改；春季跳变日 01:30 等边界由
   `timeplan` 的 UTC 往返校验处理（01:30 本身在春令跳变 02:00 之前，不受缺失小时影响）。
7. 本次改动按惯例保留在工作区未自动提交 git；如需落库可在确认后提交。
