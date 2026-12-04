# 旧 SQLite 卷两次启动 · 首次筛选完整清单读取计量

- 生成时间（UTC）：2026-12-04T22:13:42.942674+00:00
- Python：`3.11.2`；SQLite：`3.40.1`
- 旧卷路径：`/tmp/cron-drill-label-volume/k8s_api.db`
- 卷说明：已按基线表结构播种旧卷 5 个 Job；预置 Job：`inspect-ny-20261031t0530z`, `inspect-ny-20261101t0530z`, `inspect-ny-20261101t0630z`, `ops-nightly-backup`, `monitor-prod-01`
- 计量口径：`manifests_read` = 列表调用中被 `json.loads` 反序列化的完整 Job 清单份数；labelSelector 已下推 SQL，等于本次命中行数（零命中为 0）。

## 一、两次启动与每次首次筛选

| 启动次序 | PID | 启动时 /health 的卷内 Job 数 | 启动后 list_calls | 启动后累计完整清单读取 | 首次筛选 selector | 首次筛选结果 | 首次筛选读取完整清单数 |
|---|---|---|---|---|---|---|---|
| 第 1 次 | 312 | 5 | 0 | 0 | `drill/schedule=new-york-daily-0130,drill/fold=1` | `inspect-ny-20261101t0630z` | **1** |
| 第 2 次 | 318 | 6 | 0 | 0 | `drill/schedule=volume-rebirth` | `vol-rebirth-job` | **1** |

> 启动阶段只做 `init_schema()` 与启动日志，`/health` 只做 `COUNT(*)`，不反序列化任何 Job 清单，因此启动后计量为 0；首次筛选才产生清单读取。

## 二、第 1 次启动后的筛选矩阵与零命中

| 场景 | selector | 命名空间 | 结果 Job | 读取完整清单数 | SQL 行 | 下推 |
|---|---|---|---|---|---|---|
| 零命中 | `drill/schedule=new-york-daily-0130,drill/fold=9` | inspection | （空） | **0** | 0 | True |
| 矩阵 | `drill/slot-uid` | inspection | `inspect-ny-20261031t0530z`, `inspect-ny-20261101t0530z`, `inspect-ny-20261101t0630z`, `ops-nightly-backup` | **4** | 4 | True |
| 矩阵 | `drill/gen=legacy` | inspection | `inspect-ny-20261031t0530z`, `inspect-ny-20261101t0530z`, `inspect-ny-20261101t0630z`, `ops-nightly-backup` | **4** | 4 | True |
| 矩阵 | `team=ops` | inspection | `ops-nightly-backup` | **1** | 1 | True |
| 矩阵 | `drill/slot-uid` | monitoring | `monitor-prod-01` | **1** | 1 | True |
| 矩阵 | `（无 selector 全量）` | 全部（/sim/jobs） | `inspect-ny-20261031t0530z`, `inspect-ny-20261101t0530z`, `inspect-ny-20261101t0630z`, `monitor-prod-01`, `ops-nightly-backup` | **5** | 5 | False |

## 三、两次启动之间：建 1 个 Job 与被拒创建交错

- 中间 POST 新 Job `vol-rebirth-job`（新标签 `drill/schedule=volume-rebirth`、`drill/gen=reborn`）：HTTP 201；建成后立即按 `drill/slot-uid=vol-rebirth-uid-20261204` 查询命中 ['vol-rebirth-job']，读取 **1** 份完整清单。
- 被拒创建（非法名/缺 slot 标签/重复同名）HTTP 状态：[422, 422, 409]；随后重跑首次复合筛选 `drill/schedule=new-york-daily-0130,drill/fold=1` 结果仍为 ['inspect-ny-20261101t0630z']，读取 **1** 份，不受被拒创建影响。

## 四、第 2 次启动后：旧卷 Job 仍可查

- 第 2 次启动 /health 报告卷内 Job 数：**6**（5 旧 + 1 中间新建）。
- `drill/gen=legacy`（inspection）→ 4 个：`inspect-ny-20261031t0530z`, `inspect-ny-20261101t0530z`, `inspect-ny-20261101t0630z`, `ops-nightly-backup`；读取完整清单 **4** 份。
- `drill/schedule=new-york-daily-0130,drill/fold=1`（inspection）→ 1 个：`inspect-ny-20261101t0630z`；读取完整清单 **1** 份。
- `drill/slot-uid`（inspection）→ 5 个：`inspect-ny-20261031t0530z`, `inspect-ny-20261101t0530z`, `inspect-ny-20261101t0630z`, `ops-nightly-backup`, `vol-rebirth-job`；读取完整清单 **5** 份。
- `（无 selector 全量）`（全部（/sim/jobs））→ 6 个：`inspect-ny-20261031t0530z`, `inspect-ny-20261101t0530z`, `inspect-ny-20261101t0630z`, `monitor-prod-01`, `ops-nightly-backup`, `vol-rebirth-job`；读取完整清单 **6** 份。
- 直接 GET 旧 Job `inspect-ny-20261101t0530z`：HTTP 200，旧标签 `drill/slot-uid=0130-20261101T0530Z` 原样可读。
- 请求日志中两次 STARTUP 记录条数：2（同一 SQLite 卷跨进程重启保留）。

## 五、结论

1. 同一旧卷两次启动均成功打开基线表结构的 SQLite；第 1 次启动卷内 5 个 Job，第 2 次启动 6 个（中间新建 1 个已持久化）。
2. 第 1 次启动首次复合筛选 `drill/schedule=new-york-daily-0130,drill/fold=1` 仅命中 1 个 Job，实际反序列化完整清单 **1** 份（旧实现会读出 inspection 命名空间全部 4 份、全库 5 份）；零命中筛选读取 **0** 份。
3. 第 2 次启动首次筛选 `drill/schedule=volume-rebirth` 命中中间新建 Job，读取 **1** 份；旧标签筛选与旧 Job 单查均正常。
4. 所有筛选 `pushed_down=true`，标签判定与返回清单来自同一 SQL 语句的同一行 manifest。
