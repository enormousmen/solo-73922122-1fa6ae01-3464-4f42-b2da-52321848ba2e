# Kubernetes Job / ConfigMap 删除演练（前台级联删除）+ CronJob 换班

单命名空间内模拟 Kubernetes 的**前台级联删除**语义，聚焦一个具体问题：
**删除 Job 时，被多个 Job 共用的 ConfigMap 必须留给其他作业；只有无人再需要时才回收。**

在此之上模拟 CronJob 的**换班**（`concurrencyPolicy: Forbid`）：**周期批处理的下一轮
必须等上一轮退场才能接班**。上报计划时刻后，上一轮按 UID 发起前台删除，删完自动
创建下一轮；只保留最新待启动时刻，重名冲突保留待启动记录并可重试。

用 FastAPI + SQLite 实现，状态持久化，进程重启后自动续跑未完成的清理与换班。

---

## 1. 需求到实现的映射

| 需求 | 实现 |
| --- | --- |
| 单命名空间 | `Store(namespace=...)`，由 `DRILL_NAMESPACE` 注入，所有对象视图带 `namespace`，客户端不可指定其他命名空间 |
| ConfigMap 支持多个 Job 归属 | `owner_refs(config_uid, job_uid)` 多对多表 |
| ConfigMap 支持 finalizer | `finalizers(config_uid, name)`，可 0..N 个 |
| Job 开始删除后禁止新增指向它的 ownerReferences | `add_owner` 在 `job.deletion_started_at` 非空时返回 `409 JOB_DELETING` |
| 回收时若配置仍有未进入删除的 Job，只解除待删 Job 的引用 | `_reconcile` 第 2 步：存在其他 `active` owner 时 `DELETE` 单条引用 |
| 否则配置进入删除并停止接收新归属 | `CONFIGMAP_DELETING`：无存活 owner 时设置 `deletion_started_at`；之后 `add_owner` / `add_finalizer` 均 409 |
| 有 finalizer 就等收尾确认 | 只有 finalizer 集合为空时 ConfigMap 才 tombstone；否则 Job 保持 `deleting` |
| 待删 Job 等仍归属它的配置删完 | 第 3 步仅在 Job 无任何引用时才 tombstone |
| 查询列出阻塞项 | `GET /api/v1/deletions`，Job 视图含 `blockers[]`（配置名/UID/状态/待确认 finalizer） |
| 其他作业可照常操作 | 所有操作按对象独立；阻塞不持有全局锁、不阻塞其他 Job/ConfigMap |
| 归属和收尾都按 UID 判定 | 引用以 UID 为键；`job_uid` / `configmap_uid` 为可选乐观守卫；finalizer 确认**必须**带 `uid` |
| 同名重建不承接旧回收 | 重建获得新 UID 且初始 `active`；带旧 UID 的附加/删除/确认一律 `409 *_UID_MISMATCH` |
| 重启后继续清理 | lifespan 启动时执行 `reconcile_all()`；每次写操作也在同一事务内 reconcile |
| 换班 API：计划名 + 计划时刻(Unix 秒) + 要建的 Job 名 | `POST /api/v1/cronjobs/{name}/shift`，首次上报自动登记计划 |
| 上一轮未退场时按 UID 发起前台删除 | `cron_schedules.current_job_uid` 指向当前轮 Job；reconcile 第 4 步对其 `UPDATE deletion_started_at`（按 UID，不碰同名重建） |
| 删完才自动创建下一轮 | reconcile 第 4 步仅在当前轮 `deleted_at` 非空后创建 pending Job；任何写操作（finalizer 确认、删占用者、重启）都会推进 |
| 只保留最新待启动时刻，迟到旧时刻不补建 | `pending_*` 只有一条；更晚时刻覆盖（`superseded`），更早时刻丢弃（`stale`） |
| 同一计划同一时刻最多建一个 Job | `last_started_at` 记录已建时刻；`scheduled_at <= last_started_at` 一律不再建（`duplicate`/`stale`） |
| 重试最新时刻沿用首次登记的 Job 名 | `scheduled_at == pending_scheduled_at` 时忽略新名字（`retry`），以 `pending_job_name` 为准 |
| 无关同名 Job 占名：报冲突、保留待启动、删除照常生效 | 创建前查占用者；冲突不回滚、不报错，查询视图给 `blocked.reason=job_name_conflict`，pending 保留 |
| 解除冲突后可重试，重启后接着处理 | 占用者删除/任何写操作/启动 reconcile 都会重试创建；也可重报同一时刻显式重试 |
| 查询给出当前 Job UID、待启动时刻、受阻原因 | `GET /api/v1/cronjobs/{name}`：`current_job.uid`、`pending`、`blocked` |
| Docker Compose 启动 | `Dockerfile` + `docker-compose.yml`，SQLite 落在具名卷 `/data` |
| API 调用示例 | `examples/drill.sh`（bash+curl）、`examples/drill_http.py`（纯 Python）、`examples/shift.sh`（换班 + 重名重试） |

## 2. 服务启动

```bash
docker compose up --build -d
curl -s localhost:8000/healthz        # {"status":"ok"}
docker compose logs -f drill
```

持久化：`drill-data` 卷挂载到 `/data`，`DRILL_DB_PATH=/data/drill.db`。
`docker compose restart drill` 或 `down`（不带 `-v`）后再 `up` 都会复用同一数据库，
启动时自动续跑清理。

本地开发（无 Docker）：

```bash
python3 -m pip install -r requirements.txt -r requirements-dev.txt
DRILL_DB_PATH=./data/drill.db uvicorn app.main:app --reload
python3 -m pytest -q
```

## 3. 状态机

```
Job:        active ──DELETE──> deleting ──(无剩余引用)──> deleted(tombstone)
ConfigMap:  active ──(最后一个 active owner 开始删除 / 显式 DELETE)──> deleting
            deleting ──(finalizer 集合为空)──> deleted(tombstone)

deleting 的 ConfigMap 拒绝 add_owner / add_finalizer。
deleting 的 Job 拒绝 add_owner（无论目标是哪个配置）。
```

一次 reconcile（幂等，循环至不动点）：
1. 删除「deleting 且无 finalizer」的 ConfigMap，并清掉其全部引用；
2. 对每个 deleting Job 的每条引用：
   - 若该配置还有别的 **active** owner → 只删除这一条引用；
   - 否则若配置尚未删除 → 配置 `deletion_started`；
   - 否则（配置已在删除且有 finalizer）→ 引用保留，Job 继续被阻塞；
3. 删除「deleting 且无任何引用」的 Job；
4. 换班：对有 pending 的计划——上一轮 Job 还活着就（按 UID）置为 deleting 并等待；
   上一轮已删完就创建 pending Job（名字被无关 Job 占用则保留 pending 等下一轮 reconcile）。

## 4. CronJob 换班

`cron_schedules` 每行一个计划：

```
current_job_uid       当前轮 Job 的 UID（tombstone 保留，指针永远可解析）
last_started_at       最近一次已建 Job 的计划时刻（Unix 秒）
pending_*             唯一一条待启动记录：时刻 + 首次登记的 Job 名 + 登记时间
```

`POST /api/v1/cronjobs/{name}/shift` 上报一个计划时刻后的登记规则：

| 上报时刻 T | 结果（响应 `outcome`） |
| --- | --- |
| T == `last_started_at` | `duplicate`：该时刻已建过 Job，忽略 |
| T < `last_started_at`，或 T < pending 时刻 | `stale`：迟到时刻不补建，忽略 |
| T == pending 时刻 | `retry`：沿用首次登记的 Job 名重试 |
| T > pending 时刻（或暂无 pending） | `queued` / `superseded`：登记/覆盖为最新 pending |

随后同一事务内 reconcile：上一轮 Job 仍在 → 按 UID 发起前台删除并等待；
上一轮已删完 → 创建 pending Job（带 `schedule` / `scheduled-at` 标签），
`last_started_at` 前移、pending 清空。若 pending 的 Job 名被**无关**同名 Job 占用，
不报错不回滚（已完成的删除照常生效），查询视图的 `blocked` 给出
`job_name_conflict` 与占用者 UID；占用者消失后的任何 reconcile（删占用者的请求、
其他写操作、进程重启）都会自动完成创建，也可重报同一时刻显式重试。

`GET /api/v1/cronjobs/{name}` 返回：`current_job`（含 UID、状态、删除阻塞项）、
`pending`（待启动时刻与 Job 名）、`blocked`（`previous_job_deleting` /
`job_name_conflict` 及详情）、`last_started_at`。

## 5. API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查 |
| POST | `/api/v1/jobs` | 建 Job `{name, labels?}` |
| GET | `/api/v1/jobs?include_deleted=` | 列 Job（含 `blockers`/`references`） |
| GET | `/api/v1/jobs/{name}` / `/by-uid/{uid}` | 查 Job |
| DELETE | `/api/v1/jobs/{name}?expected_uid=` | 发起前台删除，同步返回结果与本次 reconcile 统计 |
| POST | `/api/v1/configmaps` | 建 ConfigMap `{name, finalizers?, data?}` |
| GET | `/api/v1/configmaps?include_deleted=` | 列 ConfigMap（含 `owners`、`pending_finalizers`） |
| GET | `/api/v1/configmaps/{name}` / `/by-uid/{uid}` | 查 ConfigMap |
| POST | `/api/v1/configmaps/{name}/owners` | 加归属 `{job_name, job_uid?, configmap_uid?}`，新建 201 / 已存在 200 |
| POST | `/api/v1/configmaps/{name}/finalizers` | 加 finalizer `{finalizer}` |
| POST | `/api/v1/configmaps/{name}/finalizers/complete` | **收尾确认** `{finalizer, uid}`，uid 必填 |
| DELETE | `/api/v1/configmaps/{name}?expected_uid=` | 显式发起配置删除 |
| POST | `/api/v1/cronjobs/{name}/shift` | 换班上报 `{scheduled_at, job_name}`，返回计划视图、`outcome` 与 reconcile 统计 |
| GET | `/api/v1/cronjobs` / `/api/v1/cronjobs/{name}` | 查计划：当前 Job UID、待启动时刻、受阻原因 |
| GET | `/api/v1/deletions` | 所有进行中删除及阻塞项 |
| POST | `/api/v1/admin/reconcile` | 手动跑一次清理（与启动时相同） |
| GET | `/api/v1/events?limit=&subject_uid=` | 事件日志 |

错误响应：`{"error": {"code": "...", "message": "..."}}`。
常见 code：`DUPLICATE_NAME`、`JOB_DELETING`、`CONFIGMAP_DELETING`、
`JOB_UID_MISMATCH`、`CONFIGMAP_UID_MISMATCH`、`FINALIZER_NOT_PRESENT`、
`JOB_NOT_FOUND`、`CONFIGMAP_NOT_FOUND`、`CRONJOB_NOT_FOUND`。

换班上报的 `outcome`：`queued`（登记新 pending）、`superseded`（覆盖旧 pending）、
`retry`（重试当前 pending，沿用首次登记名）、`stale`（迟到时刻，不补建）、
`duplicate`（该时刻已建过 Job）。冲突与等待不算错误，体现在计划视图的 `blocked` 中。

## 6. 调用示例

完整可运行脚本见 `examples/drill.sh`（需服务已启动）：

```bash
./examples/drill.sh http://localhost:8000
```

核心片段：

```bash
API=http://localhost:8000/api/v1

# 两个 Job 共用一个带 finalizer 的 ConfigMap
curl -sX POST $API/jobs -H 'content-type: application/json' -d '{"name":"batch-a"}'
curl -sX POST $API/jobs -H 'content-type: application/json' -d '{"name":"batch-b"}'
curl -sX POST $API/configmaps -H 'content-type: application/json' \
  -d '{"name":"shared-settings","finalizers":["example.com/hold"]}'
curl -sX POST $API/configmaps/shared-settings/owners \
  -H 'content-type: application/json' -d '{"job_name":"batch-a"}'
curl -sX POST $API/configmaps/shared-settings/owners \
  -H 'content-type: application/json' -d '{"job_name":"batch-b"}'

# 删 batch-a：配置因 batch-b 仍在而保留
curl -sX DELETE $API/jobs/batch-a

# 删 batch-b：配置进入删除，被 finalizer 挡住，Job 保持 deleting
curl -sX DELETE $API/jobs/batch-b
curl -s $API/deletions            # 查看阻塞项

# 收尾确认（uid 取自创建/查询响应）
curl -sX POST $API/configmaps/shared-settings/finalizers/complete \
  -H 'content-type: application/json' \
  -d '{"finalizer":"example.com/hold","uid":"<configmap-uid>"}'
```

换班演示见 `examples/shift.sh`（需服务已启动），覆盖「上一轮被 finalizer 卡住 →
确认后自动接班」与「无关同名 Job 占名 → 解除后自动/手动重试」两条主线：

```bash
./examples/shift.sh http://localhost:8000
```

核心片段：

```bash
API=http://localhost:8000/api/v1
T1=1733000000; T2=1733000060

# 第一轮上岗；用带 finalizer 的配置拖住它的退场
curl -sX POST $API/cronjobs/nightly/shift -H 'content-type: application/json' \
  -d "{\"scheduled_at\":$T1,\"job_name\":\"nightly-$T1\"}"
curl -sX POST $API/configmaps -H 'content-type: application/json' \
  -d '{"name":"shift-state","finalizers":["example.com/hold"]}'
curl -sX POST $API/configmaps/shift-state/owners -H 'content-type: application/json' \
  -d "{\"job_name\":\"nightly-$T1\"}"

# 第二轮上报：上一轮被按 UID 前台删除，pending 等待
curl -sX POST $API/cronjobs/nightly/shift -H 'content-type: application/json' \
  -d "{\"scheduled_at\":$T2,\"job_name\":\"nightly-$T2\"}"
curl -s $API/cronjobs/nightly        # 当前 Job UID + 待启动时刻 + 受阻原因

# 收尾确认后，第二轮自动创建
curl -sX POST $API/configmaps/shift-state/finalizers/complete \
  -H 'content-type: application/json' \
  -d '{"finalizer":"example.com/hold","uid":"<configmap-uid>"}'

# 重名冲突：无关 Job 占了 pending 的名字 → blocked=job_name_conflict，pending 保留
curl -sX POST $API/jobs -H 'content-type: application/json' -d '{"name":"squatter"}'
curl -sX POST $API/cronjobs/nightly/shift -H 'content-type: application/json' \
  -d '{"scheduled_at":1733000120,"job_name":"squatter"}'
curl -sX DELETE $API/jobs/squatter   # 解除冲突，本次 reconcile 自动接班
```

## 7. 设计取舍

- **删除请求同步返回**：前台删除语义下调用方关心“是否删完 / 还在等谁”，
  因此 `DELETE` 直接返回对象最终视图与阻塞项，而不是 202 + 轮询。
  阻塞中的 Job 依然可查、可列出阻塞项。
- **回收在写路径内完成**：每次写操作在 `BEGIN IMMEDIATE` 事务里先改状态再
  reconcile，保证响应返回时状态已收敛；启动时再跑一次以覆盖崩溃窗口。
- **UID 是唯一真相**：名称只用于定位；所有引用、守卫、finalizer 确认都落到 UID。
  可选 `*_uid` 守卫让调用方显式拒绝跨代操作，finalizer 确认强制要求 UID。
  换班对上一轮的删除同样按 `current_job_uid` 发起，同名重建不会被误删。
- **换班冲突不是请求错误**：同名占用属于环境状态而非调用方过错，因此 shift 返回
  200 并把冲突写进计划视图的 `blocked`，pending 与已完成的删除都保留；
  解除占用后任何 reconcile 都会自动完成接班。
- **受阻原因读时推导**：`blocked` 由当前状态在查询时计算，不落库，
  避免与 reconcile 的推进产生不一致。
- **单进程假设**：SQLite + 进程内 `RLock`，适合演练/教学与单副本部署；
  多副本需改成外部数据库并把 reconcile 放到后台 worker。

## 8. 已知边界

- 未实现 Kubernetes 的 `propagationPolicy`（Background/Orphan）选项，仅前台语义。
- 换班只模拟 `Forbid` 并发策略；`Allow` / `Replace` 与 `startingDeadlineSeconds`、
  成功/失败历史保留上限等 CronJob 字段未建模。计划对象本身不提供删除接口。
- 无鉴权/多租户；namespace 固定由环境变量注入。
- 未做分页，事件表只保留不清理（演练规模可接受）。
