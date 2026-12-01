# Kubernetes Job / ConfigMap 删除演练（前台级联删除）

单命名空间内模拟 Kubernetes 的**前台级联删除**语义，聚焦一个具体问题：
**删除 Job 时，被多个 Job 共用的 ConfigMap 必须留给其他作业；只有无人再需要时才回收。**

用 FastAPI + SQLite 实现，状态持久化，进程重启后自动续跑未完成的清理。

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
| Docker Compose 启动 | `Dockerfile` + `docker-compose.yml`，SQLite 落在具名卷 `/data` |
| API 调用示例 | `examples/drill.sh`（bash+curl）、`examples/drill_http.py`（纯 Python） |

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
3. 删除「deleting 且无任何引用」的 Job。

## 4. API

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
| GET | `/api/v1/deletions` | 所有进行中删除及阻塞项 |
| POST | `/api/v1/admin/reconcile` | 手动跑一次清理（与启动时相同） |
| GET | `/api/v1/events?limit=&subject_uid=` | 事件日志 |

错误响应：`{"error": {"code": "...", "message": "..."}}`。
常见 code：`DUPLICATE_NAME`、`JOB_DELETING`、`CONFIGMAP_DELETING`、
`JOB_UID_MISMATCH`、`CONFIGMAP_UID_MISMATCH`、`FINALIZER_NOT_PRESENT`、
`JOB_NOT_FOUND`、`CONFIGMAP_NOT_FOUND`。

## 5. 调用示例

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

## 6. 设计取舍

- **删除请求同步返回**：前台删除语义下调用方关心“是否删完 / 还在等谁”，
  因此 `DELETE` 直接返回对象最终视图与阻塞项，而不是 202 + 轮询。
  阻塞中的 Job 依然可查、可列出阻塞项。
- **回收在写路径内完成**：每次写操作在 `BEGIN IMMEDIATE` 事务里先改状态再
  reconcile，保证响应返回时状态已收敛；启动时再跑一次以覆盖崩溃窗口。
- **UID 是唯一真相**：名称只用于定位；所有引用、守卫、finalizer 确认都落到 UID。
  可选 `*_uid` 守卫让调用方显式拒绝跨代操作，finalizer 确认强制要求 UID。
- **单进程假设**：SQLite + 进程内 `RLock`，适合演练/教学与单副本部署；
  多副本需改成外部数据库并把 reconcile 放到后台 worker。

## 7. 已知边界

- 未实现 Kubernetes 的 `propagationPolicy`（Background/Orphan）选项，仅前台语义。
- 无鉴权/多租户；namespace 固定由环境变量注入。
- 未做分页，事件表只保留不清理（演练规模可接受）。
