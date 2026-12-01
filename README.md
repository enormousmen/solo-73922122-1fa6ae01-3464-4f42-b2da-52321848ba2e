# Job / ConfigMap 删除演练（前台级联删除）+ CronJob 换班

单命名空间内用 FastAPI + SQLite 演练 Kubernetes 前台级联删除：删除 Job 时，
被多个 Job 共用的 ConfigMap 留给其他作业；无人需要时才进入删除并等待 finalizer 收尾。
归属与收尾均按 UID 判定，同名重建不承接旧回收；进程重启后自动续跑。

在此之上提供 **CronJob 换班 API**（`concurrencyPolicy: Forbid` 语义）：周期批处理
必须等上一轮退场才能接班。上报计划时刻后，上一轮按 UID 发起前台删除，删完自动
创建下一轮；只保留最新待启动时刻，同一时刻最多建一个 Job，重名冲突保留待启动记录。

- 设计说明与需求映射：[docs/design.md](docs/design.md)
- API 示例脚本：[examples/drill.sh](examples/drill.sh)、[examples/drill_http.py](examples/drill_http.py)、[examples/shift.sh](examples/shift.sh)（换班 + 重名重试）

## 启动

```bash
docker compose up --build -d
curl -s localhost:8000/healthz          # {"status":"ok"}
./examples/drill.sh http://localhost:8000    # 前台级联删除演练
./examples/shift.sh http://localhost:8000    # CronJob 换班演练
```

数据落在具名卷 `drill-data`（`/data/drill.db`）。`docker compose restart` 或
`down` 后重新 `up` 会复用同一库，启动时自动清理未完成项、续处理待启动的换班。

无 Docker 时：

```bash
python3 -m pip install -r requirements.txt -r requirements-dev.txt
DRILL_DB_PATH=./data/drill.db uvicorn app.main:app --reload
python3 -m pytest -q
```

交互式文档：<http://localhost:8000/docs>

## 核心规则速览

| 场景 | 结果 |
| --- | --- |
| 删 Job，配置还有其他 active Job | 只解除该 Job 的引用，配置保留 |
| 删 Job，配置再无人需要 | 配置进入 `deleting`，停止接收新归属 |
| 配置有 finalizer | Job 保持 `deleting`，`GET /api/v1/deletions` 列出阻塞项 |
| finalizer 收尾确认 | `POST .../finalizers/complete`，必须带 ConfigMap `uid` |
| 同名对象重建 | 新 UID、初始 `active`；带旧 UID 的请求一律 409 |
| 进程重启 | 启动时 `reconcile_all()` 续跑 |
| 换班上报（有时刻更晚的 pending） | 只保留最新时刻，旧时刻 `stale` 不补建 |
| 上一轮还在 | 按 UID 前台删除上一轮，pending 等待；删完自动建下一轮 |
| 同一计划同一时刻重复上报 | 最多建一个 Job；pending 期间重试沿用首次登记的 Job 名 |
| 无关同名 Job 占用名字 | 报 `job_name_conflict`，保留 pending；占用者消失后自动/手动重试 |

## 目录

```
app/
  api.py       FastAPI 应用工厂与路由
  main.py      ASGI 入口（uvicorn app.main:app）
  models.py    请求校验模型
  store.py     SQLite 状态机与 reconcile（含换班调度）
tests/         26 项行为测试
examples/      curl 与 Python 两版端到端示例 + 换班演示
docs/design.md 设计说明
```
