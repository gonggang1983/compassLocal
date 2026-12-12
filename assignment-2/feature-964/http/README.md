# Feature 964 作业二：单进程 HTTP 同源对照

用同一套探针分别从 `98bda8b` 原始树和以此为基的最小修复树启动 Agent。每次执行只启动一个 Agent 进程，不启动第二消费者/Scheduler；真实接入独立 PostgreSQL 17、Redis、迁移、advisory lock、消费者、租约和 Redis Stream。直接通过 FastAPI/Uvicorn 的 HTTP 路由提交、检查和读回。授权由本地 HTTP 夹具模拟，生成模型由夹具 transport 和 `ControlledExecutor` 替代，不调用线上模型或 Web。固定业务回答为「验收汇总金额 380 分。」。

同目录 `runtime_e2e*.py` 为 `315fe5d79f5ec1d932519ee6d1ad6d6170c5abd2` 的三个原始夹具文件，两个源码版本共用。`compare_http.py` 复用隔离容器、探针/HTTP 客户端、业务请求/PG 查询/执行账本，并将其中 TC-01 单实例锁竞争、探针和读回步骤组织为可测量的对照。仅重定向夹具的目标 `ROOT`，在目标树准备现有 schema、导入 Agent 源码；不需要线上服务、根 `.env` 或更改源码。

## 执行

从**每个目标源码树根目录**执行，`PY` 指向具备锁定 Agent 依赖的 Python 3.13 环境（可由 `uv sync --locked` 准备）。Docker daemon 必须可用，夹具自行启动/清理两个随机命名容器，端口随机分配并只绑定 loopback。单次常规端到端窗口由多种探针上限组合，不构成 SLA。

```bash
H=/mnt/d/compassLocal/work/feature-964-assignment/http
LABEL=original       # 最小修复树改为 minimal
for FAULT in terminate heartbeat-sql; do
  PYTHONUTF8=1 PYTHONDONTWRITEBYTECODE=1 LITELLM_LOCAL_MODEL_COST_MAP=True \
    PYTHONPATH="$PWD/apps/agent/src:$PWD" \
    "$PY" "$H/compare_http.py" --label "$LABEL" --fault "$FAULT" \
    --out "$H/$LABEL-$FAULT"
  printf '%s/%s exit=%s\n' "$LABEL" "$FAULT" "$?"
done
```

输出目录必须是本目录下的新子目录；用新的路径重跑。默认每阶段连续提交 3 条 Run，消费并读回上一条后再提交下一条；这是单槽、受控 workload 的观测完成率，包含 HTTP、等待和采样开销，不是并发压力测试或线上 TPS。

- `terminate`：复用 TC-01，在隔离 PG 中排队申请同一 key 独占锁，再定向调用 `pg_terminate_backend`，观察 `/readyz` 503 与 `/healthz` 200，释放独占锁后观察新 backend 接管、状态码 200、同一个 Agent PID/worker boot ID 的真实消费。原始版若从 driver invalidation 恢复，保留其通过结果。
- `heartbeat-sql`：同一进程/隔离依赖中，仅把**原 owner PostgreSQL backend**上的既有 `SELECT 1` 心跳 SQL 替换为真实的 `SELECT 1 / 0`，记录 `SQLSTATE 22012` 且 `connection_invalidated=false`；不注入虚构异常，不改 readiness/业务路由、锁或队列代码。该注入伴随真实 PG 独占锁竞争。只将故障持续施加到旧 backend；健康新 backend 不受影响。旧版若持续保留旧会话，恢复窗口超时后还测一次拒绝提交，不杀旧会话来人为完成验收。
- `0` = 满足探针、同 PID/worker、领取、完成、结果读回；`2` = 已观察故障降级，但释放阻断后窗口内未恢复；`1` = 环境/断言/执行异常。只有 `0` 覆盖 TC-01 的完整条件，`2` 可作为未通过的对照证据。

## 证据

- `result.json`：Git HEAD（Git 工作树存在时）、runtime 文件 SHA-256、试验标签和依赖版本、单调时钟相对毫秒时间线、实际 HTTP 状态码、Agent PID/PG backend PID、Run ID、lease/terminal 行摘要、消息与 Redis Stream 条数、分阶段吞吐观测。`recovery_timeout` 跳过后续批次，吞吐留空，另报该窗口内的单次提交状态。
- `redacted.jsonl`：只输出白名单字段与运行日志事件计数；保留 PID、backend PID、Run ID 等相关性标识，不发布 raw logs、凭据、请求头、上游主体和原始异常。私有暂存目录在正常收尾和异常退出路径中删除。运行期间或遭强制终止可能留有 `private-*`，不要复制或提交；仅清理本次创建的对应目录与容器。
