# Feature 964：Owner 生命周期 PostgreSQL 对照评测

`owner_lifecycle.py` 在新 Python 进程中从指定源码树导入真实 `DurableRuntime`，以**同一入口、同一 PostgreSQL 环境、同一锁定 Python 环境**对比 `98bda8b` 与只改 owner 生命周期的候选版本。入口不改源码、不迁移 schema、不访问项目环境配置或外部服务。

## 在 WSL2 中运行

前提：Docker daemon 可用；目标源码已准备好；可用的 Agent Python 3.13 环境（例如从基线工作树执行 `uv sync --locked --package compass-agent` 后取其 `.venv/bin/python`；两轮评测用同一个解释器）。测试直接依赖 SQLAlchemy、psycopg，加上目标源码被导入所需的 Agent 依赖。没有 `psycopg`/PostgreSQL 时不会退回 SQLite。

下例使用**新建的专用本地容器和空数据库**，不使用项目已有数据库、卷与凭据；若 `55479` 已被占用，选另一个空闲端口。不要用 SSH 隧道、代理转发或线上库替代。

```bash
EVAL=/mnt/d/compassLocal/work/feature-964-assignment/eval
BASE=/path/to/baseline-checkout
FIXED=/path/to/minimal-fix-checkout
PY=/path/to/locked-agent-venv/bin/python

NAME=$(docker run --rm -d -e POSTGRES_DB=owner_eval \
  -e POSTGRES_PASSWORD=owner_eval_only -p 127.0.0.1:55479:5432 postgres:17)
trap 'docker stop "$NAME" >/dev/null' EXIT
for attempt in $(seq 1 30); do
  docker exec "$NAME" pg_isready -h 127.0.0.1 -U postgres -d owner_eval && break
  sleep 1
done
export COMPASS_OWNER_EVAL_DSN=postgresql+psycopg://postgres:owner_eval_only@127.0.0.1:55479/owner_eval

"$PY" -B "$EVAL/owner_lifecycle.py" --source "$BASE" --revision 98bda8b \
  --label baseline --repeat 5 --output "$EVAL/baseline.json"
"$PY" -B "$EVAL/owner_lifecycle.py" --source "$FIXED" \
  --label candidate --repeat 5 --strict --output "$EVAL/candidate.json"
```

Git worktree 自动记录实际 `HEAD`、是否有未提交源码改动及 owner 源文件 SHA-256；如候选未提交且 `HEAD` 仍为 `98bda8b`，如实保留共同 HEAD，由 `owner_file_sha256` 表明实际读入的源码不同。源码归档/overlay 需要显式传 `--revision` 标明基础提交（两轮均可传 `98bda8b`）；归档若处于项目 Git 根目录下，报告额外输出实际及提交中的 Git blob 并核对。独立归档请另外保留生成命令/补丁哈希。

默认在独占与共享模式各跑 9 类，共 18 个组合。可用 `--case normal --repeat 1` 做预检；`--mode`、`--case` 可重复传参。退出码：`0` 完成测量（默认允许基线存在预期不达标）；`1` 指定 `--strict` 且有行为不达标；`2` 基础设施或用例执行出错。每次 trial 后写入当前 JSON，便于诊断中断；正式汇报要求顶层 `status: completed`，并报告个别 trial 的 `error`。

## 场景与证据边界

| 场景 | 真数据库 / 明确替身 | 判定重点 |
| --- | --- | --- |
| `normal` | 真实锁、`pg_locks`、单槽 QueuePool、普通 SQL | 启动准入，锁模式正确，业务查询无饥饿，关闭清理真实 owner backend |
| `contention` | 第二真实会话持有互斥锁 | 冲突保持不可用、归还池槽；释放对手锁后维护循环自行恢复 |
| `acquire_sql_error` | exact-SQL hook 先获真锁，再在同一游标执行真实 `SELECT 1 / 0` | SQLSTATE `22012`、状态不发布、没有泄漏池槽/锁、物理会话废弃、无需外部清理即可再获取；门面保留至采证后，避免 GC 遮蔽泄漏 |
| `heartbeat_sql_error` | 仅旧 backend 的 `SELECT 1` 注入真实 `22012` | readiness、准入和在途控制降级，废弃旧物理会话，同一 runtime 新 owner 恢复 |
| `heartbeat_disconnect` | 专用 blocker 真实排队、定向 `pg_terminate_backend` 实际 owner | 观察降级窗口；释放 blocker 后，新 PID 且同一 runtime 恢复 |
| `release_sql_error` | unlock 处运行实际 `SELECT 1 / 0`；故障时没有先解锁 | 关闭不抛出、未就绪、关闭步骤继续、物理会话和锁实际消失、日志仅记录事件键 |
| `release_unconfirmed` | hook 先执行真实 unlock，再调用同一真实 unlock 得到 false | 不能误判确认；仍弃用物理会话并记录警告 |
| `cancel_startup` / `cancel_shutdown` | 线程事件阻住真实获取/心跳 SQL 的入口；两次取消，随后执行真实 SQL | 等待解除门闩、SQL 完成在解锁之前、取消向调用方传播、物理连接和锁实际释放 |

`start` / `maintain` / `acquire_owner` / `require_owner` / `close` 是源码原方法；实例通过 `__new__` 注入最小状态，Redis、publisher、HITL、策略、Goal、恢复回调、Run control 用明确的本地占位记录。没有启动 API、Redis、消费者、模型或 Scheduler，**不覆盖 HTTP readiness、Run 领取/完成、模型、租约或真实恢复数据库写入**。`ready` 为 runtime 内部状态，`recovery_stub` 只证明被调用。AC-02 的真实 HTTP Run 需要独立验收。

`trials` 保留每场景每次 check、时间线、状态、PID、SQLSTATE 和失败项；独立观察会话查询 PostgreSQL，观测完成后 fixture 只终止本次唯一 `application_name` 且位于当前测试库的连接，事后清理结果不作为产品清理证据。

`summary` Win/Loss 以同判据通过率为准；`convergence` 统计检出与恢复次数及成功样本的中位耗时。故障运行时间包含故障注入等待和有界轮询（3 秒、15 ms 间隔；物理关闭检查上限 350 ms；取消插入固定 40 ms 间隔），不包含 fixture 的强制清理，也不代表生产 SLA。`warnings` 是运行时阶段日志数；`errors` 分开列出 DBAPI 边界错误与传播给调用者的错误，`error_count` 为这些事件总数，**同一注入的 SQL 错误可产生一条 `db:*` 和一条 `raised:*`**，正常预期注入数不等于失败数。基线有意允许失败，可比较不达标断言、超时恢复和泄漏 backend/锁证据，不用总错误数替代行为判定。
