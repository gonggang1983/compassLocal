# 业务测试计划：Compass Agent 运行时所有权稳定性

[返回需求简报](../BRIEF.md)

> Feature 964 · Profile `standard` · [测试计划模板](../../_templates/TEST_PLAN.tmpl.md) · 有效需求与 AC：[PRD §4](../spec/PRD.md#4-验收标准) · 实施依据：[技术方案](../design/TECH_DESIGN.md)。本文定义验收用例；执行证据见[实施记录](../IMPLEMENTATION.md)。

## 范围与依据

重点验证同一 Agent 实例失去 PostgreSQL owner 后先降级、再重新就绪，并在真实 PostgreSQL/Redis 上经既有入口领取、执行并交付恢复后新提交的 Run。保留共享/独占锁、权限、租约 fencing、Run 状态与结果契约。无公开 API、UI、配置、数据库结构或迁移变化；只为验收初始化**现有 schema**。不覆盖全库切换、在途 Run 重放策略扩展或恢复 SLA。

## 已有测试覆盖

| 需求 / 业务行为                                   | 已有测试或入口                                                                                                                                                                                                                                      | 覆盖范围与仍需补验的部分                                                                                                                                                                                                                                           |
| ------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| AC-01、AC-03；AC-02 的心跳释放和在途 SQL 停机串行 | [所有权连接专项](../../../apps/agent/tests/test_runtime_owner_lifecycle.py)。开发检查入口： `uv run --locked pytest -q apps/agent/tests/test_runtime_owner_lifecycle.py` 和 `pnpm lint -F agent`、`pnpm typecheck -F agent`、`pnpm test -F agent`。 | 引用开发结果，不另写业务用例。补测锁竞争/查询异常的回收、两锁模式的关闭及异常/未确认解锁时的废弃与后续清理、安全日志，以及心跳失败后清除旧 owner 与在途 SQL 先结束后解锁/关闭。单元证据不代替真实服务验收。                                                        |
| AC-02 的真实依赖故障回归                          | [test_durable_runtime_faults.py](../../../apps/agent/tests/test_durable_runtime_faults.py#L70)，已纳入 [Agent `test:integration`](../../../apps/agent/package.json#L17)。                                                                           | 真实 PostgreSQL owner 会话终止、Redis AOF/拒写和 replacement runtime 恢复；检查 Runtime 内部 readiness，使用内部 store 提交。未覆盖对同一存活 HTTP 实例观察降级与恢复后新 Run 实际领取。                                                                           |
| AC-02 的真实任务领取与结果交付回归                | [副本与 Scheduler E2E](../../../apps/agent/tests/replica_e2e/runtime_e2e.py#L161)；[CI 独立入口](../../../.github/workflows/compass.yml#L53)。                                                                                                      | 自建隔离真实 PostgreSQL/Redis，复用正式 HTTP 路由和消费者，受控替身仅用于上游/执行内容；已有领取、跨副本接管、`completed/done` 和消息回读证据采集。本次新增 `assert_same_instance_owner_recovery` 覆盖同实例故障与恢复领取，保留既有跨副本接管测试；仍待真实运行。 |

以上为代码入口核对，尚无本次版本的通过证据。[常规 smoke](../../../scripts/smoke.mjs#L46) 检查健康、就绪和演示样本，不领取 Run。

## 待验业务用例

### TC-01：同一 Agent 的 owner 会话失效后重新就绪并处理新 Run

- 关联需求：[AC-02](../spec/PRD.md#4-验收标准) 的真实 PostgreSQL/Redis 验收；在途 SQL 与停机顺序引用开发测试。
- 前提与数据：隔离 PostgreSQL 17 和真实 Redis；目标版本的 Agent schema 已供应并迁移；直接访问单个启用了持久队列消费者的 Agent 实例，避开负载均衡与自动重启，其他消费者不接入该测试库。使用测试服务令牌、已有租户/工作区上下文、有效授权回查和固定可完成的任务。可复用 [E2E 环境](../../../apps/agent/tests/replica_e2e/runtime_e2e_env.py)与[受控测试宿主](../../../apps/agent/tests/replica_e2e/runtime_e2e_host.py)，保留真实 owner、队列、HTTP、消费者、Redis 投影与结果回读；复用其 `lesson20-ci:hold` 夹具时，预期业务结果为「验收汇总金额 380 分。」。
- 操作步骤：
  1. 访问同一实例的 `GET /healthz` 与 `GET /readyz`，确认均为 200，记录 Agent 进程 PID 和 PostgreSQL 所有权会话 PID。按当前 [owner 锁键](../../../apps/agent/src/compass_agent/runtime/deployment.py#L13)用 `pg_locks` 定向识别，确认测试库和测试实例；同时确认 PostgreSQL 普通查询与 Redis 可用。
  2. 在该**隔离 PG** 中只终止目标 owner backend。为避免漏掉瞬时降级，可用另一测试管理会话预先排队申请同一键的独占 advisory lock（核对确已排队），使新 owner 暂时无法取得锁；确认旧会话消失且阻断会话已取得锁。轮询直连接口，保存 `/readyz` 503、`/healthz` 200 和 PG/Redis 继续可用的证据。若未观察到窗口，重做定向故障注入；只见恢复后的 200 不能确认降级。
  3. 显式释放阻断锁，保留同一 Agent 进程；观察 `/readyz` 自动恢复为 200，并核对新 PostgreSQL 会话重新持有 owner 锁，无需重启或人工改队列状态。
  4. 用新的 `requestId` 调用 `POST /v1/analysis/sessions/submit`，保存 202 回执的 `runId`、`sessionId`。按该 `runId` 只读关联 `agent_run` 与 `agent_run_job`：查 `claim_count`、执行者标识与任务状态；若采用上述 hold 夹具，先取到 `running/leased` 和目标进程执行记录，再用夹具原有释放机制放行。核对达到 `completed/done`，并通过 `GET /v1/analysis/sessions/{session_id}/messages` 读回同一会话的已完成回答；可用 `GET /v1/analysis/runs/{run_id}/events` 补留结果投影证据。可复用 [E2E 客户端的提交、查询与回读方式](../../../apps/agent/tests/replica_e2e/runtime_e2e.py#L26)。
- 预期结果：同一存活实例呈现 `/readyz` 200 → 503 → 200，`/healthz` 保持 200，旧 owner 被弃用并由新会话接续；恢复后的新 Run 被目标消费者实际领取（`claim_count >= 1` 且有运行/租约或同一进程执行记录），达到 `completed/done` 并读回约定结果。仅 HTTP 202、端口存活、终态字段或 smoke 通过不足以证明整条链路。记录轮询上限和实际耗时用于复核，不将它们作为新增 SLA；未观察到必要证据时不判通过。
- 验证方式与证据：主 Agent 在隔离环境执行；保存时间、版本/未提交变更、实际命令与退出结果、实例 PID、脱敏的 owner 会话与锁时间线、探针状态码、Run 领取与终态查询、消息结果。避免记录 DSN 凭据、令牌、加密材料、原始异常内容和非测试数据。
- 清理：无论结果均释放故障注入会话与锁，关闭测试进程，仅清理本次创建的隔离容器/测试库与夹具运行数据；保留脱敏证据，不触碰共享数据库、Redis 或项目数据卷。

## 待确认与补齐事项

- **当前宿主阻塞**：当前未发现 Docker CLI 或根 `.env`，未安装可用 WSL 环境；已在项目 `work/` 下引导隔离的 uv 与 Python 3.13 供开发检查，不提供真实 PostgreSQL/Redis 验收环境。优先切换到具备 [Node 24、pnpm 11.3、uv 0.13.0、Python 3.13 与 Docker](../../../README.md#本地启动) 的隔离 Linux/WSL2 环境或受控 CI；本计划不安装依赖或启动服务。
- **优先复用独立 CI 入口作回归与环境预检**：在仓库根、已准备锁定依赖的环境运行 `PYTHONPATH=apps/agent/tests/replica_e2e uv run --locked pytest -q apps/agent/tests/replica_e2e/runtime_e2e.py`（POSIX shell）。夹具调用 Docker 创建隔离 PG/Redis，自置临时凭据、运行密钥及授权替身，并调用供应/迁移入口，不要求根 `.env`。本迭代已将 TC-01 自动化加入该入口（`assert_same_instance_owner_recovery`）；当前没有真实运行结果。
- **运行已登记的故障专项或本地环境时**：故障专项可用 `uv run --locked pytest -q apps/agent/tests/test_durable_runtime_faults.py -k owner_connection_loss`，需 `AGENT_TEST_ADMIN_URL`、`AGENT_TEST_DATABASE_URL`、`AGENT_TEST_MIGRATION_DATABASE_URL`（后两者同名、以 `compass_agent_test_` 开头的库目标），还需 Docker 建隔离 Redis。若走根开发入口，私下从 [环境模板](../../../.env.example) 注入测试配置；`pnpm db:up` 只启 PostgreSQL，Redis 必须另备隔离实例，并提供 `COMPASS_REDIS_URL`、相应密码、`COMPASS_RUNTIME_STATE_KEY`、服务令牌、授权回查及模型配置所需项。按 [Agent 数据库说明](../../../apps/agent/db/main/README.md) 用 `pnpm db:provision -F agent`、`pnpm db:migrate -F agent` 准备现有 schema，再由 `pnpm dev -F agent` 或上述测试宿主运行。避免使用共享环境做故障注入。
