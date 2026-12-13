# 作业二 · 第 23 课适配与验收索引

本页是课程候选的验收入口。**测试对象为 `fd72ba7b81897e521529a3b7c4fd7555fc892d89`，不是第 31 课版本。** 原技术方案与两份旧评审作为历史工程材料保留；其中 `33c6807`、`315fe5d` 和 833 项 Agent 回归的结果均不计入本页。

## 版本与适配边界

- [指定课程基线 `98bda8b`](https://github.com/gonggang1983/compassLocal/commit/98bda8b366dcb99a4c3b11445e6615674d2ded0d)（`lesson-23-checkpoint-20261122`）是[候选 `fd72ba7`](https://github.com/gonggang1983/compassLocal/commit/fd72ba7b81897e521529a3b7c4fd7555fc892d89)的直接父提交。[固定比较](https://github.com/gonggang1983/compassLocal/compare/98bda8b366dcb99a4c3b11445e6615674d2ded0d...fd72ba7b81897e521529a3b7c4fd7555fc892d89)含一个生产文件、六个测试或夹具文件。
- 第 23 课已有持久队列、跨副本领取、Scheduler 和 PostgreSQL advisory lock：保留原锁键、租约 fencing、授权、API 和迁移版本；未移植后续课程的 Goal ticker、ContextOps、动态资产路径或新版 publisher 收尾。真实 E2E 使用 PromptOps 初始化、授权替身和匹配旧交付协议的受控执行器，均限测试环境。
- [第 23 课代码评审](https://github.com/gonggang1983/compassLocal/blob/assignment-2-feature-964-lesson23/assignment-2/feature-964/lesson23-verification/CODE_REVIEW.md)、[固定候选门禁日志与退出码](https://github.com/gonggang1983/compassLocal/tree/c4a7ec9f6435cceccc9336b5a602b3ffd8e7ed7f/assignment-2/feature-964/lesson23-verification/logs)、[Workflow 两版失败对照](https://github.com/gonggang1983/compassLocal/tree/assignment-2-feature-964-lesson23/assignment-2/feature-964/lesson23-verification/workflow-pair)；[量化评测与可复制复现](https://github.com/gonggang1983/compassLocal/blob/c41e48f4faa0e4e3d30a51c478344a1e943052b4/assignment-2/feature-964/report/REPORT.md)。

## 诊断、验收标准、实现与证据

| 验收 | 基线诊断 | 候选改动 | 同版本证据与判定 |
| --- | --- | --- | --- |
| AC-01：竞争和查询异常回收 | 获取后应用连接池槽被占用；锁 SQL 抛异常时原物理会话可能仍持锁 | [autocommit、保留 DBAPI、detach 后加锁；不确认即不发布 owner](https://github.com/gonggang1983/compassLocal/blob/fd72ba7b81897e521529a3b7c4fd7555fc892d89/apps/agent/src/compass_agent/runtime/durable_service.py#L327-L363) | 争锁 10/10 → 10/10；单槽独立业务查询及加锁 SQL 异常分别 0/10 → 10/10；加锁异常后的重新获取由显式 `start()` 取证，不等同后台自动恢复 |
| AC-02：心跳降级并恢复；取消与停机串行 | 非断连 SQL 错误保留旧 owner；线程 SQL 在取消后仍可能运行 | [撤销准入、通知在途工作、清理旧会话并重试](https://github.com/gonggang1983/compassLocal/blob/fd72ba7b81897e521529a3b7c4fd7555fc892d89/apps/agent/src/compass_agent/runtime/durable_service.py#L460-L497)，以 [shield/drain](https://github.com/gonggang1983/compassLocal/blob/fd72ba7b81897e521529a3b7c4fd7555fc892d89/apps/agent/src/compass_agent/runtime/durable_service.py#L44-L59) 等待同一 SQL 任务退出 | 重复取消两场景均 0/10 → 10/10；HTTP 故障后完成且读回 3/6 → 6/6（计划口径）；真实副本和 Scheduler E2E 另通过 |
| AC-03：解锁异常不跳过关闭 | 解锁异常可越过物理会话清理 | [按原锁模式检查解锁；finally 关闭并以 DBAPI 兜底](https://github.com/gonggang1983/compassLocal/blob/fd72ba7b81897e521529a3b7c4fd7555fc892d89/apps/agent/src/compass_agent/runtime/durable_service.py#L346-L381) | 解锁异常及未确认分别 0/10 → 10/10；显式 PID 断言中的超期 owner 70/70 → 0/70；真实 PG 的共享/独占模式、应用停机继续清理已回归 |

## 固定候选的本轮执行记录

环境：独立 WSL Linux worktree、Python 3.13.16、uv 0.13.0、Node 24.12.0、pnpm 11.3.0、Docker Desktop 29.10.1；使用候选自身 uv/pnpm 锁文件，试验数据库和 Redis 均为一次性隔离容器。

| 命令或入口 | 退出码 | 结果 |
| --- | ---: | --- |
| `uv sync --locked --package compass-agent --group dev`；`pnpm --filter @compass/agent --filter './apps/agent/workflow-runner' install --frozen-lockfile` | 0；0 | 锁定环境搭建成功 |
| Agent `ruff check .`；`ruff format --check .` | 0；0 | lint 与格式通过 |
| Agent `pyright --project ../../pyproject.toml src tests` | 0 | 全量类型通过 |
| Agent 非容器 pytest（使用 `package.json` 的既定排除项） | 1 | **542 通过、8 跳过、9 失败**；失败集中于 Workflow |
| `pytest tests/test_dynamic_workflow.py tests/test_execution_trace.py tests/test_workflow_runner.py`（指定基线，仅复跑失败涉及的三文件） | 1 | **同 9 个用例失败、8 通过**，未改动 Workflow 源码或放宽断言；不把全量候选标作通过，不推断根因 |
| `PYTHONPATH=apps/agent/tests/replica_e2e python -m pytest -q --tb=short apps/agent/tests/replica_e2e/runtime_e2e.py` | 0 | **1 通过**，实际副本接管、同实例恢复与 Scheduler |
| `run-lesson23-gates.sh` 中隔离夹具运行 `test_durable_runtime_faults.py` | 0 | **5 通过**，此前外部评审因缺库配置而受阻的五项本轮均进入用例并通过 |

**课程评审结论：**未发现第 23 课候选的生产变更引入上述 9 个非容器失败；项目全量 pytest 门禁仍是红色。候选 owner 三项 AC 的隔离专项证据成立。归档门闩已区分基线预期超时与候选必须通过，不把候选超时当合格。

## 不做外推

前后 HTTP 每个版本/故障只有一轮，每阶段 3 个串行固定任务；本轮补的是固定候选门禁，不增加并发和生产模型结论，不将回归通过数当量化指标，不计夹具后清理为产品清理。真实模型、多并发容量、线上 SLA 均未评估。
