# Feature 964 代码评审：Agent 运行时所有权稳定性

**最终复核：未发现本需求的合入阻断。** 专项、真实 PostgreSQL/Redis 同实例恢复与连接池验收通过，已发布到本地开发 Agent。Agent 非容器套件 833 通过、8 跳过，Ruff 通过；独立候选快照安装自身锁定环境后，原生 Pyright 入口 0 错误、0 警告。此前 `DatabaseResult` 双导入来自跨工作树复用可编辑安装。详细证据见[实施记录](../IMPLEMENTATION.md)。

## 范围与基线

- Profile：`standard`；需求唯一来源为 [PRD AC-01～03](../spec/PRD.md#4-验收标准)，并核对 [BRIEF](../BRIEF.md)、[技术方案](../design/TECH_DESIGN.md#2-详细设计与评审草图)、[设计评审](design_review.md)与[业务测试计划](../test/TEST_PLAN.md)。采用 Skill 默认报告格式及产物布局。
- 仅审 [durable_service.py](../../../apps/agent/src/compass_agent/runtime/durable_service.py) 工作区变更。HEAD 为 `33c6807385bf050ce2328a9b8e4dfe02e16fa152`，与设计基线相同。定向核对 staged、unstaged 和 untracked：目标文件仅有 unstaged 修改。初审 Git blob 指纹 `322f4871311b45177d6cd13419b5e99598b7e803`，首次复评与取消探针指纹 `fee69bb0a862478f7ceeccb55aa69fdd63e3daf5`，最终复评与物理关闭探针指纹 `cbb3d6925f9186e960c4e8a8eee8c3a929320d4c`。
- 只读追踪 Agent 组合根、HTTP 就绪、发布、队列准入与既有恢复测试；目标差异未触及 API/配置、数据库迁移和既有租约 fencing。

## 已关闭发现

**P1 · 心跳失败应先通知在途 Run 停止，再等待 owner 关闭（AC-02）。** 初版检测心跳失败并撤销门闩后，先等待同步释放，待 `_release_owner()` 返回后才走外层错误处理通知 `controls`。若物理关闭阻塞，已在执行的 Run 无法及时收到停机信号；`store.ready=False` 只能阻止新领取，无法代替对已运行阶段的停止通知。复评版本在[心跳异常分支](../../../apps/agent/src/compass_agent/runtime/durable_service.py#L508-L517)同步撤销三个标志并通知 `controls`，随后才进入受保护的释放与原节拍重试。线程事件探针确认物理关闭解阻前已发出停止信号。本项关闭。

**P1 · 脱池后自动失效会丢底层句柄（AC-01/02/03）。** 首次复评只验证正常 detached close。补查本机 SQLAlchemy 2.0.43：DBAPI 异常若被分类为 disconnect，自动 `invalidate()`；脱池代理已无连接记录，直接清掉 DBAPI 引用且不尝试物理关闭。故障注入保留一个仍可查询的真实 SQLite DBAPI 句柄：QueuePool 脱池路径物理 close 调用 0 次，连接仍可用；独立 NullPool 的未脱池对照调用 1 次，连接关闭。该风险由本次引入的 detach 路径触发，旧方案仅靠 facade close 不足以证明原会话释放。最终[回修](../../../apps/agent/src/compass_agent/runtime/durable_service.py#L367-L428)保留确认脱池的 DBAPI 引用，释放时同时摘取两层对象，并在 facade 已失效、close 抛错或驱动明确 `closed=False` 时直接尝试关闭；锁前配置或 detach 失败不直接关闭可能仍由池持有的引用。回归探针覆盖锁查询、心跳、解锁三处自动失效及驱动关闭异常被 SQLAlchemy 吞掉，均确认直接关闭实际 DBAPI 句柄。本项在已复现边界关闭，锁定版本 PostgreSQL/psycopg 保留为合入门禁。

## 契约核对

| 验收项                               | 实现与证据                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | 判定                                                                                             |
| ------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| AC-01 · 锁竞争及查询异常回收         | [获取路径](../../../apps/agent/src/compass_agent/runtime/durable_service.py#L367-L384)按 connect → AUTOCOMMIT → detach → 匹配模式的锁 SQL 执行；严格判断布尔 `True` 后才登记 owner，配置、detach、查询失败和竞争都尝试 `close()`，原异常继续抛出。QueuePool 探针证明旧版 SQLite 路径 detach 后池槽能再借、DBAPI 对象不复用、detached close 事件触发。                                                                                                                                                                                                                                                                                   | 静态符合；等待专项失败注入及 SQLAlchemy 2.1.4 / psycopg / PostgreSQL 取证。                      |
| AC-02 · 降级、恢复、取消与停机串行   | [启动取消](../../../apps/agent/src/compass_agent/runtime/durable_service.py#L463-L485)在交接 ticker 前负责释放；[取消保护](../../../apps/agent/src/compass_agent/runtime/durable_service.py#L43-L59)持有同一子任务并继续 shield，完成后才传播取消。[维护](../../../apps/agent/src/compass_agent/runtime/durable_service.py#L503-L540)在心跳失败时先撤门闩并停止 controls，清理后重试，在重新获取、依赖探测与恢复/发布后才置 `store.ready`；纯 Redis/策略故障不主动丢弃健康 owner。[停机](../../../apps/agent/src/compass_agent/runtime/durable_service.py#L942-L973)入口撤 ready，维护循环检查停机门闩，等 tickers 退出后才释放 owner。 | 部分探针通过；等待专项的启动获取取消、正常心跳在途停机与退出不复亮测试，以及真实分布式恢复领取。 |
| AC-03 · 解锁结果、安全日志与上层清理 | [释放路径](../../../apps/agent/src/compass_agent/runtime/durable_service.py#L386-L421)一次摘取 owner 与 DBAPI 引用，按共享/独占模式检查 unlock 的布尔结果；应用日志对未确认使用固定原因、对异常只记录类型。无论解锁结果均尝试关闭已脱池句柄。owner 清理失败不会跳过 [lifespan 后续关闭](../../../apps/agent/src/compass_agent/main.py#L173-L185)。                                                                                                                                                                                                                                                                                      | 静态符合；等待两种模式、未确认结果、解锁与关闭异常、后续清理继续和安全日志的专项断言。           |

停机初期保留现有健康 owner，使已受理 Run 可使用 [publisher owner gate](../../../apps/agent/src/compass_agent/runtime/redis_stream.py#L225-L253)完成收尾。新提交、恢复、领取和新的阶段推进各有 `store.ready` 门闩：[提交](../../../apps/agent/src/compass_agent/runtime/store.py#L385-L425)、[恢复](../../../apps/agent/src/compass_agent/runtime/commands.py#L45-L69)、[领取](../../../apps/agent/src/compass_agent/runtime/run_scheduler.py#L245-L249)、[推进](../../../apps/agent/src/compass_agent/runtime/run_scheduler.py#L409-L435)。已越过门闩的事务或阶段可继续完成；静态核对未发现保留健康标志会重新开放新准入。

## 验证状态与合入条件

**已执行（仓库根 `D:\compassLocal`）：**

- `git diff --check HEAD -- apps/agent/src/compass_agent/runtime/durable_service.py`：退出 0。
- 通过标准输入运行 `py -3.12 -B -`，退出 0，无脚本落盘。探针从复评版本 AST 提取 Runtime 方法，使用线程事件阻塞失败心跳后的物理关闭，确认在解除阻塞前已撤 readiness、清理 owner 引用并通知 `shutdown`；两次取消 `close()` 调用方没有跳过收尾，解除阻塞后物理关闭只完成一次，ticker 结束后取消才向外传播。另用 SQLAlchemy **2.0.43** SQLite `QueuePool` 验证 AUTOCOMMIT → detach、池槽可再次借用、DBAPI 对象分离与 detached close 事件。这是兼容性辅助证据，不是锁定版本或 PostgreSQL 验收。

- 第二轮 `py -3.12 -B -` 物理关闭对照与回归探针均退出 0。用 SQLite 驱动子类计数实际 `close()`，通过 SQLAlchemy `do_execute` 与 `handle_error` 注入被认定为 disconnect 的真实 DBAPI 异常，在最终源码中观察锁查询、心跳及解锁三个分支各关闭一次；另注入被池层吞掉的 `dialect.do_close()` 异常，确认 `closed=False` 回退补做一次 raw close，驱动最终关闭。SQLite 包装只负责提供 advisory lock 的布尔替身，不覆盖 PostgreSQL 锁语义。

**待验证（合入前完成）：**

1. 已静态读取新增[所有权专项](../../../apps/agent/tests/test_runtime_owner_lifecycle.py)，当时未跟踪、Git blob 指纹 `93fc94313025823480310431f24060b35fd8c451`。夹具对获取错误、两种解锁模式、非真结果和异常逐条检查调用及脱敏日志，并用线程/异步事件断言心跳撤标、释放、重新获取、启动/停机重复取消及停止后不复亮；心跳专项也断言底层引用失效及 facade 吞掉关闭异常时尝试 DBAPI close。关闭用例要求 `runtime.close()` 在 owner unlock/close 异常时仍返回；其直接调用 Runtime，未执行真实 `lifespan` 下游清理；测试桩的 `physical_close` 也不能证明 PostgreSQL 物理池隔离。专项已执行（见补验）；仍需 Agent 全量 lint/typecheck/test 门禁，并在合入前补证 owner 清理失败时 `lifespan` 后续清理继续。
2. 使用 [锁定版本 SQLAlchemy 2.1.4](../../../uv.lock#L1585-L1591)、psycopg 和隔离 PostgreSQL，核对池槽立即可再借、旧 owner backend PID 不从业务池返回、物理连接关闭后在无其他持有者时独占探针可取锁。仅另一共享连接取得锁不证明旧锁已释放。还需检查完整日志：应用的 owner warning 为固定摘要，但本机 SQLAlchemy 2.0.43 在吞掉驱动 close 异常时自行输出带原始错误的 traceback。若锁定版本/部署日志也输出此内容，应在合入前配置限定范围的脱敏或关闭日志来源，不能以只断言应用 logger 通过替代 FR-03。
3. 按 [TC-01](../test/TEST_PLAN.md#tc-01同一-agent-的-owner-会话失效后重新就绪并处理新-run)用真实 PostgreSQL/Redis 验证 `distributed=True` 同一 Agent 实例 `/readyz` 200 → 503 → 200，再从原有 HTTP 入口提交新 Run，确认实际领取、既有终态及消息读回。[既有故障集成](../../../apps/agent/tests/test_durable_runtime_faults.py#L70-L156)覆盖替代 owner 和 Run 恢复为 paused，不覆盖该业务链路。

评审后补验：CPython 3.13.16 下所有权专项 21 例通过；同实例 E2E 成功收集、未执行。四个改动文件的 Ruff lint、规范化 LF 格式及目标 Linux/Python 3.13 的 Pyright 检查通过。SQLAlchemy 2.1.4 的 SQLite QueuePool 探针复现了 detach 后 invalidate 未直接关闭底层句柄。实际 FastAPI lifespan 的注入回归也已通过（owner 解锁失败后 registry、model tasks 和 observer 继续关闭）；仍欠正式 Agent 全量门禁和真实 PostgreSQL/Redis E2E，详见[实施记录](../IMPLEMENTATION.md)。

**优先下一步：** “请对 Feature 964 最新工作区先执行所有权专项和 Agent 门禁，再在隔离 PostgreSQL/Redis 环境补验锁定版本池隔离与 TC-01。把结果和对应代码指纹交回代码评审，确认合入条件。”
