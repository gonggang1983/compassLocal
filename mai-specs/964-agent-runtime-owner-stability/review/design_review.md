# Feature 964 技术方案评审

**复评结论：有条件通过，可进入实施。** 修订稿关闭了原稿的两项设计阻断：重复取消不再穿透到收尾任务，正在使用 advisory lock 的物理会话与业务池隔离。合入前由 Feature 负责人核对锁定版本的池行为、可判定的解锁结果、停机期间不重新发布就绪，以及生产式恢复领取证据；本报告不视为实现验收。

- 评审对象：[技术方案 §1–3](../design/TECH_DESIGN.md)、[PRD AC-01～03](../spec/PRD.md#4-验收标准)、[BRIEF](../BRIEF.md)。Profile：`standard`；评审按 Skill 默认布局和格式输出。代码基线：`33c6807385bf050ce2328a9b8e4dfe02e16fa152`，与原稿声明一致。
- 证据范围：静态检查 Agent 所有权、生命周期、就绪、消费与既有集成用例。未运行 Agent、故障注入或 PostgreSQL/Redis 验收；下文测试均为待办。

## 修订复核

- **原 P0（取消）已关闭于设计层。** [修订草图](../design/TECH_DESIGN.md#2-详细设计与评审草图) 持有一个底层任务、每次取消后继续 shield 同一个任务，待收尾后再传播取消；覆盖了 `start` 在 ticker 接管前退出、维护 SQL drain 与整个停机 cleanup 被外层取消。`gather` 确认 ticker 结束之后才进入 owner 释放区，前序清理异常也不会跳过 owner 释放。实施时以停机入口置位的标志防止维护路径在让出事件循环后重新设置 `store.ready`，保留在途 Run 的既有收尾；无须为 FastAPI 当前串行调用额外设计通用并发 `start`/`close` API。
- **原 P0（池隔离）已关闭于设计层。** 修订采用 `connect → AUTOCOMMIT → detach → 锁 SQL`。设置 AUTOCOMMIT 和 detach 失败均发生在加锁之前；仅在 detach 成功后执行锁 SQL。修订稿引用 SQLAlchemy 2.0.43 QueuePool 探针，先 detach 再配置隔离级别会因失去池记录而报错，故以修订顺序为准。仓库锁定 SQLAlchemy **2.1.4**；2.0.43 探针不替代锁定版本的 SQLAlchemy/psycopg/真实 PostgreSQL 验证。修订 PRD 明确了池隔离与物理关闭。实施应显式核对 `scalar(unlock_sql) is True`，为非真结果记录固定原因，并独立尝试物理 close。
- **合入条件（负责人：Feature 964 负责人）**：以本文测试场景验证重复取消、退出不复亮、真实池行为，以及 `distributed=True` 的 Run 提交→领取→终态。条件未验证前不得把设计复评记作 AC 通过。

## 原评审发现与验证依据

### P0 · 取消必须保留任务与连接的收尾责任（AC-02）

**证据与后果：** [技术方案 §2](../design/TECH_DESIGN.md#2-详细设计与评审草图) 只说明首次取消后继续等待。在二次 `cancel()` 时，直接等待同一个子任务仍可取消其 asyncio 包装而不停止 DB 线程。若取消传到停机调用者，普通 `gather` 也可能提前退出。[`DurableRuntime.start()`](../../../apps/agent/src/compass_agent/runtime/durable_service.py#L389-L411) 在后台获取后还有多个 `await`，均在维护 ticker 创建前；[应用生命周期](../../../apps/agent/src/compass_agent/main.py#L60-L79) 调用 `start()` 时尚未进入含 `close()` 的 [退出 `finally`](../../../apps/agent/src/compass_agent/main.py#L164-L185)。启动取消与获取成功并发时，即使等线程完成，也必须有人处理刚取得的连接，否则会话锁遗留；停机时如果等待提前退出，则可能与解锁/关闭并发或遗留句柄。

**最小修正：** 保留同一个底层任务及其结果；每次外层取消后都以 shield 继续等待，直到该操作真实停止并处理其结果，再传播取消。覆盖启动 acquire、维护 acquire/心跳/丢弃、停机释放；启动阶段在未移交给维护任务前收到取消，必须释放已取得或刚取得的 owner。停机应有唯一收尾路径，保证调用者取消也不会中断 owner 的 drain 与释放；若同时有普通异常，明确原始失败与取消的优先级，回收错误仅记安全摘要。限定保证为进程内正常 asyncio 取消，不承诺线程永久阻塞或进程硬退出下的有界停机。用线程事件分别卡住启动 acquire 和维护心跳，重复取消并检查 DB 操作退出之前无 unlock/close、之后只释放一次；覆盖启动取得锁后、ticker 建立之前取消。

### P0 · 不确定持锁的物理会话必须与业务池隔离（AC-01、AC-03）

**证据与后果：** [技术方案 §2](../design/TECH_DESIGN.md#2-详细设计与评审草图) 计划 `invalidate + finally close`，同时允许 invalidate 失败后仍继续关闭；未区分失败发生时池是否已摘除该 DBAPI 连接。[生产 Engine](../../../apps/agent/src/compass_agent/database.py#L29-L38) 与业务会话共用池，且 [应用组合根](../../../apps/agent/src/compass_agent/main.py#L69-L74) 将它传给 Runtime。常规连接关闭和 pool reset 不能证明 PostgreSQL 会话级 advisory lock 已释放；例如锁 SQL 已执行但结果丢失，或 unlock 回 `False`/异常时，若 invalidate 在摘除前抛错，普通 close 无法保证该物理会话不被复用。生产锁为共享模式，单凭另一共享 owner 能成功获取也不能证明旧锁已释放。

**最小修正与拟修订评估：** 先 `connect()`、配置 AUTOCOMMIT、成功 `detach()` 后才执行锁 SQL；配置需先于 detach，依据见上面的修订复核。[SQLAlchemy 2.1 Connection.detach](https://docs.sqlalchemy.org/en/21/core/connections.html#sqlalchemy.engine.Connection.detach) 定义 detached 会话在 close 时物理关闭、不回业务池；仓库锁定版本为 [2.1.4](../../../uv.lock#L1585-L1591)，具体行为须实测。detach 失败不得执行任何锁 SQL，仍回收尚未用于加锁的句柄。竞争 `False` 时归还池槽并关闭 detached 会话；未确认结果亦物理关闭。正常停机读取匹配模式的 unlock **布尔结果**（`scalar`，不能只看 `execute` 没抛错），`False`/非布尔/异常分别记录安全摘要，始终尝试物理 close；若该步骤也失败，不掩盖原异常、不允许业务池复用，并继续上层正常清理。测试须证明 pool slot 可再借、旧 backend PID 不从原池借出，且隔离 key 在无其他 holder 时可被独占探针获取；用异常和非真结果覆盖不确定路径，可控夹具分别覆盖共享和独占模式。方案须明确 PRD 中“归还”是归还池槽，不要求将 owner 物理会话放回池。

### P1 · 明确恢复发布顺序，验证生产式实际领取（AC-02）

**证据与后果：** [`require_owner()`](../../../apps/agent/src/compass_agent/runtime/durable_service.py#L343-L345) 与 [`/readyz`](../../../apps/agent/src/compass_agent/main.py#L224-L229) 使用不同门闩；[`run_slot`](../../../apps/agent/src/compass_agent/runtime/run_consumer.py#L15-L25) 只在 `store.ready` 后开始领取，[既有 `maintain()`](../../../apps/agent/src/compass_agent/runtime/durable_service.py#L425-L459) 在置 ready 前验证依赖、执行恢复并发布。原伪代码的心跳失败撤标方向正确；需要明确不能使用已失效句柄重连后继续发 `SELECT 1`，因为新 backend 会话未持锁，也不能因刚取到新锁就对外 ready。当前 [故障集成](../../../apps/agent/tests/test_durable_runtime_faults.py#L70-L156) 使用默认非分布式实例，证明了替换 owner 与既有 Run 转为 paused，未证明生产式消费者在故障恢复后领取新 Run 并达到终态。

**动作：** 心跳失败后在任何下一个 await 前撤 `store.ready`、`owner_healthy` 与 `recovered`，请求既有 controls 停止，摘除并弃用旧句柄。复用现有顺序：新锁确认、Redis/策略检查、恢复/发布结束再置 `store.ready`，保留内部恢复所需的 owner gate 顺序；保留健康 owner 遇到纯 Redis/策略故障时的锁。停机进入后应防止维护循环重新发布就绪。验收使用 `distributed=True`、真实 PostgreSQL/Redis 和消费者，观察 readiness 降级，再恢复同一实例；经既有 Run 提交入口提交，核对领取凭据/执行 epoch 和既有终态，不能只看 readiness 或提交回执。保留现有替换 owner 测试作回归，不变更租约或重放策略。

## 实施边界与下一步

- 保留既有 advisory lock 模式和锁键、Run fencing、数据库结构/API、重试节奏和发布回滚方式；不新增锁服务、迁移、恢复 SLA 或数据库故障切换机制。
- 优先按复评条件实施并取证。可直接发送：**“请按修订后的 Feature 964 技术方案实施，并提供重复取消、停机不会重新就绪、锁定版本真实池隔离和分布式 Run 恢复领取的证据，再发起代码评审。”**
