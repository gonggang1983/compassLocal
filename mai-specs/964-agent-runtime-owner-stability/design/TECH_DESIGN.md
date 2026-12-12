# Compass Agent 运行时所有权稳定性技术方案

> Feature [964](../BRIEF.md) · 有效来源 [PRD：AC-01～03](../spec/PRD.md) · Profile `standard` · [标准模板](../../_templates/TECH_DESIGN.tmpl.md) · 基线 `33c6807385bf050ce2328a9b8e4dfe02e16fa152`

## 1. 方案概述

仅改 Agent `DurableRuntime` 的所有权连接生命周期。继续复用 PostgreSQL 会话级 advisory lock，共享模式和独占模式使用当前锁键；继续由现有 `maintain()` 完成依赖重试、检查点恢复和重新就绪，不新增监控服务、任务状态、超时配置或重放。数据库归属、结构和迁移不变。本次不改变 Readiness 的 HTTP 响应、任务调度与 Run fencing。

## 2. 详细设计与评审草图

[当前实现](../../../apps/agent/src/compass_agent/runtime/durable_service.py)有三个风险点：`acquire_owner()` 在 connect 成功但后续执行异常时缺回收；失败心跳只在 driver 已标记失效时触发回收；`close()` 先取消维护任务再释放锁，但 `asyncio.to_thread()` 的取消不会停止底层同步调用。同时，解锁异常会跳过 `close()`。

先配置 autocommit，再从 SQLAlchemy 池 detach 所有权连接，成功后才执行锁 SQL。SQLAlchemy 2.0.43 的 QueuePool 探针确认，`execution_options()` 需要仍关联的池记录来注册隔离级别重置回调；先 detach 必然报错。成功 detach 立即返还池槽；锁状态未知的会话不会回到业务池。复查探针也确认：SQLAlchemy 2.0.43 对 detached 连接执行 `invalidate()` 时可丢掉 DBAPI 引用而不物理关闭。因此 detach 前保留同一 DBAPI 引用，成功 detach 后才承担直接关闭责任；先尝试关闭门面，若门面原已失效、关闭抛异常或 psycopg 明确报告 `closed=False`，再直接关闭仍持有的 DBAPI。正常关闭成功时不重复关闭。配置或 detach 失败时尚未运行锁 SQL，只关闭已取得的句柄。仅在锁明确取得后设置 `self.owner`。锁竞争沿用 `ModelError`；获取失败、心跳丢失均关闭物理会话。正常停机按当前模式尝试解锁，不论结果均关闭物理会话。记录阶段、异常类型或固定提示；每次释放只摘取一次 owner，连接清理异常不覆盖已有业务失败。专用连接需要一个数据库会话，数量仍为每 Agent 副本最多一个；池配额不再包含它。

以下为评审用伪代码，尚未作为运行证据：

```python
# acquire_owner: obtain -> configure -> detach -> acquire -> publish，失败按原错误退出
connection = engine.connect()
detached_dbapi = None
try:
    connection.execution_options(isolation_level="AUTOCOMMIT")
    dbapi = connection.connection.dbapi_connection
    connection.detach()
    detached_dbapi = dbapi
    if connection.scalar(lock_sql_for_current_mode) is not True:
        raise ModelError("runtime_owner_unavailable", 503)
except Exception:
    close_connection(connection, detached_dbapi)  # 不覆盖原错误
    raise
self.owner, self._owner_dbapi = connection, detached_dbapi

# maintain: 单独识别 owner 心跳失败，Redis / policy 故障不主动交还健康的 owner
try:
    await owner_io(owner.execute, health_sql)  # 等待同步调用真正退出
except Exception:
    self.owner_healthy = self.store.ready = self.recovered = False
    for control in self.controls.values():
        control.request_stop("shutdown")
    await owner_io(release_owner, discard=True)
    raise

# 多次取消只作用于外层等待，不能穿透到 owner DB 线程或停机任务
inner = asyncio.ensure_future(operation)
cancelled = False
while not inner.done():
    try:
        await asyncio.shield(inner)
    except asyncio.CancelledError:
        cancelled = True
    except Exception:
        break
if cancelled:
    # inner 已完成，读取已完成任务结果以回收异常，再传播取消
    if not inner.cancelled():
        inner.exception()
    raise asyncio.CancelledError
return inner.result()

# start 在所持资源交给 ticker 前收到取消：等 acquire 退出，经同一 guard 释放 owner，再重抛。
# close 入口设置 stop_consumers 并撤销 readiness，阻止新准入/领取。
# 保留已受理任务的 publisher 收尾窗口；maintain 不得重新发布 ready。
# 以整个 cleanup 为受保护操作，等待 consumer 停止与维护任务 drain。
# cleanup 的 finally 释放 owner，防止前序组件关闭失败跳过它；只在维护已退出后调用。
# release_owner：先摘除句柄，可用时尝试对应 unlock，finally 关闭已 detach 的连接。
```

关键不变量：一条连接不会同时被维护线程和停机路径操作；所有权 SQL 永远不在仍关联业务池的连接上执行；心跳失败后不允许旧 owner 继续授权。`owner_io` 仅保护所有权连接的同步调用，不将取消屏蔽到其他维保/运行路径。它不缩短 PostgreSQL 调用时间：底层调用未返回时停机会等待，保留既有驱动行为；以强行并发 close 换取短停机会破坏连接安全。清理连接出错仅记安全摘要；若 SQLAlchemy 自己无法销毁/归还连接，仍需维护者观测日志处理。数据库等待耗时与 driver 行为留给真实环境验证。

## 3. 实施与验证

| 任务                                           | 文件                                                      | 验收                                                                             |
| ---------------------------------------------- | --------------------------------------------------------- | -------------------------------------------------------------------------------- |
| T1 回收获取失败和不确定解锁的连接              | `runtime/durable_service.py`                              | AC-01、AC-03：检查真实 SQLAlchemy 连接 API 行为与故障注入顺序。                  |
| T2 串行化所有权 SQL 与停机，心跳失败后重新获取 | 同上                                                      | AC-02：锁等待用线程事件控制，验证先 drain 后 close；故障后 readiness 恢复。      |
| T3 运行回归与业务验收                          | `tests/test_runtime_owner_lifecycle.py`；复用现有集成环境 | 相关测试及 Agent 门禁；隔离真实 PostgreSQL/Redis 验证 readiness 与任务实际领取。 |

可按现有 Agent 进程替换流程发布，无数据迁移。需要回滚时使用上一个 Agent 构建；无需改写已持久化 Run，继续沿用原有运行恢复策略。
