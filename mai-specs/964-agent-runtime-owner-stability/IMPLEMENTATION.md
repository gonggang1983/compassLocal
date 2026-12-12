# Feature 964 实施与验证

[返回简报](BRIEF.md) · 有效验收：[PRD](spec/PRD.md) · [测试计划（TC-01）](test/TEST_PLAN.md)

## 实现

- T1/T2：[所有权连接生命周期](../../apps/agent/src/compass_agent/runtime/durable_service.py)。锁 SQL 只在成功与池分离后执行；保留 DBAPI 引用，以便门面失效或物理连接仍打开时兜底关闭。心跳失败先撤销 readiness 并通知既有运行控制，再释放旧 owner；复用原维护循环重试。启动与停机处理重复取消，等待在途所有权操作结束后才清理连接。停机先关闭新准入，保留既有任务收尾窗口。
- T3：[生命周期故障注入](../../apps/agent/tests/test_runtime_owner_lifecycle.py)、[真实 PostgreSQL 池隔离与锁释放用例](../../apps/agent/tests/test_durable_runtime_faults.py)、[同一实例恢复并领取新 Run 的 E2E](../../apps/agent/tests/replica_e2e/runtime_e2e.py)。无外部契约、配置、数据结构、依赖文件或部署变更。

## 历史验证过程（当时状态）

- `git diff --check`、功能路径校验、Python 语法检查通过。用 SQLAlchemy 2.0.43/SQLite QueuePool 探针实测配置/分离顺序及 detached 自动失效的回收边界；Python 3.13.16 与锁定 SQLAlchemy 2.1.4 的 SQLite 探针再确认分离后 checked-out 为 0、另一连接物理对象不同，以及 invalidate 后原底层句柄还需关闭。SQLite 结果不代替 PostgreSQL 证据。
- 所有权专项：在 CPython 3.13.16 上使用已缓存的锁定 Python 依赖执行 `python -m pytest -p no:cacheprovider -q apps/agent/tests/test_runtime_owner_lifecycle.py`，最终复跑 21 例通过（5.41 秒）；副本 E2E 入口收集 1 例通过，未执行该用例。原生 Windows 默认 GBK 导致项目 UTF-8 资源在收集阶段解码失败；使用 `PYTHONUTF8=1` 后通过，未改项目配置或断言。
- Agent 根级 `pnpm run lint -F agent`、`pnpm run typecheck -F agent`、`pnpm run test -F agent` 每项退出 1；未进入 Agent 检查，分别在依赖下载超时或 Windows `ERR_PNPM_SYMLINK_FAILED` 时结束。用锁定 Ruff 0.17.0 检查四个改动文件通过；按 Git 提交的 LF 规范化后，四个文件与 Ruff 输出一致，Windows 原始 CRLF 检出使全应用 format check 报 487 文件需重排，未批量转换。用锁定 Pyright 1.1.414、Linux/Python 3.13 目标与隔离缓存依赖检查四个改动文件，0 错误。缓存环境下补跑 Agent 非容器套件在收集阶段因缺 `litellm`、`pywintypes` 退出 2；完整 uv 依赖同步尚未完成，停止了该下载。
- 真实 PostgreSQL/Redis 验收未执行：本机无 Docker CLI 或隔离业务验收环境。待在支持项目锁定工具链的隔离 CI/Linux 环境，运行 PostgreSQL 池与会话锁用例及 TC-01，保存同实例 `readyz` 的 `200 → 503 → 200`、真实领取、终态及会话消息证据。检查 SQLAlchemy 原生池日志配置；应用新增日志只包含阶段/异常类型，第三方可能记录诊断详情。
- 项目离线 HTML 阅读器依赖本机未安装的 `my-design-to-html` 旧渲染器；其入口导入失败。本次保留 Markdown，未用不符合 Compass 离线规范的外链版本替代。
- 续轮补充 [FastAPI lifespan 关闭回归](../../apps/agent/tests/test_api.py)：注入 owner 解锁异常，沿真实应用生命周期断言 registry、model tasks 和 observer 关闭均继续；不访问实际数据库、Redis 或模型。定向 Ruff/Pyright 和 LF 格式通过。重新同步锁定依赖时 `litellm-core` 解包停滞，改为独立下载 Windows wheel、核对 `uv.lock` 的 SHA-256 并解包至隔离目录；使用这一已校验依赖与完整缓存执行 `python -m pytest -p no:cacheprovider -q apps/agent/tests/test_api.py -k lifespan_continues_shutdown`，1 通过、19 未选中。
- 补验内核回归：所有权专项与现有 `test_runtime.py` 联合运行，36 通过、2 失败。失败均发生在未改动的 LLM 内核测试：模型能力测试缺 `litellm`；流式背压用例在本机返回 `failed` 而非 `incomplete`，单独复跑同样失败。核对 LLM 源码及该测试相对基线无修改；归因未进一步确认，未修改断言。
- 已校验模型依赖后，Agent 非容器全量可收集并执行；第一次缓存运行未启用 AnyIO 插件，结果不作为门禁。第二次显式启用 AnyIO，使用项目内专用 pytest 临时目录，仍有断言与夹具失败，且 pytest 在会话退出清理临时目录时触发 `WinError 5`，未取得完整结果；全量门禁仍需在受支持的 Linux/CI 运行。

## 2026-12-12 本地发布与真实环境验收

- WSL Ubuntu 24.04、现有 Docker Desktop 29.10.1：专项与 FastAPI 停机回归合计 22 项通过。真实 PostgreSQL 17/Redis 8 隔离 E2E（TC-01、跨副本接管及 Scheduler 交付）1 项通过（93.84 秒）。TC-01 故障后同一测试 Agent PID `24587` 保持在线，`/readyz` `200 → 503 → 200`，随后 Run `bf134ac3-ebb6-4ee5-bc81-47ec40bd92dc` 被实际领取、达到 `completed/done`，读回固定验收回答「验收汇总金额 380 分。」。故障只注入测试库。验收夹具补齐现有授权响应与初始 PromptOps 发布，使用与确定性替身一致的交付协议，且子进程显式加载候选源码；此前载入旧 WSL 副本的结果不作为候选证据。
- 经明确授权，发布到当前 WSL 运行的本地开发 Agent。发布前数据库只读确认排队/运行任务数为 0；只替换运行时文件，未重启其他应用、未迁移数据库。Agent worker `7770 → 24760`，已部署 Git blob `8ee4bf707d92b19a2eff21a3d60528e51a60a884`（LF）；重载过程中有一次探针短暂超时，随后五个在线地址均返回 200。重载脚本退出状态为 1，独立复核实际文件哈希、新 worker 及 `/readyz` 均符合，且 `node scripts/smoke.mjs --local --apps web,agent,memory,mcp-gateway` 退出 0。旧运行时保存在 WSL 在线仓库 `work/feature-964-release.3aq99wJl/durable_service.py`。
- 真实 PostgreSQL 连接池/会话锁专项 2 项通过（11.34 秒），共享和独占两种模式均验证独立物理连接、池槽可用、旧会话退出后可重新取锁。
- WSL 全量尝试：lint 已执行；Pyright 全量调用解析到不含 Agent 依赖的项目虚拟环境，不能作为类型门禁；非容器套件已出现失败并停滞在约六成进度，终止后无完整报告。定向检查与真实验收通过，不等价于全量门禁通过。
- 隔离 WSL 原生文件系统复核全量入口：候选 Ruff lint 与 format 均通过（553 文件）；Pyright 在 `database_query` 报 1 处 `DatabaseResult` 双导入类型不一致；pytest 按首错停止，210 项通过后，在既有 Workflow 子任务参数纠错用例报 `workflow_execution_failed`。用同一脚本和解释器复跑未改动 Git 基线 `33c68073`，复现同一处 Pyright 错误与同一 pytest 首错（209 项通过）。两处已复现错误不由 Feature 964 引入；未覆盖首错后的剩余套件，不把对照结果当全量通过。
- 续轮补齐隔离快照的 QuickJS 依赖后，全套 Agent 非容器 pytest 为 **833 通过、8 跳过、0 失败**；前述 Workflow 首错为快照缺少依赖，已消除。Ruff lint/format 再次通过。Pyright 仍只报已在基线复现的 `DatabaseResult` 类型双导入，故全量门禁仍未全绿。
- 最终复核：在在线 WSL 工作树执行项目原生 Pyright 入口，0 错误；再用候选独立快照和自己的虚拟环境（`uv sync --locked --offline --package compass-agent --group dev`）复验全量 `src tests`，同样为 0 错误、0 警告。此前双导入只在隔离快照复用另一工作树可编辑安装时出现，不需要变更 `database_query`。
- 当时以本地 Agent 验收结项；该轮未执行 Git 发布。后续实现由固定提交 [`315fe5d`](https://github.com/gonggang1983/compassLocal/commit/315fe5d79f5ec1d932519ee6d1ad6d6170c5abd2) 保存，已包含于个人 Fork 的 `local` 分支。作业二的指定第 23 课前后对照与静态交付另见[补交报告](test/evaluation/REPORT.md)，不混用上述第 31 课数据。

## 作业二补交

- 指定基线 `98bda8b366dcb99a4c3b11445e6615674d2ded0d` 与候选 `fd72ba7b81897e521529a3b7c4fd7555fc892d89`，见[可复现作业分支](https://github.com/gonggang1983/compassLocal/tree/assignment-2-feature-964-lesson23)。候选专项与 API 回归共 41 项通过。
- [公开报告](test/evaluation/REPORT.md)、[原始结果脱敏副本](test/evaluation/public/)、[Run 时间线](test/evaluation/evidence.html) 和截图已归档。[GitHub Pages 单入口](https://gonggang1983.github.io/compassLocal/) 公开可读，入口、技术设计、报告、时间线、截图及数据下载均获 HTTP 200。`local` 旧历史未改写。
