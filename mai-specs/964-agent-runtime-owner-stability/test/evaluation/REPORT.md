# 第 23 课 · 作业二 · Feature 964 对照评测

候选修复了本次测量中的单槽业务查询阻塞（0/10 → 10/10）和非断连 SQL 错误后的 owner 恢复失败；争锁释放、强制断连本来就能恢复，候选保留了这两条路径。HTTP 的固定任务故障后成功/计划为 3/6 → 6/6。

## 版本与范围

- 基线：`98bda8b366dcb99a4c3b11445e6615674d2ded0d`；候选：`fd72ba7b81897e521529a3b7c4fd7555fc892d89`。两个干净源码树均保留实际 Git SHA、运行时文件 SHA-256；owner 两边脚本哈希一致。
- Owner 层：同一真实 PostgreSQL 17 环境，exclusive/shared 各 9 类 × 5 次，共 90 次/版本。Redis、publisher、恢复回调和 Run control 使用本地替身。通过率仅代表预先指定的 owner 行为检查；它不衡量 HTTP Run 或模型任务。
- HTTP 层：每次启动一个真实 Agent 进程，连接专用 PostgreSQL、Redis、实际消费者、队列租约和 Stream。授权与生成模型使用受控夹具；预期答案固定，数据为合成任务。未覆盖真实推理质量、多副本接管、Scheduler 或线上并发。

## Owner 层：行为检查与故障收敛

| 指标 | 基线 | 候选 |
| --- | ---: | ---: |
| 全部行为断言通过的试次 | 20/90 | 90/90 |
| 试次执行/夹具错误 | 0 | 0 |
| normal：内部 ready 与 owner 准入 | 10/10 | 10/10 |
| normal：单槽业务查询获得独立 backend | 0/10 | 10/10 |
| normal：owner 占用业务池槽位（中位槽数） | 1 | 0 |
| 四类收敛场景恢复 | 20/40 | 40/40 |
| 期限内未关闭 owner backend（有显式断言的试次） | 70/70 | 0/70 |
| 夹具强制清理前有本试次 advisory lock 残留 | 30/90 | 0/90 |
| 夹具强制清理前有测试会话（含业务池会话） | 90/90 | 10/90 |
| SQLSTATE 22012 注入错误（数据库边界计数） | 30 | 30 |
| SQLSTATE 57P01 强制断连（数据库边界计数） | 10 | 10 |
| 关闭异常传播到调用方（事件数） | 10 | 0 |
| 单槽业务查询异常（事件数） | 10 | 0 |
| owner 心跳告警事件（两类心跳场景） | 0 | 20 |
| owner 解锁告警事件（两类释放场景） | 0 | 20 |
| 非断连心跳 SQL 错误后未在恢复前请求停止控制（替身观测） | 10/10 | 0/10 |
| 全用例试次耗时中位数（ms，含固定门闩/轮询） | 493.813 | 37.595 |

| 场景（合并两种锁模式） | 行为通过 基线→候选 | 恢复 基线→候选 | 成功样本恢复中位数 ms 基线→候选 | 试次耗时中位数 ms 基线→候选 |
| --- | ---: | ---: | ---: | ---: |
| `normal` | 0/10 → 10/10 | — → — | — → — | 568.981 → 17.786 |
| `contention` | 10/10 → 10/10 | 10/10 → 10/10 | 15.587 → 16.05 | 33.331 → 37.595 |
| `acquire_sql_error` | 0/10 → 10/10 | 0/10 → 10/10 | — → 6.451 | 722.28 → 19.418 |
| `heartbeat_sql_error` | 0/10 → 10/10 | 0/10 → 10/10 | — → 498.721 | 3395.68 → 528.594 |
| `heartbeat_disconnect` | 10/10 → 10/10 | 10/10 → 10/10 | 510.24 → 512.693 | 1037.167 → 1039.599 |
| `release_sql_error` | 0/10 → 10/10 | — → — | — → — | 365.273 → 11.953 |
| `release_unconfirmed` | 0/10 → 10/10 | — → — | — → — | 370.596 → 11.441 |
| `cancel_startup` | 0/10 → 10/10 | — → — | — → — | 447.445 → 94.558 |
| `cancel_shutdown` | 0/10 → 10/10 | — → — | — → — | 493.813 → 136.065 |

收敛分母包括争锁方释放、获取 SQL 异常、非断连心跳 SQL 异常、强制断连四类的全部试次；以对应恢复断言通过为分子。获取异常场景的夹具重新调用 `start`，验证无需外部强清理即可重新获取；它不等同于后台自动恢复。后两类检查同一 Runtime 与新 PID。关闭错误和取消以各自的退出/清理断言判定，不纳入重新就绪分母。恢复中位数只针对成功且有计时的试次，起点随场景变化；不将失败超时与成功混算，表内耗时均不用于推断线上 SLA。

normal 的池容量为 1、无溢出。只用内部 ready/准入会看不到业务 SQL 连接饥饿；候选的正常试次清理前仍能见到业务查询的池化 backend，它与 owner PID 不同。物理连接表按显式 owner PID 断言计数；前置残锁表按夹具强清理之前的真实 PG 观测计数，两者可能指向同一试次且不可相加。`db:*` 与 `raised:*` 是数据库边界和调用方两个层次；一次目标注入可同时产生两条事件，不合加为“注入次数”。两侧 owner harness 都退出 0 表示测量完成，基线允许预期不达标。

## HTTP 层：真实提交、领取、完成、读回

现有终态结果文件 4/4；有效对照 4/4（两版 × 两类故障）。

任务成功的证据为同一 Run ID 出现在提交、一次 `running/leased`、一次 `completed/done` 及 HTTP 结果读回，并有同进程执行账本记录和非空 Redis Stream。计划分母包含因未恢复而跳过的预定任务；实际已提交分母只统计获得 Run ID 的批次任务。超时后的单次准入拒绝作为单独的 HTTP 状态证据。

| 版本/故障 | 探针结果 | 正常成功/计划 | 正常成功/已提交 | 故障后成功/计划 | 故障后成功/已提交 | 解除阻断至 `/readyz` 200（ms） | 正常/故障后提交至读回中位数（ms） |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| original/terminate | passed | 3/3 | 3/3 | 3/3 | 3/3 | 386.651 | 1150.806 / 1092.373 |
| original/heartbeat-sql | recovery_timeout | 3/3 | 3/3 | 0/3 | — | — | 1663.619 / — |
| minimal/terminate | passed | 3/3 | 3/3 | 3/3 | 3/3 | 313.997 | 1119.961 / 1080.857 |
| minimal/heartbeat-sql | passed | 3/3 | 3/3 | 3/3 | 3/3 | 278.716 | 1459.451 / 2483.965 |
| original 小计 | 两类故障 | 6/6 | 6/6 | 3/6 | 3/3 | — | 1354.153 / 1092.373 |
| minimal 小计 | 两类故障 | 6/6 | 6/6 | 6/6 | 6/6 | — | 1430.575 / 1485.061 |

- **original/terminate**：readiness setup:200、fault:200、fault:503、recover:503、recover:200；health normal:200、fault:200、recover:200；Agent PID 37211，owner backend 71 → 99（旧 backend 已关闭：true）；恢复前后 worker boot ID 相同：`6534d322-763b-4b53-8899-8df12d28be90`；恢复后样例 Run `3c039a7b-4d18-48db-9f2e-2a874af98583`（Stream 11 条）。[public/http/original-terminate.json](./public/http/original-terminate.json)
- **original/heartbeat-sql**：readiness setup:200、fault:503、recover:503；health normal:200、fault:200、recover:200；Agent PID 37325，owner backend 72；目标 SQLSTATE 22012（连接 invalidated：false）；7 s 恢复超时（旧 backend 存活：true；故障窗口旧锁仍持有：true）；单独探测提交返回 503。[public/http/original-heartbeat-sql.json](./public/http/original-heartbeat-sql.json)
- **minimal/terminate**：readiness setup:200、fault:503、recover:503、recover:200；health normal:200、fault:200、recover:200；Agent PID 37418，owner backend 71 → 98（旧 backend 已关闭：true）；恢复前后 worker boot ID 相同：`52884905-1c3d-4a2e-a5b9-994eb641bec7`；恢复后样例 Run `526b1a1e-8b6b-440c-a925-44523d285700`（Stream 11 条）。[public/http/minimal-terminate.json](./public/http/minimal-terminate.json)
- **minimal/heartbeat-sql**：readiness setup:200、fault:503、recover:503、recover:200；health normal:200、fault:200、recover:200；Agent PID 37521，owner backend 71 → 73（旧 backend 已关闭：true）；目标 SQLSTATE 22012（连接 invalidated：false）；恢复前后 worker boot ID 相同：`352669be-3943-4e45-95c5-00610f015361`；恢复后样例 Run `0874814c-38d1-47ce-9b21-948703491485`（Stream 11 条）。[public/http/minimal-heartbeat-sql.json](./public/http/minimal-heartbeat-sql.json)

固定任务批次合计：正常阶段 6/6 → 6/6；故障后阶段 3/6 → 6/6。每个版本/故障只有一次 HTTP 运行，批次并发为 1；分子是完成并读回的固定任务数。故障后只看接单成功的分母会漏掉 readiness 超时造成的未接单。

## 公开证据与复现

- Owner 试次：[public/owner/baseline.json](./public/owner/baseline.json)、[public/owner/candidate.json](./public/owner/candidate.json)、[public/owner/owner-exit.json](./public/owner/owner-exit.json)。HTTP 每次完整时间线见上节链接；[evidence.html](./evidence.html) 汇总便于查看和截图的证据。
- 公开副本仅移除 owner 运行环境的本地库名；保留版本、SQLSTATE、状态、计时、锁/PID、Run ID、HTTP 路径和时间线。未读取或公开 stdout、原始日志、请求头、凭据或私有暂存数据。
- [aggregate.json](./aggregate.json) 提供机器可读汇总及每份原始 JSON 的 SHA-256；[reproduction.txt](./reproduction.txt) 说明如何用[独立作业分支中的 compare.sh](https://github.com/gonggang1983/compassLocal/blob/assignment-2-feature-964-lesson23/assignment-2/feature-964/report/compare.sh)重跑；其同目录 `publish.mjs` 仅读取原始数据并另外生成公开结果。
