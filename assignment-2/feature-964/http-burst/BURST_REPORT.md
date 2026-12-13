# 第 23 课 · 多轮小并发 HTTP 对照

固定比较 `98bda8b` → `fd72ba7`，每种版本 × 故障各 3 轮，每轮创建独立 PG/Redis 与 Agent。每阶段 4 个合成任务，以两波 × 2 并发提交；两个 consumer slots，同租户活跃上限 2。生成模型与授权为替身，保留真实 HTTP、租约、PostgreSQL/Redis、消息读回。

## 正式矩阵

所有 12 格均入表。退出 0＝夹具断言通过；2＝观察到降级且窗口内未恢复；1＝夹具/断言异常，保留其中已观测数据，整格不纳入有效对照汇总。恢复时延仅统计有效格中解除阻断到 `/readyz` 200，失败或未确认不估算为 7 秒。任务成功要求同一 Run 完成并读回；分母包括恢复失败而无法接单的计划样本。

| 版本 / 故障 | 有效轮 / 计划 | 正常读回 / 计划 | 退化期 503 且未持久化 / 计划 | 恢复后读回 / 计划（按 202） | 降级后恢复轮数 | 成功恢复中位数（ms） |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline / terminate | 3/3 | 12/12 | 12/12 | 12/12（202: 12） | 3/3 | 213.723 |
| baseline / heartbeat-sql | 3/3 | 12/12 | 12/12 | 0/12（202: 0） | 0/3 | — |
| candidate / terminate | 3/3 | 12/12 | 12/12 | 12/12（202: 12） | 3/3 | 154.100 |
| candidate / heartbeat-sql | 3/3 | 12/12 | 12/12 | 12/12（202: 12） | 3/3 | 253.281 |

## 全部样本与执行诊断

| 批次 / 轮 | 版本 / 故障 | 退出 | 正常 / 退化拒绝 / 恢复读回（每阶段 4） | 恢复 ms |
| --- | --- | ---: | --- | ---: |
| [formal/1](evidence/formal/round-1/baseline-terminate/result.json) | baseline / terminate | 0 (passed) | 4 / 4 / 4 | 233.733 |
| [formal/1](evidence/formal/round-1/baseline-heartbeat-sql/result.json) | baseline / heartbeat-sql | 2 (recovery_timeout) | 4 / 4 / 0 | — |
| [formal/1](evidence/formal/round-1/candidate-terminate/result.json) | candidate / terminate | 0 (passed) | 4 / 4 / 4 | 226.128 |
| [formal/1](evidence/formal/round-1/candidate-heartbeat-sql/result.json) | candidate / heartbeat-sql | 0 (passed) | 4 / 4 / 4 | 269.212 |
| [formal/2](evidence/formal/round-2/baseline-terminate/result.json) | baseline / terminate | 0 (passed) | 4 / 4 / 4 | 208.205 |
| [formal/2](evidence/formal/round-2/baseline-heartbeat-sql/result.json) | baseline / heartbeat-sql | 2 (recovery_timeout) | 4 / 4 / 0 | — |
| [formal/2](evidence/formal/round-2/candidate-terminate/result.json) | candidate / terminate | 0 (passed) | 4 / 4 / 4 | 154.1 |
| [formal/2](evidence/formal/round-2/candidate-heartbeat-sql/result.json) | candidate / heartbeat-sql | 0 (passed) | 4 / 4 / 4 | 253.062 |
| [formal/3](evidence/formal/round-3/baseline-terminate/result.json) | baseline / terminate | 0 (passed) | 4 / 4 / 4 | 213.723 |
| [formal/3](evidence/formal/round-3/baseline-heartbeat-sql/result.json) | baseline / heartbeat-sql | 2 (recovery_timeout) | 4 / 4 / 0 | — |
| [formal/3](evidence/formal/round-3/candidate-terminate/result.json) | candidate / terminate | 0 (passed) | 4 / 4 / 4 | 142.878 |
| [formal/3](evidence/formal/round-3/candidate-heartbeat-sql/result.json) | candidate / heartbeat-sql | 0 (passed) | 4 / 4 / 4 | 253.281 |
| [pilot/1](evidence/pilot/round-1/baseline-terminate/result.json) | baseline / terminate | 0 (passed) | 4 / 4 / 4 | 226.596 |
| [pilot/1](evidence/pilot/round-1/baseline-heartbeat-sql/result.json) | baseline / heartbeat-sql | 2 (recovery_timeout) | 4 / 4 / 0 | — |
| [pilot/1](evidence/pilot/round-1/candidate-terminate/result.json) | candidate / terminate | 1 (error) | 4 / 4 / 0 | 243.0 |
| [pilot/1](evidence/pilot/round-1/candidate-heartbeat-sql/result.json) | candidate / heartbeat-sql | 0 (passed) | 4 / 4 / 4 | 254.396 |
| [pilot/2](evidence/pilot/round-2/baseline-terminate/result.json) | baseline / terminate | 0 (passed) | 4 / 4 / 4 | 150.966 |
| [pilot/2](evidence/pilot/round-2/baseline-heartbeat-sql/result.json) | baseline / heartbeat-sql | 2 (recovery_timeout) | 4 / 4 / 0 | — |
| [pilot/2](evidence/pilot/round-2/candidate-terminate/result.json) | candidate / terminate | 0 (passed) | 4 / 4 / 4 | 146.041 |
| [pilot/2](evidence/pilot/round-2/candidate-heartbeat-sql/result.json) | candidate / heartbeat-sql | 0 (passed) | 4 / 4 / 4 | 124.522 |
| [pilot/3](evidence/pilot/round-3/baseline-terminate/result.json) | baseline / terminate | 0 (passed) | 4 / 4 / 4 | 166.552 |
| [pilot/3](evidence/pilot/round-3/baseline-heartbeat-sql/result.json) | baseline / heartbeat-sql | 2 (recovery_timeout) | 4 / 4 / 0 | — |
| [pilot/3](evidence/pilot/round-3/candidate-terminate/result.json) | candidate / terminate | 0 (passed) | 4 / 4 / 4 | 226.814 |
| [pilot/3](evidence/pilot/round-3/candidate-heartbeat-sql/result.json) | candidate / heartbeat-sql | 0 (passed) | 4 / 4 / 4 | 353.506 |

试跑与正式矩阵各自使用同批相同夹具，原始文件和退出码均保留；首批 `candidate/terminate` 第 1 轮在 Windows 挂载盘并发读取账本时发生 OSError，正式批统一将私有账本移到 WSL 原生临时目录，因此不混合两批作结论。公开附件仅为白名单结构化结果及脱敏时间线；未发布 stdout、请求头或原始应用日志。

本实验仅覆盖小并发合成任务和两类 owner 故障，不评估真实模型质量、线上吞吐或生产 SLA。参考 [候选代码评审和门禁](https://github.com/gonggang1983/compassLocal/tree/assignment-2-feature-964-lesson23/assignment-2/feature-964/lesson23-verification)。
