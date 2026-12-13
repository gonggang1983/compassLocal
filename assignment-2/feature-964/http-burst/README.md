# Feature 964：四 Run 并发 HTTP 对照

此目录复制了单 Run HTTP 夹具的依赖搭建、合成上游、PG 故障和 HTTP 探针，再增加并发提交和分阶段取证入口。每次运行使用一个真实 Agent 进程、同进程两个持久队列 consumer slots、独立 PG/Redis 容器和本地授权替身，不启动第二个 Agent 或调用线上服务。所有 Run 共享一个合成租户，集群和租户活跃上限均为 2，租户 backlog 上限为 4。

## 单格执行

从目标源码 Git 工作树根目录执行；`PY` 须指向安装该源码树锁定依赖的 Python 3.13。依赖 Docker daemon 可用；每格生成全新容器、临时端口、数据库和任务。`--out` 必须是本目录下尚不存在的子目录。以下为第 1 轮基线 terminate 格，矩阵脚本只需依次替换工作树、Python 环境、`LABEL`、`FAULT`、`ROUND`：

```bash
H=/mnt/d/compassLocal/work/feature-964-assignment/http-burst
ROUND=1
LABEL=baseline       # baseline=98bda8b；candidate=fd72ba7
FAULT=terminate      # 或 heartbeat-sql
PYTHONUTF8=1 PYTHONDONTWRITEBYTECODE=1 LITELLM_LOCAL_MODEL_COST_MAP=True \
  PYTHONPATH="$PWD/apps/agent/src:$PWD" \
  "$PY" "$H/burst_http.py" --label "$LABEL" --fault "$FAULT" \
  --out "$H/results/round-$ROUND/$LABEL-$FAULT"
```

- `0 / passed`：正常阶段完成；退化期间拒绝本批；恢复后同一进程、同一 worker boot ID、同两条 slot 验证完成。
- `2 / recovery_timeout`：故障及退化已取证，PG/Redis 与 Agent 进程存活，正常阶段完成；撤去测试阻断后 7 秒（默认）未恢复且判定后的四次提交均真实返回 HTTP 503、未找到持久化 Run。作为被测系统结果，不记作夹具失败。
- `1`：环境或测量断言出错，或出现不满足上述口径的退化/恢复行为；以 `result.json` 的 `outcome` 和证据区分。没有执行的任务保留 `not_attempted`，未知的持久化保留 `null`。

## 测量口径

1. `normal`：2 波 HTTP，每波 2 个由栅栏同时启动的请求；提交不等待前一波执行完成。持有边界期间从同一 PG 快照验证两个不同 `worker_id` 已领取、另两个 job `ready` 且属于同一租户；记录并释放边界。验证两对 HTTP 时间区间都重叠、任务各只领取一次、DB 完成、HTTP 读回固定合成答案且 Redis Stream 有记录。
2. `degraded`：专用 PG blocker 尚在时，在 `/readyz` 已观测 503、`/healthz` 已观测 200 且 PG/Redis 可探测后，使用同样两波、同样 4 次真实 HTTP，按请求 ID 核对持久化。`heartbeat-sql` 还记录旧 owner backend 的原生 SQLSTATE `22012` 与 `connection_invalidated=false`，只给该 backend 施加错误。
3. `after_fault`：释放 blocker 后等待 `/readyz` 恢复，默认窗口 7 秒（可指定 `--recovery-timeout` 1–20 秒）；恢复时验证新 PG backend 且旧 backend 已退出。无论恢复结果，均尝试 4 个请求；恢复的任务使用与正常阶段同样的重叠、终态与读回检查。未恢复时不人为杀旧会话来改变结论。

`result.json` 带源码完整 SHA、目标 durable 文件和所有夹具 Python 文件的 SHA-256、依赖版本与各阶段任务。`queue_wait_ms` 优先使用 PG 的 `first_claimed_at - ready_at`，若 DB 已清除 `ready_at` 且未采到其值，则以 `created_at` 为基点；磁盘时间戳字段同时保留以核对。未领取或未提交没有队列等待值。HTTP 时间使用单调时钟，`readbacks_per_second` 的分母为本批提交、采样和读回的完整观测窗口，包含人为边界保持和采样开销；拒绝批是零次业务完成，不应拿该速率和健康批计算倍率。实验只支持该合成业务、该依赖及 client/consumer/limit 配置下的描述性比较，不是生产 TPS 或 SLA。

`redacted.jsonl` 是白名单事件流；仅发布它和 `result.json`，不要发布原始 stdout/stderr 或 `private-*`。夹具正常收尾会清理该次专属容器及私有目录；外部强制终止可能阻止回收。
