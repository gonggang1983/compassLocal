import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const here = dirname(fileURLToPath(import.meta.url));
const { values: args } = parseArgs({
  options: {
    owner: { type: "string", default: join(here, "../results") },
    http: { type: "string" },
    out: { type: "string", default: here },
    "require-http": { type: "boolean" },
  },
});
const revisions = {
  baseline: "98bda8b366dcb99a4c3b11445e6615674d2ded0d",
  candidate: "fd72ba7b81897e521529a3b7c4fd7555fc892d89",
};
const ownerLabels = Object.keys(revisions);
const httpLabels = { original: "baseline", minimal: "candidate" };
const faults = ["terminate", "heartbeat-sql"];
const modes = ["exclusive", "shared"];
const recoveryChecks = {
  contention: "recovered_after_blocker_release",
  acquire_sql_error: "reacquires_after_exception_without_external_cleanup",
  heartbeat_sql_error: "same_runtime_new_owner_and_ready",
  heartbeat_disconnect: "same_runtime_new_owner_and_ready",
};
const cases = [
  "normal",
  "contention",
  "acquire_sql_error",
  "heartbeat_sql_error",
  "heartbeat_disconnect",
  "release_sql_error",
  "release_unconfirmed",
  "cancel_startup",
  "cancel_shutdown",
];
const out = resolve(args.out);
const rawOwner = resolve(args.owner);
const rawHttp = resolve(args.http ?? join(here, "../http/final-evidence"));
function nested(path, root) {
  const link = relative(root, path);
  return !isAbsolute(link) && link !== ".." && !link.startsWith(`..${sep}`);
}
assert(!nested(out, rawOwner) && !nested(out, rawHttp), "输出目录必须与原始结果目录分离");
const outputs = new Map();
let removed = 0;

function readJson(path) {
  const bytes = readFileSync(path);
  return {
    json: JSON.parse(bytes.toString("utf8")),
    sha256: createHash("sha256").update(bytes).digest("hex"),
  };
}

function publicInput(payload, target) {
  if (Object.hasOwn(payload.json.environment ?? {}, "test_database")) {
    delete payload.json.environment.test_database;
    removed++;
  }
  // Reject unknown sensitive fields or obvious leaks instead of broadly stripping evidence.
  function audit(value, path = "$") {
    if (Array.isArray(value)) {
      value.forEach((item, i) => audit(item, `${path}[${i}]`));
    } else if (value && typeof value === "object") {
      for (const [key, item] of Object.entries(value)) {
        assert(
          !/^(?:passwd|password|secret|(?:access_|refresh_|auth_)?token|authorization_header|cookies?|headers?|dsn|database_url|redis_url|user(?:name)?|account|email|api_key|home_directory|cwd|checkout_path|test_database)$/i.test(
            key,
          ),
          `需人工审查字段：${path}.${key}`,
        );
        audit(item, `${path}.${key}`);
      }
    } else if (typeof value === "string") {
      assert(
        !/(?:\b[A-Z]:[\\/]|\\\\[^\s\\]+\\|\/(?:home|Users|mnt|tmp|private\/tmp|var\/folders|workspace|root)\/|(?:postgres(?:ql)?(?:\+psycopg)?|redis(?:s)?)\:\/\/|https?:\/\/[^\s\/]+@|\bBearer\s+[^\s]+|\b(?:sk|ghp|github_pat)[_-][\w-]{12,}|[\w.+-]+@[\w.-]+\.[A-Za-z]{2,})/i.test(
          value,
        ),
        `需人工审查字符串：${path}`,
      );
    }
  }
  audit(payload.json);
  outputs.set(target, payload.json);
  return { path: target, raw_sha256: payload.sha256 };
}

function median(values) {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const i = Math.floor(sorted.length / 2);
  return round(sorted.length % 2 ? sorted[i] : (sorted[i - 1] + sorted[i]) / 2);
}
const round = (n) => Number(n.toFixed(3));
const fraction = (numerator, denominator) => ({
  numerator,
  denominator,
  rate: denominator ? round(numerator / denominator) : null,
});
const matches = (trials, predicate) => trials.filter(predicate).length;
const checked = (trials, key, expected = true) =>
  fraction(
    matches(trials, (t) => t.check_results[key] === expected),
    matches(trials, (t) => typeof t.check_results[key] === "boolean"),
  );

function ownerStats(trials) {
  const byCase = Object.groupBy(trials, (t) => t.case);
  const convergence = trials.filter((t) => Object.hasOwn(recoveryChecks, t.case));
  const recovered = convergence.filter((t) => t.check_results[recoveryChecks[t.case]] === true);
  const errors = {};
  const warnings = {};
  for (const t of trials) {
    for (const [key, count] of Object.entries(t.errors)) errors[key] = (errors[key] ?? 0) + count;
    for (const [key, count] of Object.entries(t.warnings))
      warnings[key] = (warnings[key] ?? 0) + count;
  }
  return {
    owner_checks_passed: fraction(
      matches(trials, (t) => t.status === "pass"),
      trials.length,
    ),
    fixture_errors: matches(trials, (t) => t.status === "error"),
    one_slot_business_query_passed: checked(
      byCase.normal ?? [],
      "business_query_independent_under_one_slot",
    ),
    normal_ready_admits: checked(byCase.normal ?? [], "ready_owner_admits"),
    normal_owner_pool_slots_median: median(
      (byCase.normal ?? []).map((t) => t.observations.pool_slots_held).filter(Number.isFinite),
    ),
    recovery: {
      outcome: fraction(recovered.length, convergence.length),
      measured_successes: matches(recovered, (t) => Number.isFinite(t.observations.recovery_ms)),
      median_ms_of_successes: median(
        recovered.map((t) => t.observations.recovery_ms).filter(Number.isFinite),
      ),
    },
    owner_backend_not_closed_by_deadline: checked(trials, "physical_backend_closed", false),
    pre_fixture_trial_with_residual_locks: fraction(
      matches(trials, (t) => t.observations.locks_before_fixture_cleanup?.length > 0),
      matches(trials, (t) => Array.isArray(t.observations.locks_before_fixture_cleanup)),
    ),
    pre_fixture_trial_with_sessions_including_business_pool: fraction(
      matches(trials, (t) => t.observations.sessions_before_fixture_cleanup?.length > 0),
      matches(trials, (t) => Array.isArray(t.observations.sessions_before_fixture_cleanup)),
    ),
    error_events: errors,
    warning_events: warnings,
    injected_sqlstate_22012_events: errors["db:22012"] ?? 0,
    trials_observing_injected_22012: matches(trials, (t) => (t.errors["db:22012"] ?? 0) > 0),
    terminated_sqlstate_57P01_events: errors["db:57P01"] ?? 0,
    close_raised_events: Object.entries(errors).reduce(
      (n, [k, v]) => n + (k.startsWith("raised:close:") ? v : 0),
      0,
    ),
    business_raised_events: Object.entries(errors).reduce(
      (n, [k, v]) => n + (k.startsWith("raised:business:") ? v : 0),
      0,
    ),
    heartbeat_sql_missing_pre_recovery_control_stop: checked(
      byCase.heartbeat_sql_error ?? [],
      "active_control_stop_requested_before_recovery",
      false,
    ),
    runtime_checks_elapsed_median_ms: median(trials.map((t) => t.duration_ms)),
  };
}

function ownerInput(label) {
  const item = readJson(join(rawOwner, `${label}.json`));
  const { json } = item;
  assert.equal(json.status, "completed", `${label}: owner raw result incomplete`);
  assert.equal(json.label, label);
  assert.equal(json.source.revision, revisions[label]);
  assert.equal(json.source.agent_src_dirty, false);
  assert.equal(json.source.owner_file_clean, true);
  assert.match(json.source.owner_file_sha256, /^[a-f0-9]{64}$/);
  assert.equal(json.trials.length, cases.length * modes.length * 5);
  for (const c of cases) {
    for (const m of modes) {
      const reps = json.trials.filter((t) => t.case === c && t.mode === m).map((t) => t.repetition);
      assert.deepEqual(
        reps.sort((a, b) => a - b),
        [1, 2, 3, 4, 5],
        `${label}: ${c}/${m} matrix mismatch`,
      );
    }
  }
  const evidence = publicInput(item, `public/owner/${label}.json`);
  return {
    evidence,
    source: json.source,
    environment: json.environment,
    ...ownerStats(json.trials),
    scenarios: Object.fromEntries(
      cases.map((c) => [c, ownerStats(json.trials.filter((t) => t.case === c))]),
    ),
  };
}

function findHttp(root) {
  if (!existsSync(root)) return [];
  return readdirSync(root, { withFileTypes: true }).flatMap((ent) => {
    const path = join(root, ent.name);
    if (ent.isFile() && ent.name === "result.json") return [path];
    if (ent.isDirectory() && !ent.name.startsWith("private-")) return findHttp(path);
    return [];
  });
}

function httpInput(item, owner) {
  const j = item.json;
  const label = httpLabels[j.label];
  assert(label && faults.includes(j.fault), "HTTP fixture label/fault unexpected");
  assert(
    ["passed", "recovery_timeout", "error"].includes(j.outcome),
    "HTTP fixture outcome unexpected",
  );
  assert.equal(j.source_git_head, owner.source.revision);
  assert.equal(j.fixture_revision, "315fe5d79f5ec1d932519ee6d1ad6d6170c5abd2");
  assert.equal(
    j.runtime_sha256,
    owner.source.owner_file_sha256,
    "HTTP and owner source hashes differ",
  );
  const events = (event, phase) =>
    j.timeline.filter((x) => x.event === event && (!phase || x.phase === phase));
  const one = (event, phase) => {
    const rows = events(event, phase);
    assert(rows.length <= 1, `HTTP ${event}/${phase ?? "*"} is ambiguous`);
    return rows[0] ?? null;
  };
  const stage = (phase) => {
    const batch = one("batch", phase);
    const readbacks = events("readback", phase);
    assert.equal(batch?.read_back ?? 0, readbacks.length);
    for (const row of readbacks) {
      const claim = events("claimed", phase).find((x) => x.run_id === row.run_id);
      const terminal = events("terminal", phase).find((x) => x.run_id === row.run_id);
      const submitted = events("submitted", phase).find((x) => x.run_id === row.run_id);
      const trail = events("execution_ledger").find(
        (x) => x.run_id === row.run_id && x.kind === "finished",
      );
      assert(submitted?.session_id === row.session_id && claim && terminal && trail);
      assert(claim.claim_count === 1 && terminal.claim_count === 1);
      assert(
        claim.status === "running" &&
          claim.job_status === "leased" &&
          terminal.status === "completed" &&
          terminal.job_status === "done",
      );
      assert(
        claim.agent_pid === row.agent_pid &&
          trail.agent_pid === row.agent_pid &&
          row.redis_stream_entries > 0,
      );
      assert(
        events("http", phase).some(
          (x) =>
            x.method === "GET" &&
            x.path === `/v1/analysis/sessions/${row.session_id}/messages` &&
            x.status === 200,
        ),
      );
      assert.equal(row.answer, "验收汇总金额 380 分。");
    }
    return {
      planned: batch?.requested ?? j.runs_per_batch,
      submitted: batch?.submitted ?? 0,
      claimed: batch?.claimed ?? 0,
      completed: batch?.completed ?? 0,
      read_back: readbacks.length,
      skipped: batch?.skipped ?? (batch ? null : "no_batch_observed"),
      window_ms: batch?.window_ms ?? null,
      readbacks_per_second: batch?.readbacks_per_second ?? null,
      task_success_per_planned: fraction(readbacks.length, batch?.requested ?? j.runs_per_batch),
      task_success_per_submitted: batch?.submitted
        ? fraction(readbacks.length, batch.submitted)
        : null,
      submit_to_readback_median_ms: median(readbacks.map((row) => row.submit_to_readback_ms)),
      worker_boot_ids: [...new Set(events("claimed", phase).map((row) => row.worker_boot_id))],
      readbacks,
    };
  };
  const normal = stage("normal");
  const after = stage("after_fault");
  const released = one("blocker_released");
  const replacement = one("replacement_owner");
  const readyRecovered = events("http", "recover").find(
    (row) => row.path === "/readyz" && row.status === 200,
  );
  const original = one("original_owner");
  const heartbeat = one("heartbeat_error");
  const degradedLocks = one("degraded_locks");
  const timeout = one("recovery_timeout");
  const refused = one("submit_while_unready");
  if (j.outcome !== "error") {
    assert(original && released && degradedLocks);
    assert.equal(normal.read_back, normal.planned);
    assert.equal(normal.worker_boot_ids.length, 1);
    assert(events("http", "fault").some((row) => row.path === "/readyz" && row.status === 503));
    assert(
      events("dependency_probe", "fault").some(
        (row) =>
          row.health_status === 200 && row.process_alive && row.pg_select_one && row.redis_ping,
      ),
    );
    if (j.fault === "heartbeat-sql") {
      assert(heartbeat && heartbeat.backend_pid === original.backend_pid);
      assert(heartbeat.sqlstate === "22012" && heartbeat.invalidated === false);
    } else {
      assert.equal(one("terminated")?.backend_pid, original.backend_pid);
    }
    if (j.outcome === "passed") {
      assert(
        readyRecovered &&
          replacement &&
          !replacement.old_backend_alive &&
          original.agent_pid === replacement.agent_pid,
      );
      assert.equal(after.read_back, after.planned);
      assert.deepEqual(normal.worker_boot_ids, after.worker_boot_ids);
    } else {
      assert(timeout && !replacement && !readyRecovered && refused?.status === 503);
      assert(
        after.skipped === "readiness_never_recovered" &&
          after.submitted === 0 &&
          after.read_back === 0,
      );
    }
  }
  const evidence = publicInput(item, `public/http/${j.label}-${j.fault}.json`);
  return {
    evidence,
    fault: j.fault,
    revision: j.source_git_head,
    runtime_sha256: j.runtime_sha256,
    fixture_revision: j.fixture_revision,
    outcome: j.outcome,
    normal,
    after_fault: after,
    recovery_ms_from_blocker_release:
      released && readyRecovered ? round(readyRecovered.elapsed_ms - released.elapsed_ms) : null,
    original_owner: original,
    replacement_owner: replacement,
    degraded_locks: degradedLocks,
    recovery_timeout: timeout,
    submit_while_unready: refused,
    heartbeat_error: heartbeat,
    dependency_probes: events("dependency_probe"),
    failure: one("failure"),
    readiness_timeline: events("http").filter(
      (row) => row.path === "/readyz" || row.path === "/healthz",
    ),
  };
}

const owner = Object.fromEntries(ownerLabels.map((label) => [label, ownerInput(label)]));
for (const key of ["harness_sha256", "python", "SQLAlchemy", "psycopg", "libpq", "postgresql"]) {
  assert.equal(
    owner.baseline.environment[key],
    owner.candidate.environment[key],
    `Owner environment mismatch: ${key}`,
  );
}
const ownerExit = readJson(join(rawOwner, "owner-exit.json"));
for (const label of ownerLabels) assert.equal(ownerExit.json[label], 0);
const ownerExitEvidence = publicInput(ownerExit, "public/owner/owner-exit.json");
const http = {};
for (const path of findHttp(rawHttp)) {
  const item = readJson(path);
  const label = item.json.label;
  const fault = item.json.fault;
  assert(
    Object.hasOwn(httpLabels, label) && faults.includes(fault),
    "HTTP fixture label/fault unexpected",
  );
  const key = `${label}/${fault}`;
  assert(!Object.hasOwn(http, key), `HTTP ${key} 重复；请单独指定本轮结果目录`);
  http[key] = httpInput(item, owner[httpLabels[label]]);
}
const expected = Object.keys(httpLabels).flatMap((label) =>
  faults.map((fault) => `${label}/${fault}`),
);
const missing = expected.filter((key) => !Object.hasOwn(http, key));
const invalid = expected.filter((key) => http[key]?.outcome === "error");
if (args["require-http"]) {
  assert.equal(missing.length, 0, `缺少 HTTP 结果: ${missing.join(", ")}`);
  assert.equal(invalid.length, 0, `HTTP 夹具/断言出错，无有效对照结果: ${invalid.join(", ")}`);
  const candidateFailures = faults.filter((fault) => http[`minimal/${fault}`].outcome !== "passed");
  assert.equal(candidateFailures.length, 0, `候选未通过真实 HTTP 恢复: ${candidateFailures.join(", ")}`);
}
const totals = {};
for (const label of Object.keys(httpLabels)) {
  const rows = faults.map((fault) => http[`${label}/${fault}`]);
  if (rows.some((r) => !r || r.outcome === "error")) continue;
  totals[label] = Object.fromEntries(
    ["normal", "after_fault"].map((phase) => {
      const stages = rows.map((r) => r[phase]);
      const successful = stages.reduce((n, x) => n + x.read_back, 0);
      const planned = stages.reduce((n, x) => n + x.planned, 0);
      const submitted = stages.reduce((n, x) => n + x.submitted, 0);
      return [
        phase,
        {
          task_success_per_planned: fraction(successful, planned),
          task_success_per_submitted: submitted ? fraction(successful, submitted) : null,
          submit_to_readback_median_ms: median(
            stages.flatMap((x) => x.readbacks.map((row) => row.submit_to_readback_ms)),
          ),
        },
      ];
    }),
  );
}
const aggregate = {
  format_version: 1,
  owner: { ...owner, exit_codes: ownerExit.json, exit_evidence: ownerExitEvidence },
  http: {
    expected,
    missing,
    invalid,
    files_present: fraction(expected.length - missing.length, expected.length),
    valid_coverage: fraction(expected.length - missing.length - invalid.length, expected.length),
    runs: http,
    task_totals: totals,
  },
};

const f = (x) => (x?.denominator ? `${x.numerator}/${x.denominator}` : "—");
const n = (x) => x ?? "—";
const compare = (caption, key, format = n) =>
  `| ${caption} | ${format(owner.baseline[key])} | ${format(owner.candidate[key])} |`;
const rel = (path) => `[${path}](./${path})`;

function renderReport() {
  const lines = [
    "# 第 23 课 · 作业二 · Feature 964 对照评测",
    "",
    `候选修复了本次测量中的单槽业务查询阻塞（${f(owner.baseline.one_slot_business_query_passed)} → ${f(owner.candidate.one_slot_business_query_passed)}）和非断连 SQL 错误后的 owner 恢复失败；争锁释放、强制断连本来就能恢复，候选保留了这两条路径。${Object.keys(totals).length === 2 ? `HTTP 的固定任务故障后成功/计划为 ${f(totals.original.after_fault.task_success_per_planned)} → ${f(totals.minimal.after_fault.task_success_per_planned)}。` : "HTTP 完成率等候有效证据，不以 owner 检查通过率替代。"}`,
    "",
    "## 版本与范围",
    "",
    `- 基线：\`${revisions.baseline}\`；候选：\`${revisions.candidate}\`。两个干净源码树均保留实际 Git SHA、运行时文件 SHA-256；owner 两边脚本哈希一致。`,
    "- Owner 层：同一真实 PostgreSQL 17 环境，exclusive/shared 各 9 类 × 5 次，共 90 次/版本。Redis、publisher、恢复回调和 Run control 使用本地替身。通过率仅代表预先指定的 owner 行为检查；它不衡量 HTTP Run 或模型任务。",
    "- HTTP 层：每次启动一个真实 Agent 进程，连接专用 PostgreSQL、Redis、实际消费者、队列租约和 Stream。授权与生成模型使用受控夹具；预期答案固定，数据为合成任务。未覆盖真实推理质量、多副本接管、Scheduler 或线上并发。",
    "",
    "## Owner 层：行为检查与故障收敛",
    "",
    "| 指标 | 基线 | 候选 |",
    "| --- | ---: | ---: |",
    compare("全部行为断言通过的试次", "owner_checks_passed", f),
    compare("试次执行/夹具错误", "fixture_errors"),
    compare("normal：内部 ready 与 owner 准入", "normal_ready_admits", f),
    compare("normal：单槽业务查询获得独立 backend", "one_slot_business_query_passed", f),
    compare("normal：owner 占用业务池槽位（中位槽数）", "normal_owner_pool_slots_median"),
    compare("四类收敛场景恢复", "recovery", (x) => f(x.outcome)),
    compare(
      "期限内未关闭 owner backend（有显式断言的试次）",
      "owner_backend_not_closed_by_deadline",
      f,
    ),
    compare(
      "夹具强制清理前有本试次 advisory lock 残留",
      "pre_fixture_trial_with_residual_locks",
      f,
    ),
    compare(
      "夹具强制清理前有测试会话（含业务池会话）",
      "pre_fixture_trial_with_sessions_including_business_pool",
      f,
    ),
    compare("SQLSTATE 22012 注入错误（数据库边界计数）", "injected_sqlstate_22012_events"),
    compare("SQLSTATE 57P01 强制断连（数据库边界计数）", "terminated_sqlstate_57P01_events"),
    compare("关闭异常传播到调用方（事件数）", "close_raised_events"),
    compare("单槽业务查询异常（事件数）", "business_raised_events"),
    compare(
      "owner 心跳告警事件（两类心跳场景）",
      "warning_events",
      (x) => x["runtime.owner_heartbeat_failed"] ?? 0,
    ),
    compare(
      "owner 解锁告警事件（两类释放场景）",
      "warning_events",
      (x) => x["runtime.owner_unlock_failed"] ?? 0,
    ),
    compare(
      "非断连心跳 SQL 错误后未在恢复前请求停止控制（替身观测）",
      "heartbeat_sql_missing_pre_recovery_control_stop",
      f,
    ),
    compare("全用例试次耗时中位数（ms，含固定门闩/轮询）", "runtime_checks_elapsed_median_ms"),
    "",
    "| 场景（合并两种锁模式） | 行为通过 基线→候选 | 恢复 基线→候选 | 成功样本恢复中位数 ms 基线→候选 | 试次耗时中位数 ms 基线→候选 |",
    "| --- | ---: | ---: | ---: | ---: |",
  ];
  for (const c of cases) {
    const {
      baseline: {
        scenarios: { [c]: b },
      },
      candidate: {
        scenarios: { [c]: a },
      },
    } = owner;
    lines.push(
      `| \`${c}\` | ${f(b.owner_checks_passed)} → ${f(a.owner_checks_passed)} | ${f(b.recovery.outcome)} → ${f(a.recovery.outcome)} | ${n(b.recovery.median_ms_of_successes)} → ${n(a.recovery.median_ms_of_successes)} | ${b.runtime_checks_elapsed_median_ms} → ${a.runtime_checks_elapsed_median_ms} |`,
    );
  }
  lines.push(
    "",
    "收敛分母包括争锁方释放、获取 SQL 异常、非断连心跳 SQL 异常、强制断连四类的全部试次；以对应恢复断言通过为分子。获取异常场景的夹具重新调用 `start`，验证无需外部强清理即可重新获取；它不等同于后台自动恢复。后两类检查同一 Runtime 与新 PID。关闭错误和取消以各自的退出/清理断言判定，不纳入重新就绪分母。恢复中位数只针对成功且有计时的试次，起点随场景变化；不将失败超时与成功混算，表内耗时均不用于推断线上 SLA。",
    "",
    "normal 的池容量为 1、无溢出。只用内部 ready/准入会看不到业务 SQL 连接饥饿；候选的正常试次清理前仍能见到业务查询的池化 backend，它与 owner PID 不同。物理连接表按显式 owner PID 断言计数；前置残锁表按夹具强清理之前的真实 PG 观测计数，两者可能指向同一试次且不可相加。`db:*` 与 `raised:*` 是数据库边界和调用方两个层次；一次目标注入可同时产生两条事件，不合加为“注入次数”。两侧 owner harness 都退出 0 表示测量完成，基线允许预期不达标。",
    "",
    "## HTTP 层：真实提交、领取、完成、读回",
    "",
    `现有终态结果文件 ${f(aggregate.http.files_present)}；有效对照 ${f(aggregate.http.valid_coverage)}（两版 × 两类故障）。${missing.length ? `缺少 ${missing.map((key) => `\`${key}\``).join("、")}。` : ""}${invalid.length ? `夹具或断言中断：${invalid.map((key) => `\`${key}\``).join("、")}。` : ""}${missing.length || invalid.length ? "缺失或中断项不计作业务成功率分母。" : ""}`,
    "",
    "任务成功的证据为同一 Run ID 出现在提交、一次 `running/leased`、一次 `completed/done` 及 HTTP 结果读回，并有同进程执行账本记录和非空 Redis Stream。计划分母包含因未恢复而跳过的预定任务；实际已提交分母只统计获得 Run ID 的批次任务。超时后的单次准入拒绝作为单独的 HTTP 状态证据。",
    "",
    "| 版本/故障 | 探针结果 | 正常成功/计划 | 正常成功/已提交 | 故障后成功/计划 | 故障后成功/已提交 | 解除阻断至 `/readyz` 200（ms） | 正常/故障后提交至读回中位数（ms） |",
    "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |",
  );
  for (const key of expected) {
    const r = http[key];
    if (!r) continue;
    lines.push(
      r.outcome === "error"
        ? `| ${key} | 无效（夹具或断言中断） | — | — | — | — | — | — |`
        : `| ${key} | ${r.outcome} | ${f(r.normal.task_success_per_planned)} | ${f(r.normal.task_success_per_submitted)} | ${f(r.after_fault.task_success_per_planned)} | ${f(r.after_fault.task_success_per_submitted)} | ${n(r.recovery_ms_from_blocker_release)} | ${n(r.normal.submit_to_readback_median_ms)} / ${n(r.after_fault.submit_to_readback_median_ms)} |`,
    );
  }
  for (const [label, r] of Object.entries(totals)) {
    lines.push(
      `| ${label} 小计 | 两类故障 | ${f(r.normal.task_success_per_planned)} | ${f(r.normal.task_success_per_submitted)} | ${f(r.after_fault.task_success_per_planned)} | ${f(r.after_fault.task_success_per_submitted)} | — | ${n(r.normal.submit_to_readback_median_ms)} / ${n(r.after_fault.submit_to_readback_median_ms)} |`,
    );
  }
  lines.push("");
  for (const key of expected) {
    const r = http[key];
    if (!r) continue;
    const b = r.original_owner;
    const a = r.replacement_owner;
    const readiness = [
      ...new Set(
        r.readiness_timeline
          .filter((x) => x.path === "/readyz")
          .map((x) => `${x.phase}:${x.status}`),
      ),
    ].join("、");
    const health = [
      ...new Set(r.dependency_probes.map((x) => `${x.phase}:${x.health_status}`)),
    ].join("、");
    const evidence = [
      readiness && `readiness ${readiness}`,
      health && `health ${health}`,
      b &&
        `Agent PID ${b.agent_pid}，owner backend ${b.backend_pid}${a ? ` → ${a.backend_pid}（旧 backend 已关闭：${!a.old_backend_alive}）` : ""}`,
      r.heartbeat_error &&
        `目标 SQLSTATE ${r.heartbeat_error.sqlstate}（连接 invalidated：${r.heartbeat_error.invalidated}）`,
      r.recovery_timeout &&
        `${r.recovery_timeout.seconds} s 恢复超时（旧 backend 存活：${r.recovery_timeout.old_owner_alive}；故障窗口旧锁仍持有：${r.degraded_locks?.old_owner_still_granted ?? "未观察"}）`,
      r.submit_while_unready && `单独探测提交返回 ${r.submit_while_unready.status}`,
      a &&
        r.outcome === "passed" &&
        `恢复前后 worker boot ID 相同：\`${r.after_fault.worker_boot_ids[0]}\``,
      r.after_fault.readbacks[0] &&
        `恢复后样例 Run \`${r.after_fault.readbacks[0].run_id}\`（Stream ${r.after_fault.readbacks[0].redis_stream_entries} 条）`,
      r.failure && `执行错误类型：${r.failure.error_type}`,
    ].filter(Boolean);
    lines.push(`- **${key}**：${evidence.join("；")}。${rel(r.evidence.path)}`);
  }
  if (Object.keys(totals).length === 2) {
    const b = totals.original;
    const a = totals.minimal;
    lines.push(
      "",
      `固定任务批次合计：正常阶段 ${f(b.normal.task_success_per_planned)} → ${f(a.normal.task_success_per_planned)}；故障后阶段 ${f(b.after_fault.task_success_per_planned)} → ${f(a.after_fault.task_success_per_planned)}。每个版本/故障只有一次 HTTP 运行，批次并发为 1；分子是完成并读回的固定任务数。故障后只看接单成功的分母会漏掉 readiness 超时造成的未接单。`,
    );
  }
  lines.push(
    "",
    "## 公开证据与复现",
    "",
    `- Owner 试次：${rel(owner.baseline.evidence.path)}、${rel(owner.candidate.evidence.path)}、${rel(ownerExitEvidence.path)}。HTTP 每次完整时间线见上节链接；[evidence.html](./evidence.html) 汇总便于查看和截图的证据。`,
    "- 公开副本仅移除 owner 运行环境的本地库名；保留版本、SQLSTATE、状态、计时、锁/PID、Run ID、HTTP 路径和时间线。未读取或公开 stdout、原始日志、请求头、凭据或私有暂存数据。",
    "- [aggregate.json](./aggregate.json) 提供机器可读汇总及每份原始 JSON 的 SHA-256；[reproduction.txt](./reproduction.txt) 说明如何用 [compare.sh](./compare.sh) 重跑；[publish.mjs](./publish.mjs) 仅读取原始数据并单独生成公开结果。",
    "",
  );
  return lines.join("\n");
}

function renderEvidence() {
  const escape = (value) =>
    String(value ?? "—").replace(
      /[&<>"']/g,
      (symbol) =>
        ({
          "&": "&amp;",
          "<": "&lt;",
          ">": "&gt;",
          '"': "&quot;",
          "'": "&#39;",
        })[symbol],
    );
  const td = (value) => `<td>${escape(value)}</td>`;
  const pct = (value) =>
    value?.denominator
      ? `${f(value)}（${Math.round((value.numerator * 100) / value.denominator)}%）`
      : "—";
  const rows = expected.flatMap((key) => {
    const row = http[key];
    if (!row) return [];
    const {
      original_owner: original,
      replacement_owner: replacement,
      recovery_timeout: timeout,
      heartbeat_error: heartbeat,
    } = row;
    const paths = row.readiness_timeline.filter((r) => r.path === "/readyz");
    const degraded = paths.some((r) => r.phase === "fault" && r.status === 503);
    const recovered = paths.some((r) => r.phase === "recover" && r.status === 200);
    const probe = degraded ? `200 → 503${recovered ? " → 200" : ""}` : "未完成";
    const backend = original
      ? `${original.backend_pid}${replacement ? ` → ${replacement.backend_pid}（旧会话已关闭）` : timeout?.old_owner_alive ? "（旧会话仍在）" : ""}`
      : "—";
    const sample = row.after_fault.readbacks[0];
    const proof = [
      heartbeat && `SQLSTATE ${heartbeat.sqlstate}（invalidated=${heartbeat.invalidated}）`,
      row.submit_while_unready && `提交返回 ${row.submit_while_unready.status}`,
      replacement && `同 Agent PID ${replacement.agent_pid}`,
      sample && `Run ${sample.run_id} · Stream ${sample.redis_stream_entries} 条`,
      row.failure && `夹具错误 ${row.failure.error_type}`,
    ]
      .filter(Boolean)
      .join("；");
    const faultLabel = row.fault === "terminate" ? "强制断连" : "非断连心跳 SQL";
    const version = key.startsWith("original/") ? "基线" : "候选";
    const after = row.outcome === "error" ? null : row.after_fault.task_success_per_planned;
    return [
      `<tr><th scope="row"><a href="./${escape(row.evidence.path)}">${version} · ${faultLabel}</a></th>${td(probe)}${td(backend)}${td(row.outcome === "error" ? "—" : pct(row.normal.task_success_per_planned))}${td(pct(after))}${td(timeout ? `${timeout.seconds} s 超时` : row.recovery_ms_from_blocker_release === null ? "—" : `${row.recovery_ms_from_blocker_release} ms`)}<td class="proof">${escape(proof || "—")}</td></tr>`,
    ];
  });
  const ownerMetrics = [
    [
      "单槽业务查询",
      f(owner.baseline.one_slot_business_query_passed),
      f(owner.candidate.one_slot_business_query_passed),
    ],
    ["Owner 异常收敛", f(owner.baseline.recovery.outcome), f(owner.candidate.recovery.outcome)],
    [
      "期限内残留 Owner 后端",
      f(owner.baseline.owner_backend_not_closed_by_deadline),
      f(owner.candidate.owner_backend_not_closed_by_deadline),
    ],
  ];
  return `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Feature 964 · 对照评测证据</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#f3f6fb;color:#172237;font:16px/1.55 system-ui,sans-serif}main{max-width:1280px;margin:auto;padding:40px 32px}.kicker{color:#3959a3;letter-spacing:.1em;font-size:.8rem;font-weight:700}h1{font-size:2.35rem;margin:.12em 0}.subtitle{color:#526179;margin:0 0 22px}h2{font-size:1.25rem;margin:0 0 12px}.cards{display:grid;grid-template-columns:repeat(3,1fr);gap:14px;margin-bottom:28px}.card{padding:15px 20px;border-radius:10px;background:#fff;border:1px solid #dce3f0}.card strong{display:block;color:#1b3f8a;font-size:1.45rem;margin-top:6px}.table{overflow:auto;background:#fff;border:1px solid #dce3f0;border-radius:10px}table{border-collapse:collapse;width:100%;min-width:860px}th,td{text-align:left;padding:11px 13px;border-bottom:1px solid #e4eaf3;vertical-align:top}thead th{background:#e8eef9;font-size:.87rem;color:#314669;white-space:nowrap}tbody th{white-space:nowrap}tbody tr:last-child>*{border-bottom:0}.proof{font-size:.82rem;overflow-wrap:anywhere;min-width:185px}a{color:#184c9a}.note{font-size:.85rem;color:#526179}footer{margin-top:16px;color:#526179;font-size:.83rem}@media(max-width:650px){main{padding:22px 14px}.cards{grid-template-columns:1fr}h1{font-size:1.7rem}}
</style>
</head>
<body><main>
<div class="kicker">第 23 课 · 作业二</div><h1>Feature 964 · 对照评测证据</h1>
<p class="subtitle">基线 ${revisions.baseline.slice(0, 7)} → 候选 ${revisions.candidate.slice(0, 7)} · PostgreSQL 17 · HTTP 有效对照 ${f(aggregate.http.valid_coverage)}</p>
<h2>Owner 层：行为证据</h2>
<div class="cards">${ownerMetrics.map(([label, before, after]) => `<div class="card">${escape(label)}<strong>${escape(before)} → ${escape(after)}</strong></div>`).join("")}</div>
<h2>HTTP 层：任务收到、领取、完成并读回</h2>
<div class="table"><table><thead><tr><th>版本 / 故障</th><th>/readyz</th><th>PG owner PID</th><th>正常成功/计划</th><th>故障后成功/计划</th><th>解阻 → 就绪</th><th>时间线关联证据</th></tr></thead><tbody>${rows.join("\n")}</tbody></table></div>
<p class="note">故障注入时 /healthz 与 PostgreSQL、Redis 探针是否保持正常见完整证据。故障后分母包含 readiness 未恢复而无法提交的预定任务；样本为夹具固定结果，未覆盖真实模型推理。</p>
<footer><a href="./REPORT.md">评测报告</a> · <a href="./aggregate.json">原始数据 SHA-256 与机器可读汇总</a> · 表中每行可打开完整 HTTP 时间线。</footer>
</main></body></html>\n`;
}

outputs.set("aggregate.json", aggregate);
outputs.set("REPORT.md", renderReport());
outputs.set("evidence.html", renderEvidence());
for (const [name, value] of outputs) {
  const target = join(out, name);
  mkdirSync(dirname(target), { recursive: true });
  writeFileSync(
    target,
    typeof value === "string" ? value : JSON.stringify(value, null, 2) + "\n",
    "utf8",
  );
}
console.log(
  `Owner 2/2; HTTP ${Object.keys(http).length}/${expected.length}; removed local database field ${removed} time(s).`,
);
