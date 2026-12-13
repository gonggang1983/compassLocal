"""Run one bounded four-Run HTTP owner-recovery trial against a fixed source tree."""

import argparse
import hashlib
import json
import subprocess
import tempfile
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from threading import Barrier
from uuid import UUID, uuid4

import httpx
import psycopg
import runtime_e2e_env as fixture_env
from compass_agent.runtime.redis_stream import RedisStream
from psycopg.rows import dict_row
from redis import Redis
from runtime_e2e import SUBMIT, BusinessAPI, wait_until

from compare_http import ANSWER, Evidence, assert_live, fault_window, read_ledger, sanitize_directory, wait_ready

HERE = Path(__file__).resolve().parent
FIXED = {
    "baseline": "98bda8b366dcb99a4c3b11445e6615674d2ded0d",
    "candidate": "fd72ba7b81897e521529a3b7c4fd7555fc892d89",
}
STAGES = ("normal", "degraded", "after_fault")
COUNT = 4
CONCURRENCY = 2
WINDOW = 18
PAUSE_S = 0.15
SELECT_RUNS = """
SELECT r.id AS run_id, r.request_id, r.session_id, r.status, r.created_at,
       r.finished_at, r.execution_epoch, j.status AS job_status, j.tenant_id,
       j.ready_at, j.first_claimed_at, j.claim_count, j.worker_id, j.worker_boot_id
FROM agent_run r LEFT JOIN agent_run_job j ON j.run_id=r.id
WHERE r.request_id = ANY(%s::uuid[])
"""


def ms(seconds):
    return round(seconds * 1000, 3)


def observe_time(record):
    return ms((time.monotonic_ns() - record.start) / 1e9)


def make_stages():
    return {
        stage: {"tasks": [
            {"task": i + 1, "wave": i // CONCURRENCY + 1, "request_id": str(uuid4()),
             "outcome": "not_attempted", "submit_status": None, "committed": None,
             "run_id": None, "session_id": None, "terminal_status": None,
             "queue_wait_ms": None, "readback_ok": False}
            for i in range(COUNT)
        ]} for stage in STAGES
    }


def submit_one(api, url, model, task, barrier, record):
    barrier.wait(timeout=2)
    start = observe_time(record)
    request_id = task["request_id"]
    result = {"http_start_ms": start, "outcome": "submission_unknown"}
    try:
        response = api.client.post(url + SUBMIT, headers=api.headers(api.actor_a), json={
            "requestId": request_id, "question": "lesson20-ci:hold", "selection": model,
        })
        result["submit_status"] = response.status_code
        result["outcome"] = "http_rejected"
        if response.status_code == 202:
            result["outcome"] = "accepted_unconfirmed"
            try:
                body = response.json()
                result["response_run_id"] = str(UUID(body["runId"]))
                result["response_session_id"] = str(UUID(body["sessionId"]))
            except (ValueError, KeyError, TypeError, AttributeError) as error:
                result["response_error"] = type(error).__name__
    except httpx.HTTPError as error:
        result["submit_error"] = type(error).__name__
    end = observe_time(record)
    return {**result, "http_end_ms": end, "http_latency_ms": round(end - start, 3)}


def submit_wave(api, url, model, record, wave, pool):
    barrier = Barrier(CONCURRENCY)
    requests = [pool.submit(submit_one, api, url, model, task, barrier, record) for task in wave]
    for task, future in zip(wave, requests, strict=True):
        task.update(future.result())
        record.add("submit", **task)


def sync_pg(pg, tasks):
    ids = [task["request_id"] for task in tasks]
    with pg.cursor(row_factory=dict_row) as cursor:
        rows = cursor.execute(SELECT_RUNS, (ids,)).fetchall()
    indexed = {str(row["request_id"]): row for row in rows}
    assert len(indexed) == len(rows), "duplicate Run for one request"
    for task in tasks:
        row = indexed.get(task["request_id"])
        task["committed"] = row is not None
        if row is None:
            continue
        claim, created, finished = row["first_claimed_at"], row["created_at"], row["finished_at"]
        ready = task.get("ready_at") or row["ready_at"]
        task.update(run_id=str(row["run_id"]), session_id=str(row["session_id"]),
                    tenant_id=str(row["tenant_id"]) if row["tenant_id"] else None,
                    run_status=row["status"], job_status=row["job_status"],
                    claim_count=row["claim_count"], created_at=created, ready_at=ready,
                    first_claimed_at=claim, finished_at=finished)
        if row["worker_id"]:
            task.update(worker_id=row["worker_id"], worker_boot_id=str(row["worker_boot_id"]),
                        execution_epoch=str(row["execution_epoch"]))
        if claim:
            task["queue_wait_ms"] = ms((claim - (ready or created)).total_seconds())
        if finished:
            task["terminal_status"] = row["status"]
            task["persist_to_terminal_ms"] = ms((finished - created).total_seconds())
    return indexed


def readback(api, url, redis, task, record):
    try:
        response = api.client.get(url + f'/v1/analysis/sessions/{task["session_id"]}/messages',
                                  headers=api.headers(api.actor_a))
        task["readback_status"] = response.status_code
        if response.status_code != 200:
            return
        packets = response.json()["packets"]
        answers = [row["event"]["payload"] for row in packets
                   if row["event"]["type"] == "message.upsert"
                   and row["event"]["payload"]["role"] == "assistant"]
        task["answer_matches"] = [
            (item["status"], item["content"]["text"]) for item in answers
        ] == [("completed", ANSWER)]
        task["redis_stream_entries"] = redis.xlen(RedisStream.key(task["run_id"]))
        task["readback_ok"] = task["answer_matches"] and task["redis_stream_entries"] > 0
        if task["readback_ok"]:
            task["submit_to_readback_ms"] = round(observe_time(record) - task["http_start_ms"], 3)
    except (httpx.HTTPError, ValueError, KeyError, TypeError) as error:
        task["readback_error"] = type(error).__name__


def update_measurements(api, pg, process, record, tasks):
    rows = sync_pg(pg, tasks)
    held = {row["runId"]: row for row in read_ledger(api.runtime.directory) if row["kind"] == "held"}
    leased = []
    for task in tasks:
        run_id = task["run_id"]
        row = rows.get(task["request_id"])
        if row and run_id in held:
            mark = held[run_id]
            task["boundary_agent_pid"] = mark["pid"]
            task["boundary_held_ms"] = ms((mark["monotonicNs"] - record.start) / 1e9)
            if (row["status"], row["job_status"]) == ("running", "leased") and "release_ms" not in task:
                assert mark["pid"] == process.pid
                leased.append(task)
    return leased


def release(api, task, record):
    (api.runtime.directory / f'release-{task["run_id"]}').touch(exist_ok=True)
    task["release_ms"] = observe_time(record)


def consume_batch(api, url, process, pg, redis, record, tasks, stage):
    deadline = time.monotonic() + WINDOW
    while time.monotonic() < deadline:
        leased = update_measurements(api, pg, process, record, tasks)
        if len(leased) == CONCURRENCY:
            waiting = [task for task in tasks if task.get("job_status") == "ready"]
            distinct = len({task["worker_id"] for task in leased}) == CONCURRENCY
            same_tenant = len({task["tenant_id"] for task in leased + waiting}) == 1
            sample = {"at_ms": observe_time(record),
                      "leased": [task["task"] for task in leased],
                      "worker_ids": [task["worker_id"] for task in leased],
                      "queued": [task["task"] for task in waiting],
                      "one_tenant": same_tenant}
            stage["overlap_samples"].append(sample)
            if distinct and same_tenant:
                stage["peak_distinct_slots"] = CONCURRENCY
            if distinct and same_tenant and len(waiting) == CONCURRENCY:
                stage["overlap_with_two_queued"] = True
            time.sleep(PAUSE_S)
            for task in leased:
                release(api, task, record)
        elif len(leased) == 1 and (
            time.monotonic() >= deadline - 3
            or sum(t["committed"] and not t.get("terminal_status") for t in tasks) == 1
        ):
            release(api, leased[0], record)
        for task in tasks:
            if task["terminal_status"] == "completed" and not task["readback_ok"]:
                readback(api, url, redis, task, record)
        if all(not task["committed"] or task["readback_ok"]
               or task["terminal_status"] in {"failed", "canceled"} for task in tasks):
            break
        time.sleep(0.05)
    # Do not leave fixture work held on an unexpected single-slot/timeout path.
    for task in tasks:
        if task["run_id"] and "release_ms" not in task:
            release(api, task, record)
    sync_pg(pg, tasks)
    ledger = read_ledger(api.runtime.directory)
    for task in tasks:
        if task["run_id"]:
            task["execution_finish_pids"] = [row["pid"] for row in ledger
                if row["kind"] == "finished" and row["runId"] == task["run_id"]]


def batch(api, url, model, process, pg, redis, record, stage, execute):
    stage.update(start_ms=observe_time(record), execution_expected=execute,
                 overlap_samples=[], overlap_with_two_queued=False, peak_distinct_slots=0)
    tasks = stage["tasks"]
    try:
        with ThreadPoolExecutor(max_workers=CONCURRENCY) as pool:
            for i in range(0, COUNT, CONCURRENCY):
                submit_wave(api, url, model, record, tasks[i:i + CONCURRENCY], pool)
        if execute:
            consume_batch(api, url, process, pg, redis, record, tasks, stage)
        else:
            sync_pg(pg, tasks)
        for task in tasks:
            if task["committed"]:
                if task["submit_status"] == 202 and (
                    task.get("response_run_id"), task.get("response_session_id")
                ) != (task["run_id"], task["session_id"]):
                    task["outcome"] = "response_persistence_mismatch"
                elif task["readback_ok"]:
                    task["outcome"] = "completed_readback"
                else:
                    task["outcome"] = task["terminal_status"] or "committed_not_terminal"
            elif task["submit_status"] == 202:
                task["outcome"] = "accepted_not_found"
            elif task.get("submit_error"):
                task["outcome"] = "transport_error_no_row_at_observation"
            else:
                task["outcome"] = "http_rejected_not_committed"
    finally:
        stage["end_ms"] = observe_time(record)
        elapsed = stage["end_ms"] - stage["start_ms"]
        shares = [min(a["http_end_ms"], b["http_end_ms"]) - max(a["http_start_ms"], b["http_start_ms"])
                  for a, b in zip(tasks[::2], tasks[1::2], strict=True)
                  if "http_end_ms" in a and "http_end_ms" in b]
        stage.update(requested=COUNT, attempted=sum("http_start_ms" in task for task in tasks),
                     client_http_concurrency=CONCURRENCY, http_pair_overlap_ms=shares,
                     accepted=sum(task["submit_status"] == 202 for task in tasks),
                     committed=sum(task["committed"] is True for task in tasks),
                     persistence_unknown=sum(task["committed"] is None for task in tasks),
                     claimed=sum(bool(task.get("claim_count")) for task in tasks),
                     completed=sum(task["terminal_status"] == "completed" for task in tasks),
                     read_back=sum(task["readback_ok"] for task in tasks), window_ms=round(elapsed, 3))
        stage["readbacks_per_second"] = round(stage["read_back"] * 1000 / elapsed, 3) if elapsed else None
        record.add("batch", **stage)


def assert_healthy_batch(stage, process):
    assert stage["overlap_with_two_queued"] and len(stage["http_pair_overlap_ms"]) == 2
    assert all(value > 0 for value in stage["http_pair_overlap_ms"])
    assert stage["read_back"] == COUNT and process.poll() is None
    assert all(task["outcome"] == "completed_readback" and task["submit_status"] == 202
               and task["claim_count"] == 1 and task["job_status"] == "done"
               and task["execution_finish_pids"] == [process.pid] for task in stage["tasks"])
    workers = {task["worker_id"] for task in stage["tasks"]}
    boots = {task["worker_boot_id"] for task in stage["tasks"]}
    assert len(workers) == CONCURRENCY and len(boots) == 1
    return workers, boots


def all_rejected(stage):
    return all(task["submit_status"] == 503 and task["committed"] is False for task in stage["tasks"])


def run(args, root, record, stages):
    fixture_env.ROOT = root
    with tempfile.TemporaryDirectory(prefix="compass-burst-private-") as folder:
        raw = Path(folder)
        try:
            with ExitStack() as stack, httpx.Client(timeout=3, trust_env=False) as client:
                runtime = fixture_env.IsolatedRuntime(stack, raw)
                runtime.environment.update(PYTHONDONTWRITEBYTECODE="1",
                                           COMPASS_RUNTIME_CONSUMER_SLOTS="2",
                                           COMPASS_RUNTIME_MAX_ACTIVE="2",
                                           COMPASS_RUNTIME_TENANT_ACTIVE="2")
                authz, _ = runtime.http("authz", "runtime_e2e_host:support")
                wait_until(lambda: client.get(authz + "/openapi.json").status_code == 200,
                           "authorization fixture unavailable", timeout=30, transient=(httpx.HTTPError,))
                url, process = runtime.http("agent", "probe_host:create_agent", factory=True,
                    ASSIGNMENT_FAULT=args.fault, COMPASS_WEB_AUTHZ_URL=authz + "/authorize")
                record.pid = process.pid
                record.add("agent_started", agent_pid=process.pid)
                wait_ready(client, url, 200, 45, startup=True)
                client.event_hooks["response"].append(
                    lambda response: record.request(response.request, response)
                    if response.request.url.path != SUBMIT else None)
                api = BusinessAPI(runtime, client)
                model = api.provider(url)
                api.publish_initial_prompts(url)
                with psycopg.connect(runtime.owner, autocommit=True, connect_timeout=3,
                                     options="-c statement_timeout=7000") as pg, Redis.from_url(
                    runtime.environment["COMPASS_REDIS_URL"],
                    password=runtime.environment["COMPASS_REDIS_PASSWORD"], socket_timeout=2,
                    socket_connect_timeout=2,
                ) as redis:
                    record.add("isolated_dependencies", pg_version=pg.info.server_version,
                               redis_version=redis.info("server")["redis_version"],
                               postgres_image=fixture_env.POSTGRES, redis_image=fixture_env.REDIS)

                    def phase(name, execute):
                        record.phase = name
                        batch(api, url, model, process, pg, redis, record, stages[name], execute)
                        if name == "degraded":
                            record.phase = "fault"

                    assert_live(client, url, pg, redis, process, record)
                    phase("normal", True)
                    record.phase = "fault"
                    recovered = fault_window(args, api, url, model, process, pg, redis, record,
                                             lambda: phase("degraded", False))
                    phase("after_fault", recovered)
                    assert_live(client, url, pg, redis, process, record)
                    before = assert_healthy_batch(stages["normal"], process)
                    if recovered:
                        assert assert_healthy_batch(stages["after_fault"], process) == before
                    if not all_rejected(stages["degraded"]):
                        return "unexpected_degraded_admission"
                    if not recovered:
                        return "recovery_timeout" if all_rejected(stages["after_fault"]) else "inconsistent_timeout_admission"
                    return "passed"
        finally:
            sanitize_directory(raw, record.output, record)


def git(root, *args):
    return subprocess.check_output(["git", "-C", str(root), *args], timeout=15)


def check_source(root, label):
    from compass_agent import runtime

    service = root / "apps/agent/src/compass_agent/runtime/durable_service.py"
    if Path(runtime.__file__).resolve().parent != service.parent:
        raise ValueError("PYTHONPATH does not resolve the selected Agent source tree")
    commit = FIXED[label]
    if git(root, "rev-parse", "HEAD").decode().strip() != commit:
        raise ValueError(f"selected source tree must be exactly {commit}")
    if git(root, "status", "--porcelain", "--untracked-files=all", "--", "apps/agent"):
        raise ValueError("selected Agent source tree differs from its commit")
    return commit, hashlib.sha256(service.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--label", choices=FIXED, required=True)
    parser.add_argument("--fault", choices=("terminate", "heartbeat-sql"), required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--recovery-timeout", type=float, default=7)
    args = parser.parse_args()
    output = args.out.resolve()
    if not output.is_relative_to(HERE) or output == HERE or output.exists():
        parser.error("--out must be a new subdirectory of the burst fixture directory")
    if not 1 <= args.recovery_timeout <= 20:
        parser.error("--recovery-timeout must be within 1..20 s")
    output.mkdir(parents=True)
    root = Path.cwd().resolve()
    record = Evidence(output)
    stages = make_stages()
    metadata = dict(label=args.label, fault=args.fault, expected_git_head=FIXED[args.label],
                    started_utc=datetime.now(UTC).isoformat(), source_git_head=None,
                    recovery_timeout_seconds=args.recovery_timeout, runs_per_stage=COUNT,
                    client_http_concurrency=CONCURRENCY, consumer_slots=CONCURRENCY,
                    tenant_active_limit=CONCURRENCY, healthy_measurement_window_seconds=WINDOW,
                    controlled_pair_hold_seconds=PAUSE_S,
                    fixture_sha256={path.name: hashlib.sha256(path.read_bytes()).hexdigest()
                                    for path in sorted(HERE.glob("*.py"))})
    try:
        metadata["source_git_head"], metadata["runtime_sha256"] = check_source(root, args.label)
        record.add("metadata", **metadata)
        outcome = run(args, root, record, stages)
    except Exception as error:
        record.add("fixture_or_assertion_error", error_type=type(error).__name__, frames=[
            f"{Path(item.filename).name}:{item.lineno}:{item.name}"
            for item in traceback.extract_tb(error.__traceback__)
        ])
        outcome = "error"
    record.add("outcome", result=outcome)
    payload = dict(**metadata, outcome=outcome, stages=stages, timeline=record.timeline)
    (output / "result.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str)
                                       + "\n", encoding="utf-8")
    print(f"{args.label}/{args.fault}: {outcome}")
    return {"passed": 0, "recovery_timeout": 2}.get(outcome, 1)


if __name__ == "__main__":
    raise SystemExit(main())
