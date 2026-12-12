"""Run the same HTTP/PG/Redis owner-recovery experiment from either source tree."""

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
from uuid import uuid4

import httpx
import psycopg
import runtime_e2e_env as fixture_env
from compass_agent.runtime.deployment import LEGACY_OWNER_LOCK
from compass_agent.runtime.redis_stream import RedisStream
from psycopg.rows import dict_row
from redis import Redis
from runtime_e2e import OWNER_LOCK_ROWS, BusinessAPI, wait_until

HERE = Path(__file__).resolve().parent
ANSWER = "验收汇总金额 380 分。"


def sanitize_directory(raw, out, evidence):
    """Do not copy raw log lines, URLs, response bodies, exceptions, or headers."""
    agent = raw / "agent.log"
    if agent.exists():
        lines = agent.read_text(errors="replace").splitlines()
        patterns = (
            "runtime.owner_heartbeat_failed",
            "runtime.owner_close_failed",
            "runtime.owner_dbapi_close_failed",
            "runtime.owner_unlock_failed",
            "runtime.readiness_unavailable",
            "run.claimed",
            "run.consumer_failed",
            "Application startup complete",
            "Application shutdown complete",
        )
        summary = {name: sum(name in line for line in lines) for name in patterns}
        evidence.add("agent_log_summary", agent_pid=evidence.pid, counts=summary)
    for row in read_ledger(raw):
        if row.get("kind") in {"calculated", "held", "finished"}:
            evidence.add(
                "execution_ledger",
                kind=row["kind"],
                agent_pid=row["pid"],
                run_id=row["runId"],
            )


def read_ledger(raw):
    ledger = raw / "execution.jsonl"
    return (
        [json.loads(line) for line in ledger.read_text().splitlines()]
        if ledger.exists()
        else []
    )


class Evidence:
    def __init__(self, output):
        self.output = output
        self.start = time.monotonic_ns()
        self.timeline = []
        self.pid = None
        self.phase = "setup"

    def add(self, event, **data):
        row = {
            "event": event,
            "phase": self.phase,
            "elapsed_ms": round((time.monotonic_ns() - self.start) / 1e6, 3),
            **data,
        }
        self.timeline.append(row)
        with (self.output / "redacted.jsonl").open("a", encoding="utf-8") as log:
            log.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
        return row

    def request(self, req, response):
        # Only Agent and the isolated stub are contacted. No query/headers/body.
        self.add(
            "http", method=req.method, path=req.url.path, status=response.status_code
        )


def wait_ready(client, url, status, timeout, *, startup=False):
    def check():
        response = client.get(url + "/readyz")
        return response if response.status_code == status else None

    return wait_until(
        check,
        f"readiness {status} not observed",
        timeout=timeout,
        transient=(httpx.HTTPError,) if startup else (),
    )


def assert_live(client, url, pg, redis, process, record):
    http = client.get(url + "/healthz").status_code
    pg_alive = pg.execute("SELECT 1").fetchone() == (1,)
    redis_alive = redis.ping() is True
    same_process = process.poll() is None
    record.add(
        "dependency_probe",
        agent_pid=process.pid,
        process_alive=same_process,
        pg_select_one=pg_alive,
        redis_ping=redis_alive,
        health_status=http,
    )
    assert http == 200 and pg_alive and redis_alive and same_process


def execute_run(api, url, model, process, redis, record):
    started = time.monotonic()
    submitted = api.submit(url, api.actor_a, model)
    run_id = submitted["runId"]
    session_id = submitted["sessionId"]
    record.add("submitted", run_id=run_id, session_id=session_id)
    api.held(run_id, process)
    claim = api.status(run_id, "running", "leased")
    assert (
        claim["claim_count"] == 1 and claim["worker_boot_id"] and process.poll() is None
    )
    record.add(
        "claimed",
        run_id=run_id,
        agent_pid=process.pid,
        status=claim["status"],
        job_status=claim["job_status"],
        claim_count=claim["claim_count"],
        worker_boot_id=str(claim["worker_boot_id"]),
        execution_epoch=claim["execution_epoch"],
    )
    (api.runtime.directory / f"release-{run_id}").touch()
    ended = api.status(run_id, "completed", "done")
    assert ended["claim_count"] == 1
    assert ended["worker_boot_id"] in (None, claim["worker_boot_id"])
    record.add(
        "terminal",
        run_id=run_id,
        status=ended["status"],
        job_status=ended["job_status"],
        claim_count=ended["claim_count"],
    )
    assert [row["pid"] for row in api.audit(run_id, "finished")] == [process.pid]
    api.result(url, session_id)
    events = redis.xlen(RedisStream.key(run_id))
    assert events > 0 and process.poll() is None
    elapsed = time.monotonic() - started
    record.add(
        "readback",
        run_id=run_id,
        session_id=session_id,
        agent_pid=process.pid,
        answer=ANSWER,
        redis_stream_entries=events,
        submit_to_readback_ms=round(elapsed * 1000, 3),
    )
    return str(claim["worker_boot_id"])


def fault_window(args, api, url, model, process, pg, redis, record):
    client = api.client

    def locks():
        with pg.cursor(row_factory=dict_row) as cursor:
            return cursor.execute(
                "SELECT pid, mode, granted " + OWNER_LOCK_ROWS, (LEGACY_OWNER_LOCK,)
            ).fetchall()

    [owner] = locks()
    assert owner["mode"] == "ShareLock" and owner["granted"]
    record.add(
        "original_owner", agent_pid=process.pid, backend_pid=owner["pid"], locks=[owner]
    )
    # TC-01 exclusive contender forces an observable unready window. For the SQL
    # error case a hung original owner may prevent the contender from ever winning.
    with (
        psycopg.connect(
            api.runtime.owner, autocommit=True, connect_timeout=3
        ) as blocker,
        ThreadPoolExecutor(max_workers=1) as executor,
    ):
        blocker.execute("SET statement_timeout = '20s'")
        granted = {
            "pid": blocker.info.backend_pid,
            "mode": "ExclusiveLock",
            "granted": True,
        }
        acquisition = executor.submit(
            blocker.execute, "SELECT pg_advisory_lock(%s::bigint)", (LEGACY_OWNER_LOCK,)
        )
        try:
            waiting = {**granted, "granted": False}
            wait_until(
                lambda: waiting in locks(), "exclusive lock did not queue", timeout=4
            )
            record.add("blocker_queued", locks=locks())
            record.add("fault_begin", fault=args.fault, target_backend_pid=owner["pid"])
            if args.fault == "terminate":
                terminated = pg.execute(
                    "SELECT pg_terminate_backend(pid, 5000) "
                    + OWNER_LOCK_ROWS
                    + " AND pid=%s AND mode='ShareLock' AND granted",
                    (LEGACY_OWNER_LOCK, owner["pid"]),
                ).fetchone()
                assert terminated == (True,)
                record.add("terminated", backend_pid=owner["pid"])
            else:
                path = api.runtime.directory / "heartbeat-target"
                pending = path.with_suffix(".tmp")
                pending.write_text(str(owner["pid"]))
                pending.replace(path)

                def heartbeat_error():
                    return next(
                        (
                            row
                            for row in read_ledger(api.runtime.directory)
                            if row["kind"] == "heartbeat_error"
                        ),
                        None,
                    )

                row = wait_until(
                    heartbeat_error, "heartbeat SQL error was not observed", timeout=8
                )
                assert row["pid"] == process.pid and row["backendPid"] == owner["pid"]
                assert row["sqlstate"] == "22012" and row["invalidated"] is False
                record.add(
                    "heartbeat_error",
                    agent_pid=row["pid"],
                    backend_pid=row["backendPid"],
                    sqlstate=row["sqlstate"],
                    invalidated=row["invalidated"],
                    since_start_ms=round((row["monotonicNs"] - record.start) / 1e6, 3),
                )

            unavailable = wait_ready(client, url, 503, 8)
            assert unavailable.json()["detail"] == "Runtime dependencies unavailable"
            assert_live(client, url, pg, redis, process, record)
            if args.fault == "terminate":
                acquisition.result(timeout=6)
            else:
                try:
                    acquisition.result(timeout=3)
                except TimeoutError:
                    pass
            rows = locks()
            record.add(
                "degraded_locks",
                locks=rows,
                blocker_granted=granted in rows,
                old_owner_still_granted=owner in rows,
            )
        finally:
            if not acquisition.done():
                pg.execute("SELECT pg_cancel_backend(%s)", (granted["pid"],))
    record.add("blocker_released", backend_pid=granted["pid"])
    record.phase = "recover"
    try:
        wait_ready(client, url, 200, args.recovery_timeout)
    except AssertionError:
        record.add(
            "recovery_timeout",
            seconds=args.recovery_timeout,
            locks=locks(),
            old_owner_alive=pg.execute(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=%s)",
                (owner["pid"],),
            ).fetchone()[0],
        )
        assert_live(client, url, pg, redis, process, record)
        # Keep the same fault and process. Attempt one admission to discriminate
        # probe-only failures from a user-visible failure to admit work.
        with_attempt = {
            "requestId": str(uuid4()),
            "question": "lesson20-ci:hold",
            "selection": model,
        }
        response = client.post(
            url + "/v1/analysis/sessions/submit",
            json=with_attempt,
            headers=api.headers(api.actor_a),
        )
        record.add(
            "submit_while_unready",
            status=response.status_code,
            run_id=response.json().get("runId")
            if response.status_code == 202
            else None,
        )
        return False

    [replacement] = locks()
    assert replacement["mode"] == "ShareLock" and replacement["granted"]
    assert replacement["pid"] != owner["pid"]
    old_alive = pg.execute(
        "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=%s)", (owner["pid"],)
    ).fetchone()[0]
    record.add(
        "replacement_owner",
        agent_pid=process.pid,
        backend_pid=replacement["pid"],
        old_backend_pid=owner["pid"],
        old_backend_alive=old_alive,
        locks=[replacement],
    )
    assert not old_alive
    assert_live(client, url, pg, redis, process, record)
    return True


def batch(args, api, url, model, process, redis, record):
    marks = len(record.timeline)
    started = time.monotonic()
    workers = []
    try:
        for _ in range(args.runs):
            workers.append(execute_run(api, url, model, process, redis, record))
    finally:
        events = record.timeline[marks:]
        elapsed = time.monotonic() - started
        record.add(
            "batch",
            requested=args.runs,
            submitted=sum(row["event"] == "submitted" for row in events),
            claimed=sum(row["event"] == "claimed" for row in events),
            completed=sum(row["event"] == "terminal" for row in events),
            read_back=len(workers),
            window_ms=round(elapsed * 1000, 3),
            readbacks_per_second=round(len(workers) / elapsed, 3),
            concurrency=1,
        )
    assert len(set(workers)) == 1
    return workers[0]


def run(args, root, record):
    fixture_env.ROOT = root
    with tempfile.TemporaryDirectory(prefix="private-", dir=record.output) as folder:
        raw = Path(folder)
        try:
            with (
                ExitStack() as stack,
                httpx.Client(timeout=5, trust_env=False) as client,
            ):
                client.event_hooks["response"].append(
                    lambda res: record.request(res.request, res)
                )
                runtime = fixture_env.IsolatedRuntime(stack, raw)
                runtime.environment["PYTHONDONTWRITEBYTECODE"] = "1"
                authz, _ = runtime.http("authz", "runtime_e2e_host:support")
                wait_until(
                    lambda: client.get(authz + "/openapi.json").status_code == 200,
                    "authorization substitute could not start",
                    timeout=30,
                    transient=(httpx.HTTPError,),
                )
                url, process = runtime.http(
                    "agent",
                    "probe_host:create_agent",
                    factory=True,
                    ASSIGNMENT_FAULT=args.fault,
                    COMPASS_WEB_AUTHZ_URL=authz + "/authorize",
                )
                record.pid = process.pid
                record.add("agent_started", agent_pid=process.pid)
                wait_ready(client, url, 200, 45, startup=True)
                api = BusinessAPI(runtime, client)
                model = api.provider(url)
                api.publish_initial_prompts(url)
                with (
                    psycopg.connect(
                        runtime.owner, autocommit=True, connect_timeout=3
                    ) as pg,
                    Redis.from_url(
                        runtime.environment["COMPASS_REDIS_URL"],
                        password=runtime.environment["COMPASS_REDIS_PASSWORD"],
                        socket_timeout=2,
                    ) as redis,
                ):
                    record.add(
                        "isolated_dependencies",
                        pg_version=pg.info.server_version,
                        redis_version=redis.info("server")["redis_version"],
                        postgres_image=fixture_env.POSTGRES,
                        redis_image=fixture_env.REDIS,
                    )
                    record.phase = "normal"
                    assert_live(client, url, pg, redis, process, record)
                    worker_before = batch(args, api, url, model, process, redis, record)
                    record.phase = "fault"
                    recovered = fault_window(
                        args, api, url, model, process, pg, redis, record
                    )
                    record.phase = "after_fault"
                    if not recovered:
                        record.add(
                            "batch",
                            requested=args.runs,
                            submitted=0,
                            claimed=0,
                            completed=0,
                            read_back=0,
                            window_ms=None,
                            readbacks_per_second=None,
                            concurrency=1,
                            skipped="readiness_never_recovered",
                        )
                        return "recovery_timeout"
                    assert (
                        batch(args, api, url, model, process, redis, record)
                        == worker_before
                    )
                    return "passed"
        finally:
            sanitize_directory(raw, record.output, record)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out", type=Path, required=True, help="New directory below the HTTP harness"
    )
    parser.add_argument("--label", required=True, choices=("original", "minimal"))
    parser.add_argument(
        "--fault", choices=("terminate", "heartbeat-sql"), required=True
    )
    parser.add_argument(
        "--runs", type=int, default=3, help="Sequential sample size per stage"
    )
    parser.add_argument("--recovery-timeout", type=float, default=7)
    args = parser.parse_args()
    if not 1 <= args.runs <= 10 or not 1 <= args.recovery_timeout <= 60:
        parser.error("require 1..10 runs and 1..60 seconds recovery timeout")
    root = Path.cwd().resolve()
    service = root / "apps/agent/src/compass_agent/runtime/durable_service.py"
    # Verify dependency resolution, and keep artifacts inside authorized staging area.
    import compass_agent.runtime as runtime_module

    assert Path(runtime_module.__file__).resolve().parent == service.parent
    output = args.out.resolve()
    if not output.is_relative_to(HERE) or output == HERE:
        parser.error("--out must be a new subdirectory of the harness directory")
    output.mkdir(parents=True)
    record = Evidence(output)
    source_hash = hashlib.sha256(service.read_bytes()).hexdigest()
    source_tree = None
    if (root / ".git").exists():
        source_tree = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=root, text=True
        ).strip()
    metadata = {
        "fixture_revision": "315fe5d79f5ec1d932519ee6d1ad6d6170c5abd2",
        "intended_source_baseline": "98bda8b366dcb99a4c3b11445e6615674d2ded0d",
        "source_git_head": source_tree,
        "runtime_sha256": source_hash,
        "label": args.label,
        "fault": args.fault,
        "wall_start_utc": datetime.now(UTC).isoformat(),
        "runs_per_batch": args.runs,
        "recovery_timeout_seconds": args.recovery_timeout,
        "model": "ProviderFixture transport and ControlledExecutor (no remote inference)",
        "authorization": "Isolated HTTP support fixture, grants access only in synthetic experiment",
    }
    record.add("metadata", **metadata)
    try:
        outcome = run(args, root, record)
    except Exception as error:
        record.add(
            "failure",
            error_type=type(error).__name__,
            frames=[
                f"{Path(f.filename).name}:{f.lineno}:{f.name}"
                for f in traceback.extract_tb(error.__traceback__)
            ],
        )
        outcome = "error"
    record.add("outcome", result=outcome)
    (output / "result.json").write_text(
        json.dumps(
            {**metadata, "outcome": outcome, "timeline": record.timeline},
            ensure_ascii=False,
            indent=2,
            default=str,
        )
        + "\n",
        encoding="utf-8",
    )
    print(f"{args.label}/{args.fault}: {outcome}")
    return {"passed": 0, "recovery_timeout": 2, "error": 1}[outcome]


if __name__ == "__main__":
    raise SystemExit(main())
