"""Run the same HTTP/PG/Redis owner-recovery experiment from either source tree."""

import json
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import psycopg
from compass_agent.runtime.deployment import LEGACY_OWNER_LOCK
from psycopg.rows import dict_row
from runtime_e2e import OWNER_LOCK_ROWS, wait_until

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


def fault_window(args, api, url, model, process, pg, redis, record, degraded_batch):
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
            degraded_batch()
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
