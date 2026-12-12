#!/usr/bin/env python3
"""Compare the actual DurableRuntime owner lifecycle against a disposable PostgreSQL."""

import argparse
import asyncio
import hashlib
import importlib
import importlib.metadata
import inspect
import json
import logging
import os
import platform
import re
import statistics
import subprocess
import sys
import threading
from collections import Counter
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

WAIT = 3.0
SOURCE_FILE = "apps/agent/src/compass_agent/runtime/durable_service.py"
LOCKS = """
SELECT pid, mode, granted FROM pg_locks
WHERE locktype='advisory' AND objsubid=1 AND ((classid::bigint << 32) | objid::bigint)=%s
AND database=(SELECT oid FROM pg_database WHERE datname=current_database()) ORDER BY pid
"""


def ms(start):
    return round((perf_counter() - start) * 1000, 3)


async def until(condition, timeout=WAIT):
    deadline = perf_counter() + timeout
    while True:
        value = condition()
        if value or perf_counter() >= deadline:
            return value
        await asyncio.sleep(0.015)


def code(error):
    return getattr(error, "code", type(error).__name__)


def sqlstate(error):
    return getattr(getattr(error, "orig", error), "sqlstate", None)


class Trial:
    def __init__(self, db, sources, case, mode):
        self.db, self.src, self.case, self.mode = db, sources, case, mode
        self.started = perf_counter()
        self.checks, self.observed, self.events = {}, {}, []
        self.errors, self.logs = Counter(), Counter()
        self.runtimes, self.fault_connections = [], []
        self.tag = "owner_eval_" + uuid4().hex
        # Deliberate 1-slot pressure exposes whether the owner has consumed a business slot.
        self.engine = db.create_engine(
            db.url, pool_size=1, max_overflow=0, pool_timeout=0.20,
            connect_args={"application_name": self.tag, "connect_timeout": 3,
                          "options": "-c statement_timeout=2500"},
        )
        db.event.listen(self.engine, "handle_error", self.db_error)

    def db_error(self, context):
        self.errors["db:" + str(sqlstate(context.original_exception) or "driver")] += 1

    def mark(self, name):
        self.events.append({"event": name, "at_ms": ms(self.started)})

    def check(self, key, condition):
        self.checks[key] = bool(condition)
        return condition

    def runtime(self, engine=None):
        # Initialize only composition state needed by unmodified owner methods; no API startup,
        # real Redis, migrations, scheduler, contextops, Goal processing or Run execution.
        runtime = self.src.cls.__new__(self.src.cls)
        runtime.owner = runtime._owner_dbapi = None
        runtime.owner_healthy = runtime.closing = runtime.recovered = False
        runtime.ticker = runtime.progress_ticker = runtime.goal_ticker = None
        runtime.stop_consumers = asyncio.Event()
        runtime.tasks, runtime.controls, runtime.sinks = {}, {}, {}
        runtime.consumers = []
        runtime.boot_id = uuid4()
        runtime.store = SimpleNamespace(
            engine=engine or self.engine, distributed=self.mode == "shared", ready=False,
            private=SimpleNamespace(key=True, seal=lambda *_: None), scheduler=None, contextops=None,
        )

        async def recover():
            self.mark("recovery_stub")
            runtime.recovered = True

        def stop(reason):
            self.mark("control_stop:" + reason)

        runtime.controls[uuid4()] = SimpleNamespace(request_stop=stop)
        runtime.streams = SimpleNamespace(ready=self.step("redis_ready_stub"),
                                          close=self.step("redis_close_stub"))
        runtime.publisher = SimpleNamespace(tick=self.step("publisher_tick_stub"),
                                            close=self.step("publisher_close_stub"))
        runtime.hitl = SimpleNamespace(expire=lambda: None)
        runtime.check_policy = lambda: None
        runtime.recover, runtime.recover_distributed = recover, self.step("distributed_stub")
        self.runtimes.append(runtime)
        return runtime

    def step(self, name):
        async def stub():
            self.mark(name)
        return stub

    def locks(self):
        return self.db.inspector.execute(LOCKS, (self.src.key,)).fetchall()

    def owned_locks(self):
        return [row for row in self.locks() if row[0] in self.sessions()]

    def sessions(self):
        rows = self.db.inspector.execute(
            "SELECT pid FROM pg_stat_activity WHERE datname=current_database() "
            "AND application_name=%s", (self.tag,),
        ).fetchall()
        return [row[0] for row in rows]

    def pid(self, runtime):
        return runtime.owner.connection.dbapi_connection.info.backend_pid

    def state(self, runtime):
        try:
            runtime.require_owner()
        except self.src.model_error:
            admitted = False
        else:
            admitted = True
        return {"ready": runtime.store.ready, "admitted": admitted,
                "has_owner": runtime.owner is not None, "recovered": runtime.recovered}

    @contextmanager
    def injection(self, predicate, action):
        # do_execute runs inside SQLAlchemy's DBAPI error boundary, unlike before_cursor_execute.
        def execute(cursor, statement, params, context):
            if predicate(statement):
                # Keep the facade alive until measurements finish; do not let GC mask a leak.
                if context.root_connection not in self.fault_connections:
                    self.fault_connections.append(context.root_connection)
                action(cursor, statement, params)
        self.db.event.listen(self.engine, "do_execute", execute)
        try:
            yield
        finally:
            self.db.event.remove(self.engine, "do_execute", execute)

    async def invoke(self, awaitable, stage):
        try:
            await awaitable
            return {"status": "returned"}
        except asyncio.CancelledError:
            return {"status": "cancelled"}
        except Exception as error:
            self.errors["raised:" + stage + ":" + code(error)] += 1
            return {"status": "raised", "error": code(error), "sqlstate": sqlstate(error)}

    async def stop(self, runtime):
        self.observed["close"] = await self.invoke(runtime.close(), "close")
        self.check("close_returned", self.observed["close"]["status"] == "returned")
        self.check("readiness_revoked_and_owner_cleared", self.state(runtime) == {
            "ready": False, "admitted": False, "has_owner": False, "recovered": runtime.recovered,
        })
        # The historical pair has no publisher.close; Redis closure is common to both.
        self.check("downstream_cleanup_called", self.count("redis_close_stub") == 1)
        self.check("lock_released", not self.locks())

    def count(self, name):
        return sum(event["event"] == name for event in self.events)

    async def closed_backend(self, pid):
        closed = await until(lambda: pid not in self.sessions(), timeout=0.35)
        self.check("physical_backend_closed", closed)
        return closed

    async def normal(self):
        rt = self.runtime()
        await rt.start()
        state = self.state(rt)
        self.observed["after_start"] = state
        self.check("ready_owner_admits", all(state.values()))
        if not state["has_owner"]:
            return
        pid = self.pid(rt)
        self.observed["owner_pid"] = pid
        mode = "ShareLock" if self.mode == "shared" else "ExclusiveLock"
        self.check("matching_granted_lock", self.locks() == [(pid, mode, True)])
        self.observed["pool_slots_held"] = self.engine.pool.checkedout()
        try:
            with self.engine.connect() as business:
                business_pid = business.exec_driver_sql("SELECT pg_backend_pid()").scalar_one()
        except Exception as error:
            self.errors["raised:business:" + code(error)] += 1
            business_pid = None
        self.observed["business_pid"] = business_pid
        self.check("business_query_independent_under_one_slot", business_pid not in {None, pid})
        await self.stop(rt)
        await self.closed_backend(pid)

    async def contention(self):
        rt = self.runtime()
        with self.db.connect("owner_eval_blocker") as blocker:
            blocker.execute("SELECT pg_advisory_lock(%s::bigint)", (self.src.key,))
            await rt.start()
            self.observed["while_blocked"] = self.state(rt)
            self.check("blocked_not_ready_or_admitted", not any(self.state(rt).values()))
            self.check("pool_reclaimed", self.engine.pool.checkedout() == 0)
            self.check("no_app_lock", not self.owned_locks())
            self.check("expected_contention_signal", self.logs["runtime.readiness_unavailable"] == 1)
        recovery_started = perf_counter()
        self.check("recovered_after_blocker_release", await until(lambda: all(self.state(rt).values())))
        self.observed["recovery_ms"] = ms(recovery_started)
        await self.stop(rt)

    async def acquire_sql_error(self):
        rt = self.runtime()
        fault_sessions = []

        def inject(cursor, statement, params):
            fault_sessions.append(cursor.connection.info.backend_pid)
            # Acquire for real, then return server SQLSTATE 22012 before the caller can see success.
            cursor.execute(statement, params)
            if cursor.fetchone() != (True,):
                raise RuntimeError("isolated test key unexpectedly held")
            cursor.execute("SELECT 1 / 0")

        with self.injection(lambda stmt: "pg_try_advisory_lock" in stmt, inject):
            self.observed["acquire"] = await self.invoke(asyncio.to_thread(rt.acquire_owner), "acquire")
        result = self.observed["acquire"]
        self.check("injected_sqlstate_observed", result.get("sqlstate") == "22012")
        self.check("unavailable_after_exception", not any(self.state(rt).values()))
        self.check("pool_reclaimed", self.engine.pool.checkedout() == 0)
        self.observed["fault_owner_pids"] = fault_sessions
        self.observed["locks_after_fault"] = self.locks()
        self.check("uncertain_lock_discarded", await until(lambda: not self.locks(), timeout=0.35))
        if fault_sessions:
            await self.closed_backend(fault_sessions[0])
        recovery_started = perf_counter()
        if not self.locks():
            await rt.start()
            self.check("reacquires_after_exception_without_external_cleanup", all(self.state(rt).values()))
            self.observed["recovery_ms"] = ms(recovery_started)
            await self.stop(rt)
        else:
            self.check("reacquires_after_exception_without_external_cleanup", False)
            self.observed["recovery_ms"] = None

    async def heartbeat(self, disconnect):
        rt = self.runtime()
        await rt.start()
        self.check("started", all(self.state(rt).values()))
        old_pid = self.pid(rt)
        self.observed["old_pid"] = old_pid
        if disconnect:
            # Queue an exclusive waiter before killing the owned backend so readiness loss is observable.
            with self.db.connect("owner_eval_blocker") as blocker:
                blocker_pid = blocker.info.backend_pid
                blocker.execute("SET statement_timeout='8s'")
                pending = asyncio.create_task(asyncio.to_thread(
                    blocker.execute, "SELECT pg_advisory_lock(%s::bigint)", (self.src.key,),
                ))
                try:
                    waiting = await until(lambda: (blocker_pid, "ExclusiveLock", False) in self.locks())
                    if not self.check("blocker_queued", waiting):
                        return
                    fault_started = perf_counter()
                    killed = self.db.inspector.execute(
                        "SELECT pg_terminate_backend(pid, 2000) FROM pg_stat_activity "
                        "WHERE pid=%s AND datname=current_database() AND application_name=%s",
                        (old_pid, self.tag),
                    ).fetchone()
                    self.check("terminated_tracked_owner", killed == (True,))
                    await pending
                    await self.assert_unready(rt, fault_started)
                finally:
                    if not pending.done():
                        blocker.cancel()
                    await asyncio.gather(pending, return_exceptions=True)
        else:
            def inject(cursor, _statement, _params):
                if cursor.connection.info.backend_pid == old_pid:
                    cursor.execute("SELECT 1 / 0")
            with self.injection(lambda stmt: stmt.strip() == "SELECT 1", inject):
                await self.assert_unready(rt, perf_counter())
                self.check("non_disconnect_fault_keeps_real_connection_until_discard",
                           self.errors["db:22012"] > 0)
                await self.closed_backend(old_pid)
        recovery_started = perf_counter()
        restored = await until(lambda: all(self.state(rt).values()) and self.pid(rt) != old_pid)
        self.observed["recovery_ms"] = ms(recovery_started)
        self.check("same_runtime_new_owner_and_ready", restored)
        self.observed["after_recovery"] = self.state(rt)
        if restored:
            self.observed["replacement_pid"] = self.pid(rt)
            self.check("recovery_callback_reentered", self.count("recovery_stub") >= 2)
        else:
            self.check("recovery_callback_reentered", False)
        await self.stop(rt)

    async def assert_unready(self, rt, started):
        degraded = await until(lambda: not rt.store.ready and not rt.owner_healthy)
        self.observed["fault_to_unready_ms"] = ms(started)
        self.observed["under_fault"] = self.state(rt)
        self.check("readiness_and_admission_fenced", degraded and not self.state(rt)["admitted"])
        self.check("active_control_stop_requested_before_recovery",
                   self.count("control_stop:shutdown") > 0)

    async def release(self, unconfirmed):
        rt = self.runtime()
        await rt.start()
        self.check("started", all(self.state(rt).values()))
        pid = self.pid(rt)
        self.observed["owner_pid"] = pid

        def inject(cursor, statement, params):
            self.mark("unlock_injected")
            self.observed["unlock_sql"] = statement
            if unconfirmed:
                # First real unlock succeeds; the same real function invoked again returns false.
                cursor.execute(statement, params)
                self.observed["first_unlock"] = cursor.fetchone()[0]
            else:
                # The owner lock is still held when PostgreSQL rejects the injected expression.
                cursor.execute("SELECT 1 / 0")

        with self.injection(lambda stmt: "pg_advisory_unlock" in stmt, inject):
            await self.stop(rt)
        self.check("expected_fault_observed", self.count("unlock_injected") == 1 and (
            self.observed.get("first_unlock") is True if unconfirmed else self.errors["db:22012"] == 1
        ))
        self.check("mode_correct", ("unlock_shared" in self.observed.get("unlock_sql", "")) == (
            self.mode == "shared"
        ))
        self.check("bounded_unlock_warning", self.logs["runtime.owner_unlock_failed"] == 1)
        await self.closed_backend(pid)

    async def cancel(self, startup):
        rt = self.runtime()
        if not startup:
            await rt.start()
            self.check("started", all(self.state(rt).values()))
        entered, go, exited = asyncio.Event(), threading.Event(), asyncio.Event()
        acquire_exited = asyncio.Event()
        loop = asyncio.get_running_loop()
        gated = []
        if startup:
            original = rt.acquire_owner

            def tracked_acquire():
                try:
                    return original()
                finally:
                    loop.call_soon_threadsafe(acquire_exited.set)

            rt.acquire_owner = tracked_acquire
        is_target = (lambda stmt: "pg_try_advisory_lock" in stmt) if startup else (
            lambda stmt: stmt.strip() == "SELECT 1"
        )

        def gate(_conn, cursor, statement, _params, _context, _many):
            if "pg_advisory_unlock" in statement:
                self.mark("unlock_entered")
            if is_target(statement) and not gated:
                gated.append(cursor.connection.info.backend_pid)
                self.mark("owner_sql_gated")
                loop.call_soon_threadsafe(entered.set)
                if not go.wait(6):
                    raise RuntimeError("probe gate timed out")
                self.mark("owner_sql_gate_released")

        def after(_conn, _cursor, statement, _params, _context, _many):
            if is_target(statement) and gated and not exited.is_set():
                self.mark("owner_sql_completed")
                loop.call_soon_threadsafe(exited.set)

        for name, handler in (("before_cursor_execute", gate), ("after_cursor_execute", after)):
            self.db.event.listen(self.engine, name, handler)
        task = asyncio.create_task(rt.start()) if startup else None
        try:
            await asyncio.wait_for(entered.wait(), WAIT)
            if not startup:
                task = asyncio.create_task(rt.close())
                await asyncio.wait_for(rt.stop_consumers.wait(), WAIT)
                await asyncio.sleep(0.04)
            self.observed["cancel_requests_accepted"] = []
            # Explicit turns ensure repeated cancel is delivered while the worker is blocked.
            for _ in range(2):
                self.observed["cancel_requests_accepted"].append(task.cancel())
                await asyncio.sleep(0.04)
            self.observed["while_sql_gated"] = {
                "task_done": task.done(), "unlock_entered": self.count("unlock_entered"),
                "ready": rt.store.ready, "locks": self.locks(),
            }
            self.check("waits_for_owner_sql_despite_cancellation", not task.done())
            self.check("no_early_unlock_or_ready", not self.count("unlock_entered") and not rt.store.ready)
        finally:
            go.set()
            if task is not None:
                self.observed["cancel_outcome"] = await self.invoke(task, "cancel_target")
            try:
                await asyncio.wait_for(exited.wait(), WAIT)
                if startup:
                    await asyncio.wait_for(acquire_exited.wait(), WAIT)
            finally:
                for name, handler in (("before_cursor_execute", gate), ("after_cursor_execute", after)):
                    self.db.event.remove(self.engine, name, handler)
        self.check("cancel_propagates", self.observed["cancel_outcome"]["status"] == "cancelled")
        self.check("owner_cleared_and_unready", not rt.store.ready and rt.owner is None)
        self.check("lock_released_after_worker", not self.locks())
        positions = {event["event"]: idx for idx, event in enumerate(self.events)}
        self.check("sql_finished_before_unlock", "unlock_entered" in positions and
                   positions["owner_sql_completed"] < positions["unlock_entered"])
        self.observed["gated_pid"] = gated[0]
        await self.closed_backend(gated[0])

    async def cleanup(self):
        # Force isolated cleanup ONLY after all verdict checks, never as application evidence.
        ticker_tasks = [task for rt in self.runtimes for task in
                        (rt.ticker, rt.progress_ticker, rt.goal_ticker) if task is not None]
        for rt in self.runtimes:
            rt.closing = True
            rt.stop_consumers.set()
        for task in ticker_tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*ticker_tasks, return_exceptions=True)
        self.observed["sessions_before_fixture_cleanup"] = self.sessions()
        self.observed["locks_before_fixture_cleanup"] = self.owned_locks()
        for pid in self.sessions():
            self.db.inspector.execute(
                "SELECT pg_terminate_backend(pid, 2000) FROM pg_stat_activity "
                "WHERE pid=%s AND datname=current_database() AND application_name=%s",
                (pid, self.tag),
            )
        leaked_facades = dict.fromkeys(
            [*self.fault_connections, *(rt.owner for rt in self.runtimes if rt.owner is not None)]
        )
        for connection in leaked_facades:
            if not connection.closed:
                try:
                    connection.invalidate()
                    connection.close()
                except Exception as error:
                    self.errors["fixture_cleanup:" + code(error)] += 1
        self.engine.dispose()
        left = await until(lambda: not self.sessions())
        self.check("fixture_isolated_cleanup", left)


CASES = {
    "normal": ("AC-01/AC-03", lambda trial: trial.normal()),
    "contention": ("AC-01", lambda trial: trial.contention()),
    "acquire_sql_error": ("AC-01", lambda trial: trial.acquire_sql_error()),
    "heartbeat_sql_error": ("AC-02", lambda trial: trial.heartbeat(False)),
    "heartbeat_disconnect": ("AC-02", lambda trial: trial.heartbeat(True)),
    "release_sql_error": ("AC-03", lambda trial: trial.release(False)),
    "release_unconfirmed": ("AC-03", lambda trial: trial.release(True)),
    "cancel_startup": ("AC-02", lambda trial: trial.cancel(True)),
    "cancel_shutdown": ("AC-02", lambda trial: trial.cancel(False)),
}


class RuntimeLogs(logging.Handler):
    def __init__(self, trial):
        super().__init__(logging.WARNING)
        self.trial = trial

    def emit(self, record):
        # Only the constant event token is persisted. Never include the exception/record body.
        message = str(record.msg)
        token = message.split(" ", 1)[0]
        self.trial.logs[token if re.fullmatch(r"runtime\.[a-z_]+", token) else "other"] += 1


async def run_trial(db, sources, case, mode, repetition):
    trial = Trial(db, sources, case, mode)
    logger = logging.getLogger(sources.module.__name__)
    handler = RuntimeLogs(trial)
    logger.setLevel(logging.WARNING)
    logger.addHandler(handler)
    logger.propagate = False
    fixture_error = None
    try:
        if trial.locks():
            raise RuntimeError("existing owner lock in test database")
        with patch.object(sources.goal_module, "goal_loop", trial.step("goal_loop_stub")):
            await CASES[case][1](trial)
    except Exception as error:
        fixture_error = {"error": code(error), "sqlstate": sqlstate(error)}
        trial.errors["unexpected:" + code(error)] += 1
    finally:
        elapsed = ms(trial.started)
        captured_error_count = sum(trial.errors.values())
        try:
            await trial.cleanup()
        except Exception as error:
            trial.check("fixture_isolated_cleanup", False)
            trial.errors["fixture_cleanup:" + code(error)] += 1
        logger.removeHandler(handler)
    return {
        "case": case, "ac": CASES[case][0], "mode": mode, "repetition": repetition,
        "status": ("error" if fixture_error or not trial.checks["fixture_isolated_cleanup"] else
                   "pass" if trial.checks and all(trial.checks.values()) else "fail"),
        "duration_ms": elapsed, "check_results": trial.checks,
        "observations": trial.observed, "events": trial.events,
        "error_count": captured_error_count, "warnings": dict(trial.logs),
        "errors": dict(trial.errors), "fixture_error": fixture_error,
    }


def load_sources(root):
    package_root = (root / "apps/agent/src").resolve()
    sys.path.insert(0, str(package_root))
    os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    module = importlib.import_module("compass_agent.runtime.durable_service")
    if Path(inspect.getfile(module.DurableRuntime)).resolve() != (root / SOURCE_FILE).resolve():
        raise ValueError("DurableRuntime loaded from outside --source")
    goal_module = None
    if "from compass_agent.goal.loop import goal_loop" in (root / SOURCE_FILE).read_text(encoding="utf-8"):
        goal_module = importlib.import_module("compass_agent.goal.loop")
    return SimpleNamespace(cls=module.DurableRuntime, module=module,
                           model_error=module.ModelError, key=module.LEGACY_OWNER_LOCK,
                           goal_module=goal_module or SimpleNamespace(goal_loop=None))


def source_identity(root, revision):
    def git(*args):
        return subprocess.check_output(["git", "-C", str(root), *args], stderr=subprocess.DEVNULL,
                                       text=True).strip()
    owner = (root / SOURCE_FILE).read_bytes()
    digest = hashlib.sha256(owner).hexdigest()
    owner_commit_blob = owner_source_blob = None
    try:
        git_root = Path(git("rev-parse", "--show-toplevel")).resolve()
        if git_root == root.resolve():
            head = git("rev-parse", "HEAD")
            if revision and not head.startswith(revision):
                raise ValueError("--revision does not match source Git HEAD")
            return {"revision": head, "mode": "git", "owner_file_sha256": digest,
                    "owner_file_clean": not git("status", "--porcelain", "--", SOURCE_FILE),
                    "agent_src_dirty": bool(git("status", "--porcelain", "--", "apps/agent/src"))}
        if revision:
            revision = git("rev-parse", "--verify", revision + "^{commit}")
            owner_commit_blob = git("rev-parse", f"{revision}:{SOURCE_FILE}")
            owner_source_blob = git("hash-object", str(root / SOURCE_FILE))
    except (OSError, subprocess.CalledProcessError):
        pass
    if not revision:
        raise ValueError("--revision is required for an extracted source tree")
    return {"revision": revision, "mode": "archive_or_overlay", "owner_file_sha256": digest,
            "owner_commit_blob": owner_commit_blob, "owner_source_blob": owner_source_blob,
            "owner_file_matches_commit": (owner_commit_blob == owner_source_blob
                                          if owner_commit_blob and owner_source_blob else None)}


def connect_local():
    import psycopg
    from sqlalchemy import create_engine, event
    from sqlalchemy.engine import make_url

    url = make_url(os.environ["COMPASS_OWNER_EVAL_DSN"])
    if (url.drivername != "postgresql+psycopg" or url.host not in {"127.0.0.1", "::1"}
            or not url.port or not url.username or url.query
            or not re.fullmatch(r"owner_eval(?:_[a-z0-9]+)*", url.database or "")):
        raise ValueError("Use explicit local PostgreSQL host, port, user and owner_eval database; no URL query")

    def connect(tag):
        return psycopg.connect(host=url.host, hostaddr=url.host, port=url.port, user=url.username,
                               password=url.password or "", dbname=url.database, sslmode="disable",
                               application_name=tag, autocommit=True, connect_timeout=3,
                               options="-c statement_timeout=9000")

    url = url.update_query_dict({"hostaddr": url.host, "sslmode": "disable"})
    return SimpleNamespace(url=url, create_engine=create_engine, event=event, connect=connect)


def summarize(results):
    summary = []
    for case, mode in dict.fromkeys((row["case"], row["mode"]) for row in results):
        rows = [row for row in results if (row["case"], row["mode"]) == (case, mode)]
        counts = Counter(row["status"] for row in rows)
        timing = [row["duration_ms"] for row in rows]
        convergence = [row for row in rows if "recovery_ms" in row["observations"]]
        successful_convergence = [row for row in convergence if any(
            row["check_results"].get(key) for key in (
                "recovered_after_blocker_release", "same_runtime_new_owner_and_ready",
                "reacquires_after_exception_without_external_cleanup",
            )
        ) and row["observations"]["recovery_ms"] is not None]
        summary.append({
            "case": case, "mode": mode, "trials": len(rows), "outcomes": dict(counts),
            "success_rate": counts["pass"] / len(rows),
            "error_count": sum(row["error_count"] for row in rows),
            "warning_count": sum(sum(row["warnings"].values()) for row in rows),
            "duration_ms": {"min": min(timing), "median": statistics.median(timing), "max": max(timing)},
            "convergence": {"observed": len(convergence), "recovered": len(successful_convergence),
                            "median_ms": statistics.median([row["observations"]["recovery_ms"]
                                        for row in successful_convergence]) if successful_convergence else None},
        })
    return summary


async def evaluate(args, db, src, report):
    for rep in range(1, args.repeat + 1):
        for mode in args.mode or ("exclusive", "shared"):
            for case in args.case or CASES:
                row = await run_trial(db, src, case, mode, rep)
                report["trials"].append(row)
                print(f"{args.label} {rep} {mode} {case}: {row['status']} ({row['duration_ms']} ms)",
                      flush=True)
                report["summary"] = summarize(report["trials"])
                write_report(args.output, report)
                if not row["check_results"]["fixture_isolated_cleanup"]:
                    raise RuntimeError("isolated fixture cleanup failed; refusing further trials")


def write_report(path, report):
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True, help="Compass checkout or extracted tree")
    parser.add_argument("--revision", help="Base commit (required for an extracted tree/overlay)")
    parser.add_argument("--label", required=True)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--case", choices=CASES, action="append")
    parser.add_argument("--mode", choices=("exclusive", "shared"), action="append")
    parser.add_argument("--strict", action="store_true", help="Return 1 for measured SUT failures")
    args = parser.parse_args()
    if args.repeat < 1:
        parser.error("--repeat must be at least 1")
    root = args.source.resolve()
    report = {"format_version": 1, "label": args.label, "trials": [], "summary": [],
              "status": "running", "scope": "owner_lifecycle_only_no_http_run_or_redis",
              "environment": {"platform": platform.platform(), "python": platform.python_version(),
                              "started_at_utc": datetime.now(UTC).isoformat(),
                              "harness_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    try:
        report["source"] = source_identity(root, args.revision)
        src = load_sources(root)
        db = connect_local()
        report["environment"].update({name: importlib.metadata.version(name)
                                      for name in ("SQLAlchemy", "psycopg")})
        report["environment"]["libpq"] = importlib.import_module("psycopg.pq").version()
        with db.connect("owner_eval_inspector") as db.inspector:
            version, current_db = db.inspector.execute("SELECT version(), current_database()").fetchone()
            report["environment"].update({"postgresql": version, "test_database": current_db})
            # Distinct two-int session lock serializes independent copies of the harness itself.
            if db.inspector.execute("SELECT pg_try_advisory_lock(964, 2)").fetchone() != (True,):
                raise RuntimeError("another owner lifecycle evaluation is using this test database")
            if db.inspector.execute(LOCKS, (src.key,)).fetchall():
                raise RuntimeError("owner lock already present; require dedicated test database")
            asyncio.run(evaluate(args, db, src, report))
        report["status"] = "completed"
    except Exception as error:
        report["status"] = "infrastructure_error"
        # Do not serialize original PostgreSQL exception strings which may contain connection details.
        report["infrastructure_error"] = {"type": type(error).__name__}
        if isinstance(error, (ImportError, FileNotFoundError, ValueError, RuntimeError, KeyError)):
            report["infrastructure_error"]["detail"] = str(error)
    finally:
        report["environment"]["ended_at_utc"] = datetime.now(UTC).isoformat()
        write_report(args.output, report)
    if report["status"] != "completed" or any(row["status"] == "error" for row in report["trials"]):
        return 2
    return int(args.strict and any(row["status"] == "fail" for row in report["trials"]))


if __name__ == "__main__":
    sys.exit(main())
