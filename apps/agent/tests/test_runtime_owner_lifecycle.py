"""Fault injection for DurableRuntime's advisory-lock connection lifecycle."""

import asyncio
from threading import Event
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from compass_agent.context_ops import recorder
from compass_agent.models.errors import ModelError
from compass_agent.runtime.control import RunRegistry
from compass_agent.runtime.deployment import LEGACY_OWNER_LOCK
from compass_agent.runtime.durable_service import DurableRuntime
from compass_agent.settings import Settings
from cryptography.fernet import Fernet
from pydantic import SecretStr

DRIVER_DETAIL = "test-only unredacted driver detail"


class OwnerConnection:
    invalidated = False

    def __init__(
        self,
        *,
        fail_at=None,
        lock: bool | Exception = True,
        unlock: int | Exception | None = True,
        close_error=None,
    ):
        self.calls = []
        self.detached = False
        self.raw_close = Mock()
        self.raw = SimpleNamespace(close=self.raw_close, closed=False)
        self.connection = SimpleNamespace(dbapi_connection=self.raw)
        self.fail_at = fail_at
        self.lock = lock
        self.unlock = unlock
        self.close_error = close_error

    def execution_options(self, *, isolation_level):
        self.calls.append(isolation_level)
        if self.fail_at == "configure":
            raise OSError(DRIVER_DETAIL)
        return self

    def detach(self):
        self.calls.append("detach")
        if self.fail_at == "detach":
            raise OSError(DRIVER_DETAIL)
        self.detached = True

    def scalar(self, statement):
        query = str(statement)
        self.calls.append(query)
        result = self.lock if "pg_try_advisory_lock" in query else self.unlock
        if isinstance(result, Exception):
            raise result
        return result

    def execute(self, statement):
        self.calls.append(str(statement))

    def close(self):
        if self.invalidated:
            self.calls.append("invalidated_close")
        elif not self.detached:
            self.calls.append("pool_return")
        else:
            self.calls.append("physical_close")
            if self.close_error == "raised":
                raise ValueError(DRIVER_DETAIL)
            if self.close_error != "suppressed":
                self.raw.closed = True


class ThreadGate:
    """Block a synchronous DB operation until an assertion in the event loop releases it."""

    def __init__(self):
        self.loop = asyncio.get_running_loop()
        self.entered = asyncio.Event()
        self.proceed = Event()

    def block(self):
        self.loop.call_soon_threadsafe(self.entered.set)
        assert self.proceed.wait(10), "test did not release the DB operation"

    async def wait(self):
        await asyncio.wait_for(self.entered.wait(), 5)


@pytest.fixture
def runtime_for(monkeypatch):
    def build(*connections, distributed=False):
        recorder_close = Mock()
        monkeypatch.setattr(
            recorder, "ContextOpsRecorder", lambda *_: SimpleNamespace(close=recorder_close)
        )
        engine = SimpleNamespace(connect=Mock(side_effect=connections))
        settings = Settings(
            compass_runtime_state_key=SecretStr(Fernet.generate_key().decode()),
            compass_metric_dictionary_path="",
            compass_redis_url="redis://127.0.0.1:1/0",
        )
        runtime = DurableRuntime(engine, settings, RunRegistry())
        runtime.store.distributed = distributed
        monkeypatch.setattr(runtime.streams, "ready", AsyncMock())
        monkeypatch.setattr(runtime.streams, "close", AsyncMock())
        monkeypatch.setattr(runtime.publisher, "tick", AsyncMock())
        monkeypatch.setattr(runtime.publisher, "close", AsyncMock())
        monkeypatch.setattr(runtime.hitl, "expire", Mock())

        async def recover():
            runtime.recovered = True

        monkeypatch.setattr(runtime, "recover", AsyncMock(side_effect=recover))
        return runtime

    return build


def lock_sql(suffix=""):
    return f"SELECT pg_try_advisory_lock{suffix}({LEGACY_OWNER_LOCK})"


def unlock_sql(suffix=""):
    return f"SELECT pg_advisory_unlock{suffix}({LEGACY_OWNER_LOCK})"


def assert_owner_unavailable(runtime):
    with pytest.raises(ModelError) as caught:
        runtime.require_owner()
    assert caught.value.code == "runtime_owner_unavailable"


@pytest.mark.parametrize("stage", ["configure", "detach", "competition", "query"])
def test_acquire_reclaims_connection_without_publishing_owner(runtime_for, caplog, stage):
    query_error = OSError(DRIVER_DETAIL)
    connection = OwnerConnection(
        fail_at=stage,
        lock=query_error if stage == "query" else False,
        close_error="raised" if stage == "query" else None,
    )
    runtime = runtime_for(connection)

    error_type = ModelError if stage == "competition" else OSError
    with pytest.raises(error_type) as caught:
        runtime.acquire_owner()

    calls = ["AUTOCOMMIT"]
    if stage != "configure":
        calls.append("detach")
    if stage in {"competition", "query"}:
        calls.extend([lock_sql(), "physical_close"])
    else:
        calls.append("pool_return")
    assert connection.calls == calls
    if stage == "competition":
        assert isinstance(caught.value, ModelError)
        assert caught.value.code == "runtime_owner_unavailable"
    if stage == "query":
        assert caught.value is query_error
        connection.raw_close.assert_called_once_with()
        assert "ValueError" in caplog.text
        assert DRIVER_DETAIL not in caplog.text
    else:
        connection.raw_close.assert_not_called()
    assert runtime.owner is None
    assert not runtime.store.ready
    assert_owner_unavailable(runtime)


@pytest.mark.parametrize("suffix", ["", "_shared"], ids=["exclusive", "shared"])
@pytest.mark.parametrize(
    "unlock",
    [True, False, 1, None, OSError(DRIVER_DETAIL)],
    ids=["confirmed", "false", "truthy-non-bool", "null", "error"],
)
def test_close_uses_matching_unlock_then_closes_detached_connection(
    runtime_for, caplog, suffix, unlock
):
    async def scenario():
        close_error = "raised" if isinstance(unlock, OSError) else None
        connection = OwnerConnection(unlock=unlock, close_error=close_error)
        runtime = runtime_for(connection, distributed=bool(suffix))
        runtime.acquire_owner()
        assert connection.calls == ["AUTOCOMMIT", "detach", lock_sql(suffix)]
        assert runtime.owner is connection
        runtime.store.ready = True

        await runtime.close()

        assert connection.calls == [
            "AUTOCOMMIT",
            "detach",
            lock_sql(suffix),
            unlock_sql(suffix),
            "physical_close",
        ]
        assert runtime.owner is None
        assert not runtime.store.ready
        assert_owner_unavailable(runtime)
        cast(AsyncMock, runtime.publisher.close).assert_awaited_once()
        cast(AsyncMock, runtime.streams.close).assert_awaited_once()
        assert runtime.store.contextops is not None
        cast(Mock, runtime.store.contextops.close).assert_called_once()
        assert DRIVER_DETAIL not in caplog.text
        if isinstance(unlock, OSError):
            connection.raw_close.assert_called_once_with()
            assert "OSError" in caplog.text and "ValueError" in caplog.text
        else:
            connection.raw_close.assert_not_called()
            if unlock is not True:
                assert "unconfirmed" in caplog.text
            else:
                assert not caplog.records

    asyncio.run(scenario())


@pytest.mark.parametrize("failure", ["query-error", "driver-disconnect", "suppressed-close-error"])
def test_failed_heartbeat_fences_owner_before_disposal_and_then_recovers(
    runtime_for, monkeypatch, caplog, failure
):
    async def scenario():
        invalidated = failure == "driver-disconnect"
        close_error = "suppressed" if failure == "suppressed-close-error" else None
        failed, replacement = OwnerConnection(close_error=close_error), OwnerConnection()
        release = ThreadGate()
        restored = asyncio.Event()
        runtime = runtime_for(failed, replacement)
        runtime.acquire_owner()
        runtime.store.ready = runtime.recovered = True
        control = Mock()
        runtime.controls[uuid4()] = control

        async def publish_recovery():
            assert runtime.owner is replacement
            assert runtime.recovered
            assert not runtime.store.ready
            # Readiness is published synchronously after this await returns.
            asyncio.get_running_loop().call_soon(restored.set)

        execute = failed.execute
        close = failed.close

        def inject_heartbeat_failure(statement):
            execute(statement)
            if invalidated:
                failed.invalidated = True
                # SQLAlchemy's facade has lost its detached DBAPI handle after invalidation.
                failed.connection.dbapi_connection = None
            raise OSError(DRIVER_DETAIL)

        def raw_close():
            failed.calls.append("raw_close")
            if invalidated:
                raise RuntimeError(DRIVER_DETAIL)
            failed.raw.closed = True

        failed.raw_close.side_effect = raw_close

        def delay_close():
            release.block()
            close()

        monkeypatch.setattr(failed, "execute", inject_heartbeat_failure)
        monkeypatch.setattr(failed, "close", delay_close)
        monkeypatch.setattr(runtime.publisher, "tick", publish_recovery)
        runtime.ticker = asyncio.create_task(runtime.maintain())
        try:
            await release.wait()
            assert not runtime.store.ready
            assert not runtime.recovered
            assert runtime.owner is None
            assert_owner_unavailable(runtime)
            control.request_stop.assert_called_once_with("shutdown")
            runtime.store.engine.connect.assert_called_once()
            release.proceed.set()

            await asyncio.wait_for(restored.wait(), 5)
            assert runtime.store.ready
            runtime.require_owner()
            assert failed.calls[:4] == ["AUTOCOMMIT", "detach", lock_sql(), "SELECT 1"]
            if invalidated:
                assert failed.calls[4:] == ["invalidated_close", "raw_close"]
                failed.raw_close.assert_called_once_with()
                assert "RuntimeError" in caplog.text
            elif close_error:
                assert failed.calls[4:] == ["physical_close", "raw_close"]
                failed.raw_close.assert_called_once_with()
                assert failed.raw.closed
            else:
                assert failed.calls[4:] == ["physical_close"]
                failed.raw_close.assert_not_called()
            assert replacement.calls == ["AUTOCOMMIT", "detach", lock_sql(), "SELECT 1"]
            assert "OSError" in caplog.text
            assert DRIVER_DETAIL not in caplog.text
        finally:
            release.proceed.set()
            await runtime.close()

    asyncio.run(scenario())


async def cancel_twice(task):
    # Deliver each cancellation separately while the protected operation is still blocked.
    for _ in range(2):
        assert task.cancel()
        await asyncio.sleep(0)
        assert not task.done()


async def assert_cancelled(task):
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(asyncio.shield(task), 5)


def test_double_cancelled_shutdown_waits_for_heartbeat_before_unlocking(runtime_for, monkeypatch):
    async def scenario():
        connection = OwnerConnection()
        heartbeat = ThreadGate()
        runtime = runtime_for(connection)
        runtime.acquire_owner()
        runtime.store.ready = runtime.recovered = True
        execute = connection.execute

        def block_heartbeat(statement):
            heartbeat.block()
            execute(statement)

        monkeypatch.setattr(connection, "execute", block_heartbeat)
        runtime.ticker = asyncio.create_task(runtime.maintain())
        shutdown = None
        try:
            await heartbeat.wait()
            shutdown = asyncio.create_task(runtime.close())
            await asyncio.wait_for(runtime.stop_consumers.wait(), 5)
            await cancel_twice(shutdown)
            assert not runtime.store.ready
            assert connection.calls == ["AUTOCOMMIT", "detach", lock_sql()]
        finally:
            heartbeat.proceed.set()
            if shutdown is None:
                await runtime.close()
            else:
                await assert_cancelled(shutdown)

        assert connection.calls == [
            "AUTOCOMMIT",
            "detach",
            lock_sql(),
            "SELECT 1",
            unlock_sql(),
            "physical_close",
        ]
        assert runtime.owner is None
        assert not runtime.store.ready
        cast(AsyncMock, runtime.publisher.close).assert_awaited_once()
        cast(AsyncMock, runtime.streams.close).assert_awaited_once()

    asyncio.run(scenario())


def test_shutdown_does_not_republish_ready_while_consumers_drain(runtime_for, monkeypatch):
    async def scenario():
        connection = OwnerConnection()
        runtime = runtime_for(connection)
        runtime.acquire_owner()
        runtime.store.ready = runtime.recovered = True
        publisher_entered = asyncio.Event()
        publisher_proceed = asyncio.Event()
        publisher_returned = asyncio.Event()
        consumer_proceed = asyncio.Event()

        async def tick():
            publisher_entered.set()
            await publisher_proceed.wait()
            asyncio.get_running_loop().call_soon(publisher_returned.set)

        monkeypatch.setattr(runtime.publisher, "tick", tick)
        runtime.consumers.append(asyncio.create_task(consumer_proceed.wait()))
        runtime.ticker = asyncio.create_task(runtime.maintain())
        shutdown = None
        try:
            await asyncio.wait_for(publisher_entered.wait(), 5)
            shutdown = asyncio.create_task(runtime.close())
            await asyncio.wait_for(runtime.stop_consumers.wait(), 5)
            publisher_proceed.set()
            await asyncio.wait_for(publisher_returned.wait(), 5)
            assert not runtime.store.ready
            assert not shutdown.done()
        finally:
            consumer_proceed.set()
            if shutdown is None:
                await runtime.close()
            else:
                await asyncio.wait_for(asyncio.shield(shutdown), 5)

        assert not runtime.store.ready
        assert runtime.owner is None

    asyncio.run(scenario())


@pytest.mark.parametrize("phase", ["acquiring-lock", "before-ticker"])
def test_double_cancelled_startup_releases_owner_before_propagating_cancel(
    runtime_for, monkeypatch, phase
):
    async def scenario():
        connection = OwnerConnection()
        runtime = runtime_for(connection)
        gate = ThreadGate()
        scalar = connection.scalar

        def block_sql(statement):
            query = str(statement)
            if query == (lock_sql() if phase == "acquiring-lock" else unlock_sql()):
                gate.block()
            return scalar(statement)

        monkeypatch.setattr(connection, "scalar", block_sql)
        checking_redis = asyncio.Event()

        async def check_redis():
            checking_redis.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(runtime.streams, "ready", check_redis)
        startup = asyncio.create_task(runtime.start())
        try:
            if phase == "before-ticker":
                await asyncio.wait_for(checking_redis.wait(), 5)
                assert startup.cancel()
                await gate.wait()
                assert startup.cancel()
                await asyncio.sleep(0)
                assert not startup.done()
                expected_calls = ["AUTOCOMMIT", "detach", lock_sql()]
            else:
                await gate.wait()
                await cancel_twice(startup)
                expected_calls = ["AUTOCOMMIT", "detach"]
            assert connection.calls == expected_calls
            assert not runtime.store.ready
            assert runtime.ticker is None
        finally:
            gate.proceed.set()
            if not startup.cancelling() and not startup.done():
                startup.cancel()
            await assert_cancelled(startup)

        assert connection.calls == [
            "AUTOCOMMIT",
            "detach",
            lock_sql(),
            unlock_sql(),
            "physical_close",
        ]
        assert runtime.owner is None
        assert runtime.ticker is None
        assert not runtime.store.ready
        assert_owner_unavailable(runtime)

    asyncio.run(scenario())
