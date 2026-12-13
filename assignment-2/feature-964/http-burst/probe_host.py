"""Shared replica host plus a test-only, real PG heartbeat error on the selected session."""

import os
import time
from unittest.mock import patch

from runtime_e2e_host import DIRECTORY, record
from runtime_e2e_host import create_agent as create_replica_agent
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError


def create_agent():
    app = create_replica_agent()
    if os.environ.get("ASSIGNMENT_FAULT") != "heartbeat-sql":
        return app

    execute = Connection.execute
    target = DIRECTORY / "heartbeat-target"
    reported = False

    def heartbeat_error(connection, statement, *args, **kwargs):
        nonlocal reported
        # Only the original owner session's existing SELECT 1. No runtime method,
        # transaction/lock handling, readiness probe or queue behavior is replaced.
        if target.exists() and str(statement) == "SELECT 1":
            pid = connection.connection.dbapi_connection.info.backend_pid
            if pid == int(target.read_text(encoding="ascii")):
                try:
                    return execute(connection, text("SELECT 1 / 0"), *args, **kwargs)
                except DBAPIError as error:
                    if not reported:
                        reported = True
                        record(
                            "heartbeat_error",
                            backendPid=pid,
                            sqlstate=getattr(error.orig, "sqlstate", None),
                            invalidated=error.connection_invalidated,
                            monotonicNs=time.monotonic_ns(),
                        )
                    raise
        return execute(connection, statement, *args, **kwargs)

    patch.object(Connection, "execute", heartbeat_error).start()
    return app
