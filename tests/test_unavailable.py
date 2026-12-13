"""pgdb marks the errors that mean "the database could not be reached" (`http_status = 503`, `retry_after`,
`http_detail`) so the gateway answers 503 with Retry-After instead of 500, and leaves every other error alone. The
exception itself is kept, so every existing `except` still catches what it caught. A failed cleanup of a connection
after use never replaces what happened in the caller's block. Tests that need a real PostgreSQL skip unless
ARC_TEST_PG_DSN is set."""

import asyncio
import logging
import os
import socket
from zoneinfo import ZoneInfo

import arc.tz  # loaded by arc.boot(); these tests open pools without booting
import asyncpg
import asyncpg.pool
import pytest

import pgdb

DSN = os.environ.get("ARC_TEST_PG_DSN")
needs_pg = pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")


@pytest.fixture(autouse=True)
def configured_zone(monkeypatch):
    monkeypatch.setattr(arc.tz, "server_timezone", lambda: ZoneInfo("UTC"))


def provider(dsn: str | None = None, **kwargs) -> pgdb.PgDbProvider:
    kwargs.setdefault("min_size", 1)
    kwargs.setdefault("max_size", 2)
    return pgdb.PgDbProvider(None, dsn or DSN, **kwargs)


def marked(exc: BaseException) -> bool:
    return getattr(exc, "http_status", None) == 503 and getattr(exc, "retry_after", None) == pgdb.UNAVAILABLE_RETRY_AFTER_SECONDS


def closed_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# --------------------------------------------------------------------------- #
# Which errors count
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "exc",
    [
        asyncpg.AdminShutdownError("terminating connection due to administrator command"),
        asyncpg.CrashShutdownError("terminating connection because of crash of another server process"),
        asyncpg.CannotConnectNowError("the database system is shutting down"),
        asyncpg.ConnectionDoesNotExistError("connection was closed in the middle of operation"),
        asyncpg.PostgresConnectionError("connection failure"),
    ],
    ids=lambda e: type(e).__name__,
)
def test_the_server_going_away_counts_wherever_it_is_raised(exc):
    assert pgdb._database_unavailable(exc, connecting=True)
    assert pgdb._database_unavailable(exc, connecting=False)


def test_any_os_error_counts_while_connecting_but_not_from_the_callers_own_code():
    for exc in (ConnectionRefusedError(61, "refused"), ConnectionResetError(54, "reset"), socket.gaierror(8, "no such host")):
        assert pgdb._database_unavailable(exc, connecting=True)
        assert not pgdb._database_unavailable(exc, connecting=False)  # raised here, by the test: not by asyncpg
    assert pgdb._database_unavailable(asyncpg.InterfaceError("pool is closing"), connecting=True)
    assert not pgdb._database_unavailable(asyncpg.InterfaceError("cannot call Connection.fetch(): connection has been released back to the pool"), connecting=False)


@pytest.mark.parametrize(
    "exc",
    [
        asyncpg.InvalidPasswordError("password authentication failed"),
        asyncpg.InvalidCatalogNameError('database "nope" does not exist'),
        asyncpg.QueryCanceledError("canceling statement due to statement timeout"),
        asyncpg.UniqueViolationError("duplicate key"),
        asyncpg.UndefinedTableError('relation "x" does not exist'),
        ValueError("a bug"),
    ],
    ids=lambda e: type(e).__name__,
)
def test_configuration_slow_query_and_sql_errors_do_not_count(exc):
    assert not pgdb._database_unavailable(exc, connecting=True)
    assert not pgdb._database_unavailable(exc, connecting=False)


def test_marking_keeps_the_exception_and_an_earlier_mark():
    exc = ConnectionRefusedError(61, "refused")
    pgdb._mark_unavailable(exc)
    assert isinstance(exc, ConnectionRefusedError) and marked(exc) and exc.http_detail
    busy = pgdb.PoolExhausted("full")
    pgdb._mark_unavailable(busy)
    assert busy.retry_after == 2  # PoolExhausted's own, not overwritten


# --------------------------------------------------------------------------- #
# A real pool
# --------------------------------------------------------------------------- #


async def test_a_server_that_refuses_connections_gives_a_marked_connection_refused():
    p = provider(dsn=f"postgresql://nobody@127.0.0.1:{closed_port()}/nothing", min_size=0)
    await p.open()  # min_size 0: nothing to connect yet
    try:
        with pytest.raises(ConnectionRefusedError) as err:
            async with p.acquire():
                pass
        assert marked(err.value)
    finally:
        await p.close()


@needs_pg
async def test_a_server_that_ends_the_session_mid_query_gives_a_marked_error_and_the_pool_recovers():
    p = provider()
    await p.open()
    side = await asyncpg.connect(DSN)
    try:
        with pytest.raises(asyncpg.PostgresError) as err:
            async with p.acquire() as conn:
                pid = await conn.fetchval("SELECT pg_backend_pid()")
                asyncio.get_running_loop().call_later(
                    0.2, lambda: asyncio.ensure_future(side.execute("SELECT pg_terminate_backend($1)", pid))
                )
                await conn.execute("SELECT pg_sleep(5)")
        assert isinstance(err.value, (asyncpg.AdminShutdownError, asyncpg.PostgresConnectionError))
        assert marked(err.value)
        assert await p.fetch_val("SELECT 1") == 1
    finally:
        await side.close()
        await p.close()


@needs_pg
async def test_errors_from_the_callers_own_code_or_its_sql_are_not_marked():
    p = provider(statement_timeout_ms=200)
    await p.open()
    try:
        with pytest.raises(TimeoutError) as own_timeout:
            async with p.acquire():
                async with asyncio.timeout(0.05):
                    await asyncio.sleep(1)
        with pytest.raises(ConnectionRefusedError) as other_service:
            async with p.acquire():
                await asyncio.open_connection("127.0.0.1", closed_port())
        with pytest.raises(asyncpg.QueryCanceledError) as slow_query:
            async with p.acquire() as conn:
                await conn.execute("SELECT pg_sleep(1)")
        with pytest.raises(asyncpg.UndefinedTableError) as bad_sql:
            async with p.acquire() as conn:
                await conn.execute("SELECT * FROM no_such_table_here")
        for err in (own_timeout, other_service, slow_query, bad_sql):
            assert not hasattr(err.value, "http_status"), type(err.value)
    finally:
        await p.close()


@needs_pg
async def test_a_failed_cleanup_after_the_work_succeeded_does_not_fail_the_caller(monkeypatch, caplog):
    p = provider()
    await p.open()
    try:
        real_release = asyncpg.pool.Pool.release

        async def failing_release(pool, conn, *, timeout=None):  # released, then reports a failure
            await real_release(pool, conn, timeout=timeout)
            raise asyncpg.ConnectionDoesNotExistError("connection was closed in the middle of operation")

        monkeypatch.setattr(asyncpg.pool.Pool, "release", failing_release)  # Pool has __slots__
        with caplog.at_level(logging.WARNING, logger="pgdb"):
            async with p.acquire() as conn:
                assert await conn.fetchval("SELECT 41 + 1") == 42
        assert "could not be cleaned up after use" in caplog.text
    finally:
        monkeypatch.undo()
        await p.close()


@needs_pg
async def test_a_failed_cleanup_never_replaces_the_callers_own_error(monkeypatch):
    p = provider()
    await p.open()
    try:
        real_release = asyncpg.pool.Pool.release

        async def failing_release(pool, conn, *, timeout=None):  # as asyncpg does: frees the slot, then raises
            await real_release(pool, conn, timeout=timeout)
            raise TimeoutError()

        monkeypatch.setattr(asyncpg.pool.Pool, "release", failing_release)
        with pytest.raises(asyncpg.UndefinedTableError):
            async with p.acquire() as conn:
                await conn.execute("SELECT * FROM no_such_table_here")
    finally:
        monkeypatch.undo()
        await p.close()
