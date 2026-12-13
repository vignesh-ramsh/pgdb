"""How pgdb sets up its pooled connections.

- The session time zone, the two server-side timeouts and the connection's name hold on EVERY checkout of a
  reused connection, not only the first: asyncpg resets a connection with RESET ALL each time it goes back to
  the pool, which undid the time zone pgdb used to set in the pool's init hook (checkout 1 used the configured
  zone, every later one the database server's own).
- The two client-side limits end a wait that PostgreSQL itself can't: a query whose answer never comes (a
  frozen server, a network that silently drops packets) and opening a connection to a server that never
  answers. A migration's own long statements are not cut off by the first.

The tests that need a real PostgreSQL skip unless ARC_TEST_PG_DSN is set; the rest run anywhere."""

import asyncio
import os
import time
import urllib.parse
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

import arc.tz  # loaded by arc.boot(); these tests open pools without booting
import asyncpg
import pytest

import pgdb
from pgdb import migrate

DSN = os.environ.get("ARC_TEST_PG_DSN")
needs_pg = pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")

#: Neither UTC nor any zone a test server is likely to default to (+12:45, +13:45 in summer), so a
#: connection that fell back to the server's own zone can't pass by accident.
ZONE = "Pacific/Chatham"
#: 11:00 UTC on 1 January is already 2 January in ZONE, and still 1 January in UTC and in Asia/Kolkata.
PROBE_INSTANT = datetime(2026, 1, 1, 11, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def configured_zone(monkeypatch):
    monkeypatch.setattr(arc.tz, "server_timezone", lambda: ZoneInfo(ZONE))


def provider(dsn: str | None = None, **kwargs) -> pgdb.PgDbProvider:
    # One connection, so every checkout below is the SAME connection, reset by asyncpg in between.
    kwargs.setdefault("min_size", 1)
    kwargs.setdefault("max_size", 1)
    return pgdb.PgDbProvider(None, dsn or DSN, **kwargs)


def with_query(dsn: str, **params: str) -> str:
    parts = urllib.parse.urlsplit(dsn)
    query = urllib.parse.urlencode({**dict(urllib.parse.parse_qsl(parts.query)), **params})
    return urllib.parse.urlunsplit(parts._replace(query=query))


async def change_session_and_write(conn) -> None:
    """What an ordinary caller may do in its checkout: change settings for itself, write in a transaction."""
    await conn.execute("SET TimeZone = 'UTC'; SET statement_timeout = 0; SET application_name = 'someone else'")
    async with conn.transaction():
        await conn.execute("CREATE TEMP TABLE IF NOT EXISTS checkout_probe (x int)")
        await conn.execute("INSERT INTO checkout_probe VALUES (1)")


# --------------------------------------------------------------------------- #
# The session time zone (arc_server_timezone)
# --------------------------------------------------------------------------- #


@needs_pg
@pytest.mark.parametrize("per_checkout", [False, True], ids=["startup-settings", "per-checkout"])
async def test_the_time_zone_holds_on_every_checkout_of_a_reused_connection(per_checkout):
    p = provider(timeouts_per_checkout=per_checkout)
    await p.open()
    try:
        seen = []
        for checkout in range(3):
            async with p.acquire() as conn:
                seen.append(
                    await conn.fetchrow(
                        "SELECT pg_backend_pid() AS pid, current_setting('TimeZone') AS zone, "
                        "$1::timestamptz::date AS probe_date, "
                        "current_date = (now() AT TIME ZONE $2)::date AS today_in_zone",
                        PROBE_INSTANT,
                        ZONE,
                    )
                )
                if checkout == 0:
                    await change_session_and_write(conn)
        assert len({row["pid"] for row in seen}) == 1, "the test needs one reused connection"
        assert [row["zone"] for row in seen] == [ZONE] * 3
        assert [row["probe_date"] for row in seen] == [date(2026, 1, 2)] * 3
        assert all(row["today_in_zone"] for row in seen)  # the `today` column default (CURRENT_DATE)
    finally:
        await p.close()


@needs_pg
async def test_a_today_default_uses_the_configured_zone_on_a_reused_connection():
    """The `today` column defaults pgdb.ddl writes (CURRENT_DATE, date_trunc('day', now())) are evaluated in the
    session's zone when the row is inserted: on the second and later checkout they used the server's zone."""
    p = provider()
    await p.open()
    try:
        async with p.acquire() as conn:
            await conn.execute(
                "CREATE TEMP TABLE today_probe (n int, d date DEFAULT CURRENT_DATE, "
                "t timestamptz DEFAULT date_trunc('day', now()))"
            )
        for n in (1, 2, 3):
            async with p.acquire() as conn:
                await conn.execute("INSERT INTO today_probe (n) VALUES ($1)", n)
        async with p.acquire() as conn:
            rows = await conn.fetch("SELECT n, d, t FROM today_probe ORDER BY n")
        today = datetime.now(ZoneInfo(ZONE)).date()
        midnight = datetime(today.year, today.month, today.day, tzinfo=ZoneInfo(ZONE))
        assert [row["d"] for row in rows] == [today] * 3
        assert [row["t"] for row in rows] == [midnight] * 3
    finally:
        await p.close()


# --------------------------------------------------------------------------- #
# The two server-side timeouts
# --------------------------------------------------------------------------- #


@needs_pg
@pytest.mark.parametrize("per_checkout", [False, True], ids=["startup-settings", "per-checkout"])
async def test_the_statement_timeout_is_enforced_on_every_checkout(per_checkout):
    p = provider(statement_timeout_ms=300, idle_in_transaction_timeout_ms=4_000, timeouts_per_checkout=per_checkout)
    await p.open()
    try:
        for checkout in range(3):
            async with p.acquire() as conn:
                assert await conn.fetchval("SELECT current_setting('statement_timeout')") == "300ms"
                assert await conn.fetchval("SELECT current_setting('idle_in_transaction_session_timeout')") == "4s"
                with pytest.raises(asyncpg.QueryCanceledError):
                    await conn.fetchval("SELECT pg_sleep(1)")
                if checkout == 0:
                    await change_session_and_write(conn)
    finally:
        await p.close()


# --------------------------------------------------------------------------- #
# The connection's name (application_name)
# --------------------------------------------------------------------------- #


def test_the_name_says_which_process_holds_the_connection():
    assert pgdb.application_name("gateway-worker", [], 4123) == "arc gateway-worker 4123"
    assert pgdb.application_name(None, ["/srv/app/.venv/bin/arc", "pgdb", "migrate", "--yes"], 7) == "arc cli pgdb migrate 7"
    assert pgdb.application_name(None, ["arc", "console"], 7) == "arc cli console 7"
    assert pgdb.application_name(None, ["/usr/bin/pytest", "-q"], 7) == "arc pytest 7"
    assert pgdb.application_name(None, ["/venv/lib/python3.12/site-packages/pytest/__main__.py", "-q"], 7) == "arc pytest 7"
    assert pgdb.application_name(None, ["-c", "import arc"], 7) == "arc python 7"
    assert pgdb.application_name(None, [""], 7) == "arc python 7"
    assert pgdb.application_name(None, [], 7) == "arc python 7"


def test_no_command_argument_reaches_the_name():
    """pg_stat_activity, where the name shows, can be read by every user of the database."""
    secret = "postgresql://ops:hunter2@db.internal/arc"
    assert pgdb.application_name(None, ["arc", "settings", "set", "pgdb_dsn", secret], 7) == "arc cli settings set 7"
    assert pgdb.application_name(None, ["arc", "perform", "billing.tasks.close_month"], 7) == "arc cli perform 7"
    assert pgdb.application_name(None, ["arc", "--project", "/srv/app", "status"], 7) == "arc cli 7"
    assert pgdb.application_name(None, ["arc", "users", "add", "me@example.com"], 7) == "arc cli users add 7"


def test_the_name_fits_postgres_and_keeps_the_pid():
    name = pgdb.application_name("a-role-name-far-longer-than-anything-arc-deploy-would-ever-write", [], 4_194_304)
    assert len(name.encode()) <= 63
    assert name.startswith("arc a-role-name") and name.endswith(" 4194304")


@needs_pg
@pytest.mark.parametrize("per_checkout", [False, True], ids=["startup-settings", "per-checkout"])
async def test_every_connection_shows_its_process_in_pg_stat_activity(per_checkout):
    p = provider(role="lineup-worker", timeouts_per_checkout=per_checkout)
    await p.open()
    try:
        expected = f"arc lineup-worker {os.getpid()}"
        for checkout in range(2):
            async with p.acquire() as conn:
                assert await conn.fetchval(
                    "SELECT application_name FROM pg_stat_activity WHERE pid = pg_backend_pid()"
                ) == expected
                if checkout == 0:
                    await change_session_and_write(conn)
    finally:
        await p.close()


@needs_pg
async def test_a_name_set_in_the_dsn_is_kept():
    p = provider(dsn=with_query(DSN, application_name="billing"), role="gateway-worker")
    await p.open()
    try:
        assert await p.fetch_val("SELECT current_setting('application_name')") == "billing"
    finally:
        await p.close()


# --------------------------------------------------------------------------- #
# The client-side limits
# --------------------------------------------------------------------------- #


def test_the_client_query_limit_follows_the_statement_timeout_unless_set():
    assert provider("postgresql://x/y").client_query_timeout() == 35.0  # 30 s + 5 s
    assert provider("postgresql://x/y", statement_timeout_ms=120_000).client_query_timeout() == 125.0
    assert provider("postgresql://x/y", statement_timeout_ms=0).client_query_timeout() is None
    assert provider("postgresql://x/y", client_query_timeout_ms=0).client_query_timeout() is None
    assert provider("postgresql://x/y", client_query_timeout_ms=2_500).client_query_timeout() == 2.5
    assert provider("postgresql://x/y").connect_timeout() == 10.0
    assert provider("postgresql://x/y", connect_timeout_ms=0).connect_timeout() is None


class FreezableRelay:
    """A TCP relay in front of PostgreSQL that can freeze. Frozen, it still accepts connections but delivers
    nothing in either direction (what it has read it holds), which is what a hung server or a network that
    silently drops packets looks like from the client. Thawed, everything held is delivered."""

    def __init__(self, upstream_host: str, upstream_port: int) -> None:
        self.upstream = (upstream_host, upstream_port)
        self.thawed = asyncio.Event()
        self.thawed.set()
        self.server: asyncio.Server | None = None
        self.port = 0

    async def start(self) -> "FreezableRelay":
        self.server = await asyncio.start_server(self._relay, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    def dsn_through(self, dsn: str) -> str:
        parts = urllib.parse.urlsplit(dsn)
        userinfo = parts.netloc.rpartition("@")[0]
        return urllib.parse.urlunsplit(parts._replace(netloc=f"{userinfo}@127.0.0.1:{self.port}"))

    def freeze(self) -> None:
        self.thawed.clear()

    def thaw(self) -> None:
        self.thawed.set()

    async def close(self) -> None:
        self.thaw()
        if self.server is not None:
            self.server.close()

    async def _relay(self, client_reader, client_writer) -> None:
        try:
            server_reader, server_writer = await asyncio.open_connection(*self.upstream)
        except OSError:
            client_writer.close()
            return
        await asyncio.gather(
            self._pipe(client_reader, server_writer), self._pipe(server_reader, client_writer), return_exceptions=True
        )

    async def _pipe(self, reader, writer) -> None:
        try:
            while True:
                await self.thawed.wait()
                data = await reader.read(65536)
                if not data:
                    break
                await self.thawed.wait()
                writer.write(data)
                await writer.drain()
        finally:
            writer.close()


@needs_pg
async def test_a_query_postgres_never_answers_gives_up_at_the_client_limit_and_the_pool_recovers():
    parts = urllib.parse.urlsplit(DSN)
    relay = await FreezableRelay(parts.hostname, parts.port or 5432).start()
    p = provider(dsn=relay.dsn_through(DSN), client_query_timeout_ms=1_000)
    await p.open()
    try:
        assert await p.fetch_val("SELECT 1") == 1
        # Thawed after the limit has fired, so the connection's cleanup (which waits for asyncpg's cancel) can end.
        asyncio.get_running_loop().call_later(1.5, relay.thaw)
        with pytest.raises(TimeoutError) as err:
            async with p.acquire() as conn:
                relay.freeze()
                started = time.monotonic()
                try:
                    await conn.fetchval("SELECT 1")
                finally:
                    waited = time.monotonic() - started
        assert 0.9 <= waited < 1.5, f"gave up after {waited:.2f}s"
        # Leaving the block, it is marked as a database that does not answer: a 503 the caller can retry
        # (test_unavailable.py), with a message saying so.
        assert getattr(err.value, "http_status", None) == 503
        assert "did not answer within 1s" in str(err.value)
        assert await p.fetch_val("SELECT 2") == 2  # the same pool works again once the server answers
    finally:
        await p.close()
        await relay.close()


@needs_pg
async def test_a_call_that_passes_its_own_timeout_may_run_longer_than_the_client_limit():
    p = provider(client_query_timeout_ms=500)
    await p.open()
    try:
        async with p.acquire() as conn:
            with pytest.raises(TimeoutError):
                await conn.execute("SELECT pg_sleep(1)")
        async with p.acquire() as conn:
            assert await conn.execute("SELECT pg_sleep(1)", timeout=5) == "SELECT 1"
    finally:
        await p.close()


@needs_pg
@pytest.mark.parametrize("concurrent_indexes", [False, True], ids=["in-transaction", "concurrent-index-build"])
async def test_a_migration_statement_is_not_cut_off_by_the_client_limit(concurrent_indexes):
    """apply_plan lifts the server's statement timeout for a migration; this side's own limit must not then cut
    a long statement off at 35 s. Here the limit is 0.5 s and the statement takes 1.2 s."""
    p = provider(client_query_timeout_ms=500)
    await p.open()
    try:
        slow = migrate.Op(
            kind="create_index" if concurrent_indexes else "create_table",
            table="_bootstrap",  # pgdb's own: writes no bookkeeping rows
            plugin="pgdb",
            description="a slow statement",
            sql=["SELECT pg_sleep(1.2)"],
        )
        async with p.acquire() as conn:
            await migrate.apply_plan(
                conn, migrate.MigrationPlan(ops=[slow]), reference="test", concurrent_indexes=concurrent_indexes
            )
    finally:
        await p.close()


async def test_opening_a_connection_to_a_server_that_never_answers_gives_up_at_the_connect_limit():
    accepted: list[asyncio.StreamWriter] = []

    async def accept_and_say_nothing(reader, writer):
        accepted.append(writer)

    server = await asyncio.start_server(accept_and_say_nothing, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    p = provider(dsn=f"postgresql://nobody@127.0.0.1:{port}/nothing", connect_timeout_ms=500)
    try:
        started = time.monotonic()
        with pytest.raises(TimeoutError):
            await p.open()
        waited = time.monotonic() - started
        assert 0.4 <= waited < 3, f"gave up after {waited:.2f}s"
    finally:
        for writer in accepted:
            writer.close()
        server.close()
