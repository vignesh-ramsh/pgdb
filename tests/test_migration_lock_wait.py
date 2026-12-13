"""A migrate that hangs while holding the migration lock must not keep every other migrate waiting for ever.
Needs a real PostgreSQL (advisory locks): set ARC_TEST_PG_DSN."""

import os
import time

import asyncpg
import pytest
from pgdb import migrate

DSN = os.environ.get("ARC_TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")


async def test_a_second_migrate_gives_up_and_names_the_holder():
    holder = await asyncpg.connect(DSN)
    waiter = await asyncpg.connect(DSN)
    try:
        async with migrate.migration_lock(holder):
            holder_pid = await holder.fetchval("SELECT pg_backend_pid()")
            t0 = time.monotonic()
            with pytest.raises(migrate.MigrationError) as err:
                async with migrate.migration_lock(waiter, poll_interval=0.05, wait_seconds=0.3):
                    pytest.fail("must not get the lock while another session holds it")
            assert 0.25 <= time.monotonic() - t0 < 3
            assert f"session {holder_pid}" in str(err.value)
            assert "pg_terminate_backend" in str(err.value)
        async with migrate.migration_lock(waiter, wait_seconds=1):  # released by the holder: now free
            pass
    finally:
        await holder.close()
        await waiter.close()


async def test_a_migrate_that_waits_less_than_the_limit_still_gets_its_turn():
    holder = await asyncpg.connect(DSN)
    waiter = await asyncpg.connect(DSN)
    try:
        import asyncio

        async def hold_briefly():
            async with migrate.migration_lock(holder):
                await asyncio.sleep(0.3)

        task = asyncio.create_task(hold_briefly())
        await asyncio.sleep(0.05)
        async with migrate.migration_lock(waiter, poll_interval=0.05, wait_seconds=5):
            pass
        await task
    finally:
        await holder.close()
        await waiter.close()


def test_a_limit_of_zero_means_wait_for_ever_and_a_bad_value_means_the_default(monkeypatch):
    import arc

    monkeypatch.setattr(arc, "settings", type("S", (), {"get": staticmethod(lambda k: 0)})(), raising=False)
    assert migrate._migration_lock_wait_seconds() is None
    monkeypatch.setattr(arc, "settings", type("S", (), {"get": staticmethod(lambda k: "soon")})(), raising=False)
    assert migrate._migration_lock_wait_seconds() == migrate.DEFAULT_MIGRATION_LOCK_WAIT_SECONDS
