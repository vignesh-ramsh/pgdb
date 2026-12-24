"""`_trash` has an index for "the entry of this deleted row", which admin reads after every delete. A new project gets
it with the table, one bootstrapped earlier gets it on its next migrate. Runs against ARC_TEST_PG_DSN; everything
happens in a transaction that is rolled back, so the database is left as it was."""

import asyncio
import importlib
import os
from types import SimpleNamespace

import pytest

import arc
from pgdb import ddl

DSN = os.environ.get("ARC_TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")

LOOKUP = """SELECT DISTINCT ON (snapshot->>'id') snapshot->>'id' AS row_id, id FROM _trash
WHERE "table" = 't5' AND drop_type = 'Row' AND restored_at IS NULL AND snapshot->>'id' = ANY(ARRAY['row-4005'])
ORDER BY snapshot->>'id', id DESC"""


def _in_rolled_back_transaction(monkeypatch, body):
    import asyncpg

    monkeypatch.setattr(arc, "tz", importlib.import_module("arc.tz"), raising=False)
    monkeypatch.setattr(arc, "settings", SimpleNamespace(get=lambda *a, **k: None), raising=False)

    async def run():
        conn = await asyncpg.connect(DSN)
        tx = conn.transaction()
        await tx.start()
        try:
            for stmt in [*ddl.BOOTSTRAP_FUNCTIONS_SQL, *ddl.BOOTSTRAP_STRUCTURAL_SQL]:
                await conn.execute(stmt)
            await body(conn)
        finally:
            await tx.rollback()
            await conn.close()

    asyncio.run(run())


def test_a_new_project_has_it_and_an_older_one_gets_it_once(monkeypatch):
    from pgdb import introspect
    from pgdb import migrate as pm

    async def body(conn):
        async def planned():
            plan = await pm.build_plan(conn, [], [])
            return plan, [op for op in plan.ops if op.table == "_trash" and op.kind == "create_index"]

        assert (await introspect.live_index(conn, ddl.TRASH_ROW_INDEX))["valid"]
        assert (await planned())[1] == []

        await conn.execute(f'DROP INDEX "{ddl.TRASH_ROW_INDEX}"')  # as a project bootstrapped earlier has it
        plan, ops = await planned()
        assert len(ops) == 1 and not ops[0].maintenance  # shown in the plan, not done silently
        await pm.apply_plan(conn, plan, reference=pm.migration_reference())
        assert (await introspect.live_index(conn, ddl.TRASH_ROW_INDEX))["valid"]
        assert (await planned())[1] == []

    _in_rolled_back_transaction(monkeypatch, body)


def test_the_undo_lookup_uses_it(monkeypatch):
    async def body(conn):
        await conn.execute(
            """INSERT INTO _trash ("table", drop_type, snapshot)
               SELECT 't' || (n % 10), 'Row', jsonb_build_object('id', 'row-' || n) FROM generate_series(1, 20000) n"""
        )
        await conn.execute("ANALYZE _trash")
        plan = "\n".join(r[0] for r in await conn.fetch("EXPLAIN " + LOOKUP))
        assert ddl.TRASH_ROW_INDEX in plan, plan
        assert len(await conn.fetch(LOOKUP)) == 1

    _in_rolled_back_transaction(monkeypatch, body)
