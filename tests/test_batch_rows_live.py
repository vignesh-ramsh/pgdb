"""insert(), insert_many() and update_many() when rows do not all have the same fields: an empty value for a column
with a default is filled by the default, and an update changes only what its own row names."""

import asyncio
import contextlib
import datetime as dt
import json
import os
from types import SimpleNamespace

import arc
import pytest

from pgdb import PgDbProvider
from pgdb import migrate as pm
from pgdb.model import load_schema_file
from pgdb.validation import ValidationError

DSN = os.environ.get("ARC_TEST_PG_DSN")
TABLE = "batchhire"

FIELDS = [
    {"id": "AA01", "name": "name", "type": "STRING", "length": 40, "required": True, "unique": True},
    {"id": "AA02", "name": "status", "type": "SELECT", "options": ["Active", "Left"], "required": True, "default": "Active"},
    {"id": "AA03", "name": "remote", "type": "BOOLEAN", "default": True},
    {"id": "AA04", "name": "leave_days", "type": "INT", "default": 12},
    {"id": "AA05", "name": "joined", "type": "DATE", "default": "today"},
    {"id": "AA06", "name": "disability", "type": "STRING", "length": 60},
    {"id": "AA07", "name": "badge", "type": "STRING", "length": 10, "required": True},
]


@pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")
def test_rows_of_one_batch_may_have_different_fields(tmp_path, monkeypatch):
    import asyncpg

    monkeypatch.setattr(arc, "settings", SimpleNamespace(get=lambda *a, **k: None), raising=False)
    path = tmp_path / f"{TABLE}.json"
    path.write_text(json.dumps({"fields": FIELDS}))
    schema = load_schema_file(path, plugin="batchrows")

    async def run():
        conn = await asyncpg.connect(DSN)

        @contextlib.asynccontextmanager
        async def conn_or(c):
            yield c

        types = SimpleNamespace(ref_columns=dict)
        db = SimpleNamespace(schema=lambda t: schema, _conn_or=conn_or)
        db._column_types = lambda sc: PgDbProvider._column_types(types, sc)
        db._check_values = lambda sc, rows: PgDbProvider._check_values(db, sc, rows)
        db._update_same_fields = lambda *a: PgDbProvider._update_same_fields(db, *a)

        async def insert_many(rows):
            made = await PgDbProvider.insert_many(db, TABLE, rows, created_by="t", conn=conn)
            return {r["name"]: r for r in made}

        try:
            await conn.execute(f'DROP TABLE IF EXISTS "{TABLE}" CASCADE')
            await pm.apply_plan(conn, await pm.build_plan(conn, [schema], []), reference=pm.migration_reference())
            filled = ("Active", True, 12)

            def defaulted(row):
                return (row["status"], row["remote"], row["leave_days"])

            # one batch: left out, None, empty text and given values side by side
            rows = await insert_many(
                [
                    {"name": "bare", "badge": "1"},
                    {"name": "none", "badge": "2", "status": None, "remote": None, "leave_days": None, "joined": None},
                    {"name": "blank", "badge": "3", "status": "", "remote": "  ", "leave_days": "", "joined": ""},
                    {"name": "given", "badge": "4", "status": "Left", "remote": False, "leave_days": 0, "disability": "Low vision"},
                ]
            )
            assert [defaulted(rows[n]) for n in ("bare", "none", "blank")] == [filled] * 3
            assert all(isinstance(rows[n]["joined"], dt.date) for n in rows)
            assert defaulted(rows["given"]) == ("Left", False, 0)  # False and 0 are values, not empty
            assert rows["given"]["disability"] == "Low vision" and rows["bare"]["disability"] is None

            # a single insert() follows the same rule
            one = await PgDbProvider.insert(db, TABLE, {"name": "one", "badge": "5", "status": "", "remote": None}, conn=conn)
            assert defaulted(one) == filled

            # a required field with no default is still required, and nothing of the batch is saved
            with pytest.raises(ValidationError) as refused:
                await insert_many([{"name": "ok", "badge": "6"}, {"name": "no-badge"}])
            assert refused.value.http_status < 500 and "badge" in refused.value.public_message
            assert await conn.fetchval(f"SELECT count(*) FROM {TABLE}") == 5

            # each row changes only its own fields
            updated = await PgDbProvider.update_many(
                db,
                TABLE,
                [
                    {"id": rows["bare"]["id"], "data": {"disability": "Hearing"}},
                    {"id": rows["given"]["id"], "data": {"leave_days": 3}},
                    {"id": rows["none"]["id"], "data": {"disability": "Mobility"}},
                ],
                updated_by="u",
                conn=conn,
            )
            after = {r["name"]: r for r in updated}
            assert sorted(after) == ["bare", "given", "none"]
            assert (after["bare"]["disability"], after["bare"]["leave_days"]) == ("Hearing", 12)
            assert (after["given"]["disability"], after["given"]["leave_days"]) == ("Low vision", 3)
            assert after["none"]["disability"] == "Mobility" and {r["updated_by"] for r in updated} == {"u"}

            # an update still empties a field when told to: no default is put back
            cleared = await PgDbProvider.update_many(db, TABLE, [{"id": rows["given"]["id"], "data": {"remote": None}}], conn=conn)
            assert cleared[0]["remote"] is None
        finally:
            await conn.execute(f'DROP TABLE IF EXISTS "{TABLE}" CASCADE')
            await conn.execute("DELETE FROM _field_registry WHERE plugin = 'batchrows'")
            await conn.close()

    asyncio.run(run())
