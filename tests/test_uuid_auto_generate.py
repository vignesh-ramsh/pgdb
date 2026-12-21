"""A UUID field's `"auto_generate": true`: a new row that leaves the field empty gets a fresh UUID (version 7, the kind
every row's own `id` is) from the database; a value that is given is kept; rows that already exist are not touched.

The file and DDL checks need nothing. The lifecycle test runs against a real PostgreSQL (ARC_TEST_PG_DSN) on a scratch
table of its own: the option switched on and off on a table that has rows, added as a new column on a table that has
rows, and then insert() / insert_many() with the field left empty, left out, and given."""

import contextlib
import importlib
import json
import os
import uuid
from types import SimpleNamespace

import pytest

import arc
from pgdb import ddl
from pgdb.migrate import default_key
from pgdb.model import SchemaError, load_schema_file

DSN = os.environ.get("ARC_TEST_PG_DSN")

NAME = {"id": "AA01", "name": "name", "type": "STRING", "length": 40, "required": True, "unique": True}
GENERATED = "arc_uuid_generate_v7()"


def _uuid_field(**extra):
    return {"id": "AA02", "name": "external_id", "type": "UUID", **extra}


def _load(tmp_path, fields, *, stem="UuidTicket", system=False):
    path = tmp_path / f"{stem}.json"
    path.write_text(json.dumps({"system": system, "fields": fields}))
    return load_schema_file(path, plugin="uuidgen")


def _field(schema, name="external_id"):
    return next(f for f in schema.fields if f.name == name)


# ------------------------------------------------------------------ the file


def test_the_option_is_off_unless_the_file_asks_for_it(tmp_path):
    assert not _field(_load(tmp_path, [NAME, _uuid_field()])).auto_generate
    assert _field(_load(tmp_path, [NAME, _uuid_field(auto_generate=True)])).auto_generate


@pytest.mark.parametrize(
    "field",
    [
        {"id": "AA02", "name": "code", "type": "STRING", "length": 10, "auto_generate": True},
        {"id": "AA02", "name": "code", "type": "INT", "auto_generate": True},
        {"id": "AA02", "name": "code", "type": "REFERENCE", "target": "Other", "auto_generate": True},
    ],
)
def test_only_a_uuid_field_can_generate(tmp_path, field):
    with pytest.raises(SchemaError, match="'auto_generate' is only valid for type UUID"):
        _load(tmp_path, [NAME, field])


def test_a_generated_field_cannot_also_have_a_default(tmp_path):
    with pytest.raises(SchemaError, match="cannot be used together"):
        _load(tmp_path, [NAME, _uuid_field(auto_generate=True, default=str(uuid.uuid4()))])


def test_a_primary_key_is_already_generated(tmp_path):
    key = {"id": "AA01", "name": "id", "type": "UUID", "primary_key": True, "auto_generate": True}
    with pytest.raises(SchemaError, match="always generated"):
        _load(tmp_path, [key], system=True)


def test_other_options_still_combine_with_it(tmp_path):
    f = _field(_load(tmp_path, [NAME, _uuid_field(auto_generate=True, required=True, unique=True)]))
    assert (f.auto_generate, f.required, f.unique) == (True, True, True)


# ------------------------------------------------------------------ the DDL


def _column_sql(schema):
    """The one line of the CREATE TABLE that declares the field."""
    statement = next(s for s in ddl.create_table_sql(schema) if '"external_id"' in s)
    return next(line.strip() for line in statement.splitlines() if '"external_id"' in line)


def test_the_column_defaults_to_the_generator(tmp_path):
    sql = _column_sql(_load(tmp_path, [NAME, _uuid_field(auto_generate=True)]))
    assert f'"external_id" UUID DEFAULT {GENERATED}' in sql


def test_required_and_unique_keep_their_place(tmp_path):
    sql = _column_sql(_load(tmp_path, [NAME, _uuid_field(auto_generate=True, required=True, unique=True)]))
    assert f'"external_id" UUID NOT NULL DEFAULT {GENERATED} UNIQUE' in sql


def test_a_plain_uuid_column_has_no_default(tmp_path):
    assert "DEFAULT" not in _column_sql(_load(tmp_path, [NAME, _uuid_field()]))


def test_the_migration_registry_records_the_generator_as_the_default(tmp_path):
    on = _field(_load(tmp_path, [NAME, _uuid_field(auto_generate=True)]))
    off = _field(_load(tmp_path, [NAME, _uuid_field()]))
    assert default_key(on) == GENERATED and default_key(off) is None


# ------------------------------------------------------------------ the database


@pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")
def test_switched_on_and_off_added_and_used(tmp_path, monkeypatch):
    import asyncpg
    from pgdb import PgDbProvider
    from pgdb import migrate as pm

    monkeypatch.setattr(arc, "tz", importlib.import_module("arc.tz"), raising=False)
    monkeypatch.setattr(arc, "settings", SimpleNamespace(get=lambda *a, **k: None), raising=False)

    def version_of(value):
        return value.version if value is not None else None

    async def run():
        conn = await asyncpg.connect(DSN)
        table = "uuidticket"

        async def migrate(schema):
            plan = await pm.build_plan(conn, [schema], [])
            await pm.apply_plan(conn, plan, reference=pm.migration_reference())
            return plan

        async def one(sql, *args):
            return await conn.fetchval(sql, *args)

        async def column_default():
            return await one(
                "SELECT column_default FROM information_schema.columns "
                "WHERE table_name = $1 AND column_name = 'external_id'",
                table,
            )

        def changes(plan):
            """The plan's ops without the step that ensures the shared trigger functions (every plan has it)."""
            return [op for op in plan.ops if "shared trigger functions" not in op.description]

        def provider(schema):
            @contextlib.asynccontextmanager
            async def conn_or(c):
                yield c

            types = SimpleNamespace(ref_columns=dict)
            checker = SimpleNamespace(_column_types=lambda sc: PgDbProvider._column_types(types, sc))
            return SimpleNamespace(
                schema=lambda t: schema,
                _check_values=lambda sc, rows: PgDbProvider._check_values(checker, sc, rows),
                _conn_or=conn_or,
                _require_homogeneous=lambda label, ks: PgDbProvider._require_homogeneous(None, label, ks),
            )

        async def insert(schema, data):
            return await PgDbProvider.insert(provider(schema), table, data, created_by="t", conn=conn)

        try:
            await conn.execute(f'DROP TABLE IF EXISTS "{table}" CASCADE')

            # 1. a plain UUID column on a table that already has rows
            plain = _load(tmp_path, [NAME, _uuid_field()])
            await migrate(plain)
            assert await column_default() is None
            for n in ("old-1", "old-2"):
                await conn.execute(f"INSERT INTO {table} (name, created_by, updated_by) VALUES ($1, 'a', 'a')", n)

            # 2. switched on: a SET DEFAULT, "new rows only" - the rows that exist stay as they were
            generated = _load(tmp_path, [NAME, _uuid_field(auto_generate=True)])
            plan = await migrate(generated)
            assert [op.kind for op in changes(plan)] == ["set_default"] and not changes(plan)[0].destructive
            assert GENERATED in changes(plan)[0].description
            assert await column_default() == GENERATED
            assert await one(f"SELECT count(*) FROM {table} WHERE external_id IS NULL") == 2
            assert changes(await migrate(generated)) == []  # and nothing is left to change

            # 3. insert(): left out, None, and empty text each get a generated v7 UUID; a given value is kept
            given = uuid.uuid4()
            made = [
                await insert(generated, {"name": "left-out"}),
                await insert(generated, {"name": "none", "external_id": None}),
                await insert(generated, {"name": "empty", "external_id": ""}),
                await insert(generated, {"name": "spaces", "external_id": "   "}),
            ]
            assert [version_of(r["external_id"]) for r in made] == [7, 7, 7, 7]
            assert len({r["external_id"] for r in made}) == 4
            kept = await insert(generated, {"name": "given", "external_id": str(given)})
            assert kept["external_id"] == given

            # 4. insert_many(): rows that give it, leave it empty, and leave it out can share one batch
            rows = await PgDbProvider.insert_many(
                provider(generated),
                table,
                [
                    {"name": "m-given", "external_id": str(uuid.uuid4())},
                    {"name": "m-none", "external_id": None},
                    {"name": "m-left-out"},
                ],
                created_by="t",
                conn=conn,
            )
            assert len(rows) == 3
            assert [version_of(r["external_id"]) for r in rows[1:]] == [7, 7]
            assert len({r["external_id"] for r in rows}) == 3

            # 5. a row that already exists is never touched by the option
            assert await one(f"SELECT count(*) FROM {table} WHERE name LIKE 'old-%' AND external_id IS NULL") == 2

            # 6. switched off: a DROP DEFAULT, and an empty field is NULL again
            plan = await migrate(plain)
            assert [op.kind for op in changes(plan)] == ["drop_default"]
            assert await column_default() is None
            assert (await insert(plain, {"name": "after-off"}))["external_id"] is None

            # 7. added as a new required column to a table that has rows: every row gets its own UUID, and the plan
            # does not call it risky (a required column with no default would fail on a table with rows)
            await conn.execute(f'ALTER TABLE "{table}" DROP COLUMN external_id')
            await conn.execute("DELETE FROM _field_registry WHERE plugin = 'uuidgen' AND name = 'external_id'")
            added = _load(tmp_path, [NAME, _uuid_field(auto_generate=True, required=True, unique=True)])
            plan = await migrate(added)
            add = next(op for op in changes(plan) if op.kind == "add_column")
            assert not add.destructive and "REVIEW" not in add.description
            total = await one(f"SELECT count(*) FROM {table}")
            assert total > 2
            assert await one(f"SELECT count(DISTINCT external_id) FROM {table}") == total
            assert await one(f"SELECT count(*) FROM {table} WHERE external_id IS NULL") == 0
        finally:
            await conn.execute(f'DROP TABLE IF EXISTS "{table}" CASCADE')
            await conn.execute("DELETE FROM _trash WHERE \"table\" = $1", table)
            await conn.execute("DELETE FROM _field_registry WHERE plugin = 'uuidgen'")
            await conn.close()

    import asyncio

    asyncio.run(run())
