"""A child table's parents: none yet, one, or several — but never the same parent table twice.

The file checks need nothing; the lifecycle test runs against a real PostgreSQL (ARC_TEST_PG_DSN), on scratch tables of
its own: a child table made first, then linked to one parent (a foreign key), then to two (triggers, since a column
cannot be a foreign key to two tables), then back to one."""

import importlib
import json
import os
from types import SimpleNamespace

import pytest

import arc
from pgdb import ddl
from pgdb.migrate import MigrationError, _resolve_child_parents
from pgdb.model import load_schema_file

DSN = os.environ.get("ARC_TEST_PG_DSN")

NAME = {"id": "AA01", "name": "name", "type": "STRING", "length": 80, "required": True, "unique": True}


def _load(tmp_path, stem, fields, *, child=False, plugin="kids"):
    path = tmp_path / f"{stem}.json"
    path.write_text(json.dumps({"system": False, "audit": False, "child": child, "fields": fields}))
    return load_schema_file(path, plugin=plugin)


def _child(tmp_path, stem="KidLine"):
    return _load(tmp_path, stem, [{"id": "AA01", "name": "note", "type": "STRING", "length": 40}], child=True)


def _parent(tmp_path, stem, *targets):
    """A normal table with one Child table field per name in `targets` (field names line_1, line_2, ...)."""
    fields = [NAME] + [
        {"id": f"BB{i:02d}", "name": f"line_{i}", "type": "TABLE", "target": t} for i, t in enumerate(targets, 1)
    ]
    return _load(tmp_path, stem, fields)


# ------------------------------------------------------------------ the files


def test_a_child_table_may_have_no_parent_yet(tmp_path):
    assert _resolve_child_parents([_child(tmp_path)]) == {"KidLine": []}


def test_a_child_table_may_have_several_parents(tmp_path):
    schemas = [_child(tmp_path), _parent(tmp_path, "KidOrder", "KidLine"), _parent(tmp_path, "KidQuote", "KidLine")]
    assert _resolve_child_parents(schemas) == {"KidLine": ["kidorder", "kidquote"]}


def test_the_same_parent_table_may_not_point_at_a_child_twice(tmp_path):
    schemas = [_child(tmp_path), _parent(tmp_path, "KidOrder", "KidLine", "KidLine")]
    with pytest.raises(MigrationError, match="two Child table fields.*only once"):
        _resolve_child_parents(schemas)


def test_a_patch_counts_as_its_table_pointing_at_the_child(tmp_path):
    parent = _parent(tmp_path, "KidOrder", "KidLine")
    patch = _parent(tmp_path, "KidOrder", "KidLine")  # the same table again, from another file
    with pytest.raises(MigrationError, match="only once"):
        _resolve_child_parents([_child(tmp_path), parent], [patch])


def test_a_child_table_field_must_point_at_a_child_table(tmp_path):
    plain = _load(tmp_path, "KidPlain", [NAME])
    with pytest.raises(MigrationError, match='does not declare "child": true'):
        _resolve_child_parents([plain, _parent(tmp_path, "KidOrder", "KidPlain")])


def test_a_child_table_cannot_itself_own_a_child_table(tmp_path):
    inner = _child(tmp_path)
    outer = _load(
        tmp_path,
        "KidOuter",
        [{"id": "AA01", "name": "inner", "type": "TABLE", "target": "KidLine"}],
        child=True,
    )
    with pytest.raises(MigrationError, match="nested child tables"):
        _resolve_child_parents([inner, outer])


def test_the_parent_column_has_a_foreign_key_only_with_exactly_one_parent(tmp_path):
    child = _child(tmp_path)
    def column(parents):
        return next(s for s in ddl.create_table_sql(child, parent_tables=parents) if s.startswith("CREATE TABLE"))

    assert 'REFERENCES "kidorder"(id) ON DELETE CASCADE' in column(["kidorder"])
    assert "REFERENCES" not in column([])
    assert "REFERENCES" not in column(["kidorder", "kidquote"])


def test_link_sql_names_every_parent_and_the_old_ones_go(tmp_path):
    sql = "\n".join(ddl.child_link_sql("kid_line", ["b", "a"], previous=["c"]))
    assert "arc_child_parent_guard('a', 'b')" in sql
    assert 'DROP TRIGGER IF EXISTS "arc_child_kid_line" ON "c"' in sql
    assert sql.count("CREATE TRIGGER") == 3  # the guard, and one cascade for each of a and b


def test_a_long_table_name_still_gets_a_trigger_name_postgres_keeps_whole():
    name = ddl.child_cascade_trigger("t" * 63)
    assert len(name) <= 63 and name != ddl.child_cascade_trigger("t" * 62 + "u")


# ------------------------------------------------------------------ the database


@pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")
def test_a_child_table_made_first_then_linked_to_one_parent_then_two_then_one(tmp_path, monkeypatch):
    import asyncpg
    from pgdb import introspect
    from pgdb import migrate as pm

    monkeypatch.setattr(arc, "tz", importlib.import_module("arc.tz"), raising=False)
    monkeypatch.setattr(arc, "settings", SimpleNamespace(get=lambda *a, **k: None), raising=False)
    tables = ("kidline", "kidorder", "kidquote")

    async def run():
        conn = await asyncpg.connect(DSN)

        async def migrate(*schemas):
            plan = await pm.build_plan(conn, list(schemas), [])
            await pm.apply_plan(conn, plan, reference=pm.migration_reference())
            return plan

        async def refused(sql, *args):
            with pytest.raises(asyncpg.ForeignKeyViolationError):
                await conn.execute(sql, *args)

        async def one(sql, *args):
            return await conn.fetchval(sql, *args)

        async def rows_of(table, parent):
            return await one(f'SELECT count(*) FROM "{table}" WHERE parent = $1', parent)

        async def link():
            return (
                [k["table"] for k in await introspect.parent_foreign_keys(conn, "kidline")],
                await introspect.trigger_args(conn, "kidline", ddl.CHILD_GUARD_TRIGGER),
            )

        try:
            for t in tables:
                await conn.execute(f'DROP TABLE IF EXISTS "{t}" CASCADE')

            # 1. the child table alone: made, but it can hold no row until a parent points at it
            child = _child(tmp_path)
            await migrate(child)
            assert await link() == ([], [])
            await refused('INSERT INTO kidline (parent, note) VALUES (gen_random_uuid(), \'x\')')

            # 2. one parent: a real foreign key, and the guard is gone. Applied the way the Schema Builder does, one
            # table at a time: the parent's own plan also links the child its new field points at.
            order = _parent(tmp_path, "KidOrder", "KidLine")
            plan = await pm.build_plan(conn, [child, order], [], only_table="kidorder")
            await pm.apply_plan(conn, plan, reference=pm.migration_reference())
            assert any("link to kidorder (foreign key)" in op.description for op in plan.ops)
            assert await link() == (["kidorder"], None)
            order_id = await one("INSERT INTO kidorder (name, created_by, updated_by) VALUES ('o1', 'a', 'a') RETURNING id")
            await conn.execute("INSERT INTO kidline (parent, note) VALUES ($1, 'on order')", order_id)
            await refused('INSERT INTO kidline (parent, note) VALUES (gen_random_uuid(), \'x\')')

            # 3. a second parent: the key makes way for the triggers; both parents' rows can have lines
            quote = _parent(tmp_path, "KidQuote", "KidLine")
            plan = await migrate(child, order, quote)
            assert any("kidorder, kidquote (kept by triggers)" in op.description for op in plan.ops)
            assert await link() == ([], ["kidorder", "kidquote"])
            quote_id = await one("INSERT INTO kidquote (name, created_by, updated_by) VALUES ('q1', 'a', 'a') RETURNING id")
            await conn.execute("INSERT INTO kidline (parent, note) VALUES ($1, 'on quote')", quote_id)
            await refused('INSERT INTO kidline (parent, note) VALUES (gen_random_uuid(), \'x\')')
            await refused("UPDATE kidline SET parent = gen_random_uuid() WHERE note = 'on quote'")
            assert await rows_of("kidline", order_id) == 1 and await rows_of("kidline", quote_id) == 1

            # up to date: the next plan has nothing to say
            again = await pm.build_plan(conn, [child, order, quote], [])
            assert not again.has_real_changes()

            # a real DELETE of a parent row takes only its own lines (what ON DELETE CASCADE does for one parent)
            await conn.execute("DELETE FROM kidquote WHERE id = $1", quote_id)
            assert await rows_of("kidline", quote_id) == 0 and await rows_of("kidline", order_id) == 1

            # a soft delete (what the app does) moves the lines to the Trash with the row
            await conn.execute("INSERT INTO kidline (parent, note) VALUES ($1, 'second')", order_id)
            await conn.execute("UPDATE kidorder SET _state = 99 WHERE id = $1", order_id)
            assert await rows_of("kidline", order_id) == 0
            trashed = await one("SELECT count(*) FROM _trash WHERE \"table\" = 'kidline'")
            assert trashed >= 2

            # 4. back to one parent. Lines that belong to the parent being unlinked stop that: refused, not dropped
            quote_id = await one("INSERT INTO kidquote (name, created_by, updated_by) VALUES ('q2', 'a', 'a') RETURNING id")
            await conn.execute("INSERT INTO kidline (parent, note) VALUES ($1, 'keeps quote')", quote_id)
            with pytest.raises(MigrationError, match="1 of its rows belong to another table"):
                await pm.build_plan(conn, [child, order], [])
            await conn.execute("DELETE FROM kidline")
            await migrate(child, order)
            assert await link() == (["kidorder"], None)
            assert not await introspect.trigger_exists(conn, "kidquote", ddl.child_cascade_trigger("kidline"))

            # 5. no parent again: the key goes, the guard comes back, and the table holds no new rows
            await migrate(child)
            assert await link() == ([], [])
        finally:
            for t in tables:
                await conn.execute(f'DROP TABLE IF EXISTS "{t}" CASCADE')
            await conn.execute("DELETE FROM _trash WHERE \"table\" IN ('kidline', 'kidorder', 'kidquote')")
            await conn.execute("DELETE FROM _field_registry WHERE plugin = 'kids'")
            await conn.close()

    import asyncio

    asyncio.run(run())
