"""What one change to a schema file asks of OTHER tables: the order tables are made in, the columns that refer to a
changed field, the triggers a child table leaves on its parents. Each test has a database of its own
(ARC_TEST_PG_DSN; skipped otherwise)."""

import asyncio
import importlib
import json
import os
from contextlib import asynccontextmanager
from types import SimpleNamespace
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

import arc
import pytest
from pgdb import ddl, introspect
from pgdb import migrate as pm
from pgdb.migrate import MigrationError
from pgdb.model import load_schema_file

DSN = os.environ.get("ARC_TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")


class Database:
    def __init__(self, conn, folder):
        self.conn, self.folder = conn, folder
        self.sql, self.value = conn.execute, conn.fetchval

    def load(self, schemas):
        """{"Order": [field, ...] or {"fields": [...], "child": True, ...}} as schema files would load."""
        loaded = []
        for name, spec in schemas.items():
            plugin, _, name = name.rpartition(".")  # "sales.Order": in the plugin sales
            spec = spec if isinstance(spec, dict) else {"fields": spec}
            fields = [{"id": f"AA{n:02}", **f} for n, f in enumerate(spec["fields"], 1)]
            path = self.folder / f"{name}.json"
            path.write_text(json.dumps({**spec, "fields": fields}))
            loaded.append(load_schema_file(path, plugin=plugin or "shop"))
        return loaded

    async def plan(self, schemas, **options):
        return await pm.build_plan(self.conn, self.load(schemas), [], **options)

    async def migrate(self, schemas, **options):
        """Applies the change, and then there must be nothing left to do."""
        plan = await self.plan(schemas, **options)
        await pm.apply_plan(self.conn, plan, reference=pm.migration_reference())
        again = await self.plan(schemas)
        assert [op.description for op in again.real_ops()] == []
        return plan

    async def type_of(self, table, column):
        return await self.value(
            "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = $1::text::regclass AND attname = $2",
            table, column,
        )

    async def keys(self, table):
        rows = await self.conn.fetch(
            "SELECT conname, confrelid::regclass::text AS target, condeferrable FROM pg_constraint "
            "WHERE contype = 'f' AND conrelid = $1::text::regclass ORDER BY conname", table,
        )
        return [(r["conname"], r["target"], r["condeferrable"]) for r in rows]

    async def add(self, table, **values):
        values = {"created_by": "t", "updated_by": "t", **values}
        if await self.value("SELECT count(*) FROM information_schema.columns WHERE table_name = $1 AND column_name = 'parent'", table):
            values.pop("created_by"), values.pop("updated_by")
        marks = ", ".join(f"${n}" for n in range(1, len(values) + 1))
        return await self.value(f'INSERT INTO "{table}" ({", ".join(values)}) VALUES ({marks}) RETURNING id', *values.values())


def with_database(test):
    def run(tmp_path, monkeypatch):
        monkeypatch.setattr(arc, "tz", importlib.import_module("arc.tz"), raising=False)
        monkeypatch.setattr(arc, "settings", SimpleNamespace(get=lambda *a, **k: None), raising=False)

        async def main():
            async with database(tmp_path) as db:
                await test(db)

        asyncio.run(main())

    run.__name__ = test.__name__
    return run


@asynccontextmanager
async def database(folder):
    import asyncpg

    name = f"arc_plan_{uuid4().hex[:10]}"
    admin = await asyncpg.connect(DSN)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        conn = await asyncpg.connect(urlunsplit(urlsplit(DSN)._replace(path=f"/{name}")))
        try:
            yield Database(conn, folder)
        finally:
            await conn.close()
            await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
    finally:
        await admin.close()


def text(name, length=10, **more):
    return {"name": name, "type": "STRING", "length": length, **more}


def lines(name, target):
    return {"name": name, "type": "TABLE", "target": target}


def ref(name, target, field=None, **more):
    return {"name": name, "type": "REFERENCE", "target": target, **({"target_field": field} if field else {}), **more}


def child(*fields):
    return {"child": True, "fields": list(fields)}


# ------------------------------------------------------------------ the order tables are made in


@with_database
async def test_a_table_may_refer_to_a_child_table(db):
    # by name, alarm would come first, and zone (which the child table needs) last
    await db.migrate({
        "Alarm": [ref("line", "OrderLine")],
        "Order": [text("number"), lines("lines", "OrderLine")],
        "OrderLine": child(text("item"), ref("zone", "Zone")),
        "Zone": [text("title")],
    })
    assert await db.keys("alarm") == [("alarm_line_fkey", "orderline", False)]
    assert {target for _, target, _ in await db.keys("orderline")} == {"\"order\"", "zone"}


@with_database
async def test_a_parent_may_refer_to_its_own_child_table(db):
    await db.migrate({
        "Trip": [text("number"), lines("stops", "Stop"), ref("first_stop", "Stop")],
        "Stop": child(text("place")),
    })
    assert await db.keys("trip") == [("trip_first_stop_fkey", "stop", True)]
    trip = await db.add("trip", number="1")
    stop = await db.add("stop", place="home", parent=trip)
    await db.sql("UPDATE trip SET first_stop = $1", stop)


@with_database
async def test_tables_in_a_circle_and_one_that_only_uses_it(db):
    await db.migrate({
        "Apple": [ref("bean", "Bean")],
        "Bean": [ref("corn", "Corn")],
        "Corn": [ref("bean", "Bean"), ref("corn", "Corn")],
    })
    assert await db.keys("apple") == [("apple_bean_fkey", "bean", False)]  # not part of the circle: an ordinary key
    assert await db.keys("bean") == [("bean_corn_fkey", "corn", True)]
    assert await db.keys("corn") == [("corn_bean_fkey", "bean", True), ("corn_corn_fkey", "corn", False)]


@with_database
async def test_an_existing_table_and_a_new_one_that_refer_to_each_other(db):
    before = {"Author": [text("name")]}
    await db.migrate(before)
    await db.add("author", name="ann")
    await db.migrate({
        "Author": [text("name"), ref("best", "Book"), lines("awards", "Award"), ref("last_award", "Award")],
        "Award": child(text("title")),
        "Book": [text("title"), ref("author", "Author")],
    })
    assert ("author_best_fkey", "book", False) in await db.keys("author")
    assert await db.keys("book") == [("book_author_fkey", "author", False)]


# ------------------------------------------------------------------ a field that others refer to


COUNTRY = [text("code", 4, unique=True), text("name")]


@with_database
async def test_a_longer_field_takes_the_columns_that_refer_to_it_along(db):
    city = [text("name"), ref("country", "Country", "code")]
    await db.migrate({"City": city, "Country": COUNTRY})
    await db.add("country", code="IN", name="India")
    await db.add("city", name="Madurai", country="IN")

    plan = await db.migrate({"City": city, "Country": [text("code", 12, unique=True), text("name")]})
    assert await db.type_of("city", "country") == "character varying(12)"
    assert not [op for op in plan.ops if "foreign_key" in op.kind]  # the key need not go for that
    await db.add("country", code="LONGER-CODE", name="x")
    await db.add("city", name="y", country="LONGER-CODE")
    assert len(await db.keys("city")) == 1

    # shorter: the values of both are looked at before anything changes
    with pytest.raises(MigrationError, match="is 11 characters long"):
        await db.plan({"City": city, "Country": COUNTRY})


@with_database
async def test_a_field_changes_its_type_and_so_do_the_columns_that_refer_to_it(db):
    city = [text("name"), ref("country", "Country", "code", required=True)]
    street = [ref("land", "Country", "code")]
    await db.migrate({"City": city, "Country": COUNTRY, "Street": street})
    await db.add("country", code="91", name="India")
    await db.add("city", name="Madurai", country="91")

    await db.migrate({"City": city, "Country": [{"name": "code", "type": "INT", "unique": True}, text("name")], "Street": street})
    assert [await db.type_of(t, c) for t, c in (("country", "code"), ("city", "country"), ("street", "land"))] == ["integer"] * 3
    assert await db.value("SELECT country FROM city") == 91
    assert await db.keys("city") == [("city_country_fkey", "country", False)]
    assert await db.keys("street") == [("street_land_fkey", "country", False)]


@with_database
async def test_the_reference_is_renamed_while_the_field_changes_its_type(db):
    await db.migrate({"City": [ref("country", "Country", "code")], "Country": COUNTRY})
    await db.add("country", code="91", name="India")
    await db.add("city", country="91")
    await db.migrate({"City": [ref("land", "Country", "code")], "Country": [{"name": "code", "type": "INT", "unique": True}, text("name")]})
    assert await db.type_of("city", "land") == "integer"
    assert await db.value("SELECT land FROM city") == 91
    assert len(await db.keys("city")) == 1


@with_database
async def test_one_table_at_a_time_as_the_schema_builder_does(db):
    city, longer = [ref("country", "Country", "code")], [text("code", 12, unique=True), text("name")]
    await db.migrate({"City": city, "Country": COUNTRY})
    # city's own plan leaves a target alone that has not changed yet
    alone = await db.plan({"City": city, "Country": longer}, only_table="city")
    assert alone.real_ops() == []
    await db.migrate({"City": city, "Country": longer}, only_table="country")
    assert await db.type_of("city", "country") == "character varying(12)"


@with_database
async def test_one_plugin_at_a_time(db):
    """`arc pgdb migrate --plugin geo`: the other plugin's column that refers to the field goes along."""
    from pgdb.cli import _scope_plan

    city = [ref("country", "Country", "code")]
    changed = {"trip.City": city, "geo.Country": [{"name": "code", "type": "INT", "unique": True}, text("name")]}
    await db.migrate({"trip.City": city, "geo.Country": COUNTRY})
    for plugin, types in (("trip", ["character varying(4)"] * 2), ("geo", ["integer"] * 2)):
        plan = await db.plan(changed)
        _scope_plan(plan, plugin)
        await pm.apply_plan(db.conn, plan, reference=pm.migration_reference())
        assert [await db.type_of("city", "country"), await db.type_of("country", "code")] == types
    assert (await db.plan(changed)).real_ops() == []


@with_database
async def test_a_column_left_behind_by_an_earlier_migration_is_put_right(db):
    schemas = {"City": [ref("country", "Country", "code")], "Country": COUNTRY}
    await db.migrate(schemas)
    await db.sql("ALTER TABLE city ALTER COLUMN country TYPE varchar(2)")
    await db.migrate(schemas)
    assert await db.type_of("city", "country") == "character varying(4)"


@with_database
async def test_every_type_a_reference_can_follow_is_told_apart_from_a_change(db):
    """Nothing to do right after it was made, for each type (migrate() looks again)."""
    kinds = [
        {"type": "INT"}, {"type": "DECIMAL", "precision": 9, "scale": 3}, {"type": "DATE"}, {"type": "EMAIL"},
        {"type": "DATETIME"}, {"type": "STRING", "length": 7},
    ]
    kinds = [{"name": f"f{n}", "unique": True, **kind} for n, kind in enumerate(kinds)]
    await db.migrate({"Target": kinds, "User": [ref(f["name"], "Target", f["name"]) for f in kinds]})
    kinds[1]["scale"] = 4
    await db.migrate({"Target": kinds, "User": [ref(f["name"], "Target", f["name"]) for f in kinds]})
    assert await db.type_of('"user"', "f1") == "numeric(9,4)"


# ------------------------------------------------------------------ a type change of a field with a default


@with_database
async def test_a_type_change_with_a_default(db):
    await db.migrate({"Item": [text("name"), text("size", default="7"), text("grade", default="3"), text("rank", default="5")]})
    await db.add("item", name="old")
    await db.migrate({"Item": [
        text("name"),
        {"name": "size", "type": "INT", "default": 7},  # the same default
        {"name": "grade", "type": "INT", "default": 4},  # another one
        {"name": "rank", "type": "INT"},  # none any more
    ]})
    await db.add("item", name="new")
    rows = await db.conn.fetch("SELECT name, size, grade, rank FROM item ORDER BY name")
    assert [tuple(r) for r in rows] == [("new", 7, 4, None), ("old", 7, 3, 5)]


@with_database
async def test_a_type_change_with_a_default_and_a_new_name(db):
    await db.migrate({"Item": [text("size", default="7")]})
    await db.migrate({"Item": [{"name": "width", "type": "INT", "default": 7}]})
    await db.add("item")
    assert await db.value("SELECT width FROM item") == 7


# ------------------------------------------------------------------ a child table is renamed


KID = child(text("note"))


def parents(target, **more):
    return {"Order": [text("number"), lines("lines", target)], "Quote": [text("number"), lines("lines", target)], **more}


async def deletes_take_their_lines(db, table, kid):
    row, other = await db.add(table, number="1"), await db.add(table, number="2")
    await db.add(kid, note="a", parent=row)
    await db.add(kid, note="b", parent=other)
    await db.sql(f'DELETE FROM "{table}" WHERE id = $1', row)
    assert await db.value(f'SELECT string_agg(note, \',\') FROM "{kid}"') == "b"
    await db.sql(f'DELETE FROM "{table}"')
    assert await db.value(f'SELECT count(*) FROM "{kid}"') == 0


@with_database
async def test_rows_can_be_deleted_after_a_child_table_was_renamed(db):
    await db.migrate(parents("Line", Line=KID))
    await db.migrate(parents("Entry", Entry=KID), renames={"line": "entry"}, allow_drops=True)
    for table in ("order", "quote"):
        assert not await introspect.trigger_exists(db.conn, table, ddl.child_cascade_trigger("line"))
        await deletes_take_their_lines(db, table, "entry")


@with_database
async def test_a_parent_of_two_is_renamed(db):
    await db.migrate(parents("Line", Line=KID))
    await db.add("line", note="kept", parent=await db.add("order", number="9"))
    await db.migrate({"Sale": [text("number"), lines("lines", "Line")], "Quote": [text("number"), lines("lines", "Line")], "Line": KID},
                     renames={"order": "sale"}, allow_drops=True)
    assert await db.value("SELECT note FROM line") == "kept"
    await db.sql("DELETE FROM sale")
    for table in ("sale", "quote"):
        await deletes_take_their_lines(db, table, "line")


@with_database
async def test_a_child_table_that_is_gone_leaves_nothing_on_its_parents(db):
    await db.migrate(parents("Line", Line=KID))
    await db.migrate({"Order": [text("number")], "Quote": [text("number")]}, allow_drops=True)
    for table in ("order", "quote"):
        await db.add(table, number="1")
        await db.sql(f'DELETE FROM "{table}"')


@with_database
async def test_what_an_earlier_rename_left_behind_is_cleared_away(db):
    schemas = parents("Entry", Entry=KID)
    await db.migrate(schemas)
    # as the rename left it before it was fixed: a trigger that looks for a table called line
    for table in ("order", "quote"):
        await db.sql(
            f'CREATE TRIGGER "{ddl.child_cascade_trigger("line")}" AFTER DELETE ON "{table}" '
            f"FOR EACH ROW EXECUTE FUNCTION {await cascade_function(db)}('line')"
        )
    await db.migrate(schemas)
    for table in ("order", "quote"):
        await deletes_take_their_lines(db, table, "entry")


async def cascade_function(db):
    return await db.value(
        "SELECT p.proname FROM pg_trigger g JOIN pg_proc p ON p.oid = g.tgfoid WHERE g.tgname = $1 LIMIT 1",
        ddl.child_cascade_trigger("entry"),
    )


@with_database
async def test_trash_and_history_keep_up_with_a_rename(db):
    await db.migrate({"Item": {"fields": [text("name")], "audit": True}})
    await db.add("item", name="a")
    await db.sql("UPDATE item SET _state = 99")
    await db.migrate({"Thing": {"fields": [text("name")], "audit": True}}, renames={"item": "thing"}, allow_drops=True)
    assert await db.value('SELECT string_agg(DISTINCT "table", \',\') FROM _trash') == "thing"
    assert await db.value('SELECT string_agg(DISTINCT "table", \',\') FROM _audit_shop') == "thing"


# ---- a change the rows are not ready for -------------------------------------------------------------------------


@with_database
async def test_a_renamed_table_that_others_refer_to(db):
    before = {"Client": [text("code", unique=True)], "Bill": [ref("client", "Client", "code")], "Note": [ref("client", "Client")]}
    await db.migrate(before)
    client = await db.add("client", code="a")
    await db.add("bill", client="a")
    await db.add("note", client=client)
    after = {"Customer": [text("code", unique=True)], "Bill": [ref("client", "Customer", "code")], "Note": [ref("client", "Customer")]}
    plan = await db.plan(after)
    assert plan.rename_candidates == [("client", "customer")] and len(plan.needs_rename) == 2
    with pytest.raises(MigrationError, match="looks like the renamed table 'client'.*accept the rename"):
        await pm.apply_plan(db.conn, plan, reference=pm.migration_reference())
    assert await introspect.table_exists(db.conn, "client") and not await introspect.table_exists(db.conn, "customer")
    await db.migrate(after, renames={"client": "customer"})
    assert await db.value("SELECT c.code FROM bill b JOIN customer c ON c.code = b.client") == "a"
    assert await db.value("SELECT c.code FROM note n JOIN customer c ON c.id = n.client") == "a"


@with_database
async def test_a_renamed_table_that_empty_rows_refer_to_needs_no_answer(db):
    await db.migrate({"Client": [text("code", unique=True)], "Bill": [ref("client", "Client", "code")]})
    await db.add("bill")
    plan = await db.plan({"Customer": [text("code", unique=True)], "Bill": [ref("client", "Customer", "code")]})
    assert plan.rename_candidates == [("client", "customer")] and plan.needs_rename == []


@with_database
async def test_a_reference_to_another_table_is_still_refused(db):
    await db.migrate({"Client": [text("code", unique=True)], "Other": [text("code", unique=True), text("more")], "Bill": [ref("client", "Client", "code")]})
    await db.add("client", code="a")
    await db.add("bill", client="a")
    with pytest.raises(MigrationError, match="match no row"):
        await db.plan({"Client": [text("code", unique=True)], "Other": [text("code", unique=True), text("more")], "Bill": [ref("client", "Other", "code")]})


@with_database
async def test_a_field_becomes_required(db):
    await db.migrate({"Bill": [text("code"), text("name")]})
    await db.add("bill", code="a")
    await db.add("bill", code="b", name="ann")
    after = {"Bill": [text("code"), text("name", required=True)]}
    with pytest.raises(MigrationError, match="'name' on 'bill' cannot become required.*1 row.*UPDATE"):
        await db.plan(after)
    await db.sql("UPDATE bill SET name = 'bob' WHERE name IS NULL")
    await db.migrate(after)


@with_database
async def test_a_field_becomes_required_under_a_new_name(db):
    await db.migrate({"Bill": [text("code"), text("name")]})
    await db.add("bill", code="a")
    with pytest.raises(MigrationError, match='SET "name"'):
        await db.plan({"Bill": [text("code"), text("title", required=True)]})


@with_database
async def test_a_field_becomes_unique_while_two_rows_share_a_value(db):
    await db.migrate({"Bill": [text("code")]})
    await db.add("bill", code="a")
    await db.add("bill", code="a")
    after = {"Bill": [text("code", unique=True), text("more")]}
    with pytest.raises(MigrationError, match="failed.*duplicated.*Nothing was changed"):
        await pm.apply_plan(db.conn, await db.plan(after), reference=pm.migration_reference())
    assert "more" not in await introspect.live_columns(db.conn, "bill")
