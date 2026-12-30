"""`length` as rules: {"gte": 3, "lte": 20}, {"eq": 10}. The longest text is the column's own size, as with a plain
number; the shortest is checked before every write, so changing it needs no migration.

The database test needs ARC_TEST_PG_DSN (it creates and drops its own database beside it); skipped otherwise."""

import asyncio
import json
import os
import secrets
from types import SimpleNamespace
from urllib.parse import urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import arc.tz
import asyncpg
import pytest

import pgdb
from pgdb import migrate
from pgdb.fields import FieldError, parse_field
from pgdb.model import SchemaError, load_schema_file
from pgdb.validation import ValidationError, validate_row

DSN = os.environ.get("ARC_TEST_PG_DSN")


def field(length=None, ftype="STRING", **more):
    raw = {"id": "AA01", "name": "code", "type": ftype, **more}
    if length is not None:
        raw["length"] = length
    return parse_field(raw, table="item", index=0)


@pytest.mark.parametrize(
    "length, shortest, column",
    [
        (None, None, "VARCHAR(255)"),  # these two are what they always were
        (20, None, "VARCHAR(20)"),
        ({"lte": 20}, None, "VARCHAR(20)"),
        ({"gte": 3, "lte": 20}, 3, "VARCHAR(20)"),
        ({"gte": 3}, 3, "VARCHAR(255)"),
        ({"eq": 10}, 10, "VARCHAR(10)"),
        ({"gte": 10, "lte": 10}, 10, "VARCHAR(10)"),
    ],
)
def test_what_each_form_means(length, shortest, column):
    parsed = field(length)
    assert (parsed.min_length, parsed.sql_type()) == (shortest, column)


@pytest.mark.parametrize(
    "length, ftype, reason",
    [
        ({}, "STRING", "takes a number, or 'gte', 'lte' or 'eq'"),
        ({"min": 3}, "STRING", "takes a number, or 'gte', 'lte' or 'eq'"),
        ({"gte": 0}, "STRING", "'gte' in 'length' must be a whole number from 1"),
        ({"gte": True}, "STRING", "must be a whole number"),
        ({"lte": "20"}, "STRING", "must be a whole number"),
        ({"eq": 10, "gte": 3}, "STRING", "'eq' in 'length' already sets both ends"),
        ({"gte": 21, "lte": 20}, "STRING", r"\(21\) is more than 20\."),
        ({"gte": 300}, "STRING", r"\(300\) is more than 255, the longest when 'lte' is not given"),
        ({"gte": 3}, "TEXT", "only valid for EMAIL, PHONE, SELECT, STRING"),
        ({"gte": 3}, "INT", "only valid for EMAIL, PHONE, SELECT, STRING"),
        ({"eq": 5}, "PHONE", "none fits"),
        ({"gte": 22}, "PHONE", "none fits"),
        (0, "STRING", "'length' must be a whole number from 1"),
    ],
)
def test_a_rule_that_cannot_work_is_refused_when_the_file_is_read(length, ftype, reason):
    with pytest.raises(FieldError, match=reason):
        field(length, ftype)


def test_a_select_can_have_a_longest_but_no_shortest():
    assert field({"lte": 20}, "SELECT", options=["a"]).sql_type() == "VARCHAR(20)"
    with pytest.raises(FieldError, match="holds one of its options"):
        field({"gte": 3}, "SELECT", options=["a"])


def test_a_default_must_be_long_enough():
    assert field({"gte": 3}, default="new").default == "new"
    with pytest.raises(FieldError, match="the shortest allowed is 3"):
        field({"gte": 3}, default="ab")


def test_a_plain_number_on_a_type_without_a_length_is_still_ignored():
    assert field(5, "INT").sql_type() == "INTEGER"


def load(tmp_path, length):
    path = tmp_path / "item.json"
    path.write_text(json.dumps({"fields": [{"id": "AA01", "name": "code", "type": "STRING", "length": length}]}))
    return load_schema_file(path, plugin="demo")


def test_a_schema_file_takes_the_rules_and_refuses_a_misspelled_one(tmp_path):
    assert load(tmp_path, {"gte": 3, "lte": 20}).fields[0].min_length == 3
    with pytest.raises(SchemaError):
        load(tmp_path, {"gt": 3})


def refusal(f, value):
    with pytest.raises(ValidationError) as caught:
        validate_row(SimpleNamespace(table="item", fields=[f]), {f.name: value})
    return caught.value


def passes(f, value):
    validate_row(SimpleNamespace(table="item", fields=[f]), {f.name: value})


def test_a_short_text_is_refused_by_name_and_no_value_is_not():
    f = field({"gte": 3, "lte": 20})
    error = refusal(f, "ab")
    assert error.public_message == "'code' is too short (minimum: 3 characters)."
    assert (error.http_status, error.http_code, error.http_extra) == (422, "invalid_value", {"field": "code"})
    refusal(f, "")
    for fine in ("abc", "éàü", "😀😀😀", None):
        passes(f, fine)
    validate_row(SimpleNamespace(table="item", fields=[f]), {})  # an update that does not send the field

    assert refusal(field({"gte": 1}), "").public_message == "'code' is too short (minimum: 1 character)."
    assert refusal(field({"eq": 10}), "123").public_message == "'code' must be exactly 10 characters."


def test_an_email_is_checked_for_both_and_reported_once():
    f = field({"gte": 10}, "EMAIL")
    assert refusal(f, "nonsense").public_message == "'code' is not a valid email address."
    assert refusal(f, "a@b.io").public_message == "'code' is too short (minimum: 10 characters)."
    passes(f, "anna@example.com")


@pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")
async def test_every_write_path_checks_it_and_a_new_shortest_needs_no_migration(tmp_path, monkeypatch):
    monkeypatch.setattr(arc.tz, "server_timezone", lambda: ZoneInfo("UTC"))
    folder = tmp_path / "schemas"
    folder.mkdir()

    def write(length):
        fields = [{"id": "AA01", "name": "code", "type": "STRING", "length": length}, {"id": "AA02", "name": "qty", "type": "INT"}]
        (folder / "item.json").write_text(json.dumps({"fields": fields}))
        db = pgdb.PgDbProvider(SimpleNamespace(current_plugin=lambda: "demo", has=lambda name: False), dsn)
        db.register_model(folder)
        return db

    async def plan(db):
        async with db.acquire() as conn:
            return await migrate.build_plan(conn, db.schemas(), db.patches())

    async def changes(db):
        return [op.kind for op in (await plan(db)).ops if not op.maintenance]

    name = f"arc_length_{secrets.token_hex(4)}"
    dsn = urlunsplit(urlsplit(DSN)._replace(path=f"/{name}"))
    admin = await asyncpg.connect(DSN)
    await admin.execute(f'CREATE DATABASE "{name}"')
    try:
        async with asyncio.timeout(60):
            db = write(20)
            await db.open()
            first = await plan(db)
            async with db.acquire() as conn:
                await migrate.apply_plan(conn, first, reference="one")
            old = await db.insert("item", {"code": "ab", "qty": 1})
            await db.close()

            db = write({"gte": 3, "lte": 20})
            await db.open()
            assert await changes(db) == []

            for refused in (
                db.insert("item", {"code": "xy"}),
                db.update("item", old["id"], {"code": "xy"}),
                db.insert_many("item", [{"code": "fine"}, {"code": "xy"}]),
                db.update_many("item", [{"id": old["id"], "data": {"code": "xy"}}]),
            ):
                with pytest.raises(ValidationError) as caught:
                    await refused
                assert caught.value.public_message == "'code' is too short (minimum: 3 characters)."
            with pytest.raises(ValidationError):
                db.check_values("item", {"code": "xy"})

            # A row that was short before stays, and its other fields can still be changed.
            assert (await db.update("item", old["id"], {"qty": 2}))["code"] == "ab"
            assert (await db.insert("item", {"qty": 3}))["code"] is None
            assert [r["code"] for r in await db.fetch('SELECT code FROM "item" ORDER BY qty')] == ["ab", None]

            await db.close()
            db = write({"gte": 3, "lte": 30})
            await db.open()
            assert len(await changes(db)) == 1  # the longest is the column's: that one is a migration
            await db.close()
    finally:
        await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
        await admin.close()
