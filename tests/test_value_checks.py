"""A value a column cannot hold (too long, out of range, wrong kind) is refused by name, as a 422, before the write —
not by the database as a server error, and never cut short without saying.

The database tests need ARC_TEST_PG_DSN (they create and drop their own databases beside it); skipped otherwise."""

import asyncio
import datetime as dt
import json
import os
import secrets
from contextlib import asynccontextmanager
from decimal import Decimal
from types import SimpleNamespace
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4
from zoneinfo import ZoneInfo

import arc.tz
import asyncpg
import pytest

import pgdb
from pgdb import migrate
from pgdb.validation import ValidationError, _storage_problem, validate_storage

DSN = os.environ.get("ARC_TEST_PG_DSN")
needs_db = pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")

TYPES = {
    "name": "VARCHAR(10)", "note": "TEXT", "qty": "INTEGER", "big": "BIGINT", "price": "NUMERIC(6,2)",
    "ratio": "DOUBLE PRECISION", "active": "BOOLEAN", "born": "DATE", "at": "TIME", "seen": "TIMESTAMPTZ",
    "ref": "UUID", "extra": "JSONB",
}


@pytest.fixture(autouse=True)
def _no_boot(monkeypatch):
    """What boot() would set up: pgdb asks arc.tz for the session time zone, which reads a setting."""
    monkeypatch.setattr(arc.tz, "server_timezone", lambda: ZoneInfo("UTC"))


def refusal(data):
    with pytest.raises(ValidationError) as caught:
        validate_storage("item", TYPES, data)
    return caught.value


@pytest.mark.parametrize(
    "data, sentence",
    [
        ({"name": "x" * 11}, "'name' is too long (maximum: 10 characters)."),
        ({"name": "a\x00b"}, "'name' contains a character that can't be saved."),
        ({"name": 5}, "'name' is not a valid text value."),
        ({"qty": 3_000_000_000}, "'qty' is too large."),
        ({"qty": -3_000_000_000}, "'qty' is too small."),
        ({"qty": "abc"}, "'qty' is not a valid whole number."),
        ({"big": 2**63}, "'big' is too large."),
        ({"price": "123456"}, "'price' is too large."),
        ({"price": Decimal("9999.995")}, "'price' is too large."),
        ({"price": Decimal("1e1000000")}, "'price' is too large."),
        ({"price": "abc"}, "'price' is not a valid number."),
        ({"ratio": "abc"}, "'ratio' is not a valid number."),
        ({"active": "yes"}, "'active' must be true or false."),
        ({"born": "tomorrow"}, "'born' is not a valid date."),
        ({"at": "noon"}, "'at' is not a valid time."),
        ({"seen": "now"}, "'seen' is not a valid date and time."),
        ({"ref": "abc"}, "'ref' is not a valid ID."),
    ],
)
def test_each_refusal_names_the_column(data, sentence):
    error = refusal(data)
    assert error.public_message == sentence
    assert (error.http_status, error.http_code) == (422, "invalid_value")
    assert error.http_extra == {"field": next(iter(data))}
    assert "'item'" in str(error)


def test_every_bad_column_is_reported_at_once_and_the_value_is_only_in_the_developers_message():
    error = refusal({"name": "s3cret-value", "qty": "abc", "note": "fine"})
    assert error.public_message == "'name' is too long (maximum: 10 characters). 'qty' is not a valid whole number."
    assert "s3cret-value" in str(error) and "s3cret-value" not in error.public_message


def test_nothing_is_refused_for_empty_values_json_or_a_column_it_does_not_know():
    validate_storage("item", TYPES, {"name": None, "extra": {"any": ["thing"]}, "unknown": object()})


U = uuid4()
VALUES = [
    True, False, 0, 1, -1, 2**31 - 1, 2**31, -(2**31), -(2**31) - 1, 2**63 - 1, 2**63, 2**1100,
    1.0, 1.5, -2.5, 1e308, float("nan"), float("inf"), float("-inf"), 9999.994, 9999.995, -9999.995,
    Decimal("1.5"), Decimal("NaN"), Decimal("9999.994"), Decimal("9999.995"), Decimal("-9999.995"), Decimal("Infinity"),
    Decimal("1e-50"), 9999, 10000,
    "", "1", "abc", "12.5", " 5 ", "1e3", "1e9", "NaN", "Infinity", "true", "2026-01-01",
    "x" * 10, "x" * 11, "x" * 10 + "   ", "x" * 10 + "\t", "é" * 10, "a\x00b",
    str(U), U.hex, "{%s}" % U, U.hex[:-1], U.hex + "0", b"x",
    dt.date(2026, 1, 1), dt.datetime(2026, 1, 1, 1), dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc), dt.time(1, 2),
    U, {}, [],
]


@asynccontextmanager
async def scratch_database():
    name = f"arc_value_checks_{secrets.token_hex(4)}"
    admin = await asyncpg.connect(DSN)
    await admin.execute(f'CREATE DATABASE "{name}"')
    try:
        yield urlunsplit(urlsplit(DSN)._replace(path=f"/{name}"))
    finally:
        await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
        await admin.close()


@needs_db
async def test_the_check_refuses_exactly_what_the_database_refuses():
    """Both ways round: a value the check refuses must be one that would have failed, so nothing that saves today
    is turned away; and a value that would fail must be refused, so it is never a server error."""
    async with scratch_database() as dsn:
        conn = await asyncpg.connect(dsn, statement_cache_size=0)
        try:
            differences = []
            for sql_type in sorted(set(TYPES.values()) - {"JSONB"}):
                await conn.execute("DROP TABLE IF EXISTS p")
                await conn.execute(f"CREATE TABLE p (v {sql_type})")
                for value in VALUES:
                    try:
                        await conn.execute("INSERT INTO p VALUES ($1)", value)
                        saved = True
                    except Exception:
                        saved = False
                    if saved != (_storage_problem(value, sql_type) is None):
                        differences.append(f"{sql_type} {value!r:.60}: database {'saves' if saved else 'refuses'} it")
            assert not differences, "\n".join(differences)
        finally:
            await conn.close()


TARGET = {"fields": [{"id": "AA01", "name": "code", "type": "STRING", "length": 4, "unique": True}]}
ITEM = {
    "fields": [
        {"id": "AA01", "name": "name", "type": "STRING", "length": 10},
        {"id": "AA02", "name": "qty", "type": "INT"},
        {"id": "AA03", "name": "price", "type": "DECIMAL", "precision": 6, "scale": 2},
        {"id": "AA04", "name": "born", "type": "DATE"},
        {"id": "AA05", "name": "owner", "type": "REFERENCE", "target": "Owner", "target_field": "code"},
    ]
}


@asynccontextmanager
async def provider(tmp_path):
    (tmp_path / "schemas").mkdir()
    (tmp_path / "schemas" / "Owner.json").write_text(json.dumps(TARGET))
    (tmp_path / "schemas" / "Item.json").write_text(json.dumps(ITEM))
    async with scratch_database() as dsn:
        db = pgdb.PgDbProvider(SimpleNamespace(current_plugin=lambda: "demo", has=lambda name: False), dsn)
        db.register_model(tmp_path / "schemas")
        await db.open()
        try:
            async with db.acquire() as conn:
                plan = await migrate.build_plan(conn, db.schemas(), db.patches())
                await migrate.apply_plan(conn, plan, reference="test")
            yield db
        finally:
            await db.close()


async def names(db):
    return sorted([r["name"] for r in await db.fetch('SELECT name FROM "item"')])


@needs_db
async def test_every_write_path_refuses_by_name_and_writes_nothing(tmp_path):
    async with asyncio.timeout(60), provider(tmp_path) as db:
        await db.insert("owner", {"code": "AB12"})
        row = await db.insert("item", {"name": "first", "qty": 1, "owner": "AB12"})
        long = {"name": "x" * 11}
        writes = [
            db.insert("item", long),
            db.update("item", row["id"], long),
            db.insert_many("item", [{"name": "ok"}, long]),
            # The one PostgreSQL would have cut short: an explicit cast to VARCHAR(10) raises nothing.
            db.update_many("item", [{"id": row["id"], "data": long}]),
        ]
        for write in writes:
            with pytest.raises(ValidationError) as caught:
                await write
            assert caught.value.public_message == "'name' is too long (maximum: 10 characters)."
        assert await names(db) == ["first"]

        # A reference to a business key has that key's type, not UUID.
        with pytest.raises(ValidationError) as caught:
            await db.insert("item", {"owner": "TOOLONG"})
        assert caught.value.public_message == "'owner' is too long (maximum: 4 characters)."


@needs_db
async def test_what_saved_before_still_saves(tmp_path):
    async with asyncio.timeout(60), provider(tmp_path) as db:
        row = await db.insert("item", {"name": "x" * 10 + "  ", "qty": 1.0, "price": "12.5", "born": dt.date(2026, 1, 1)})
        assert (row["name"], row["qty"], row["price"]) == ("x" * 10, 1, Decimal("12.50"))
        [updated] = await db.update_many("item", [{"id": row["id"], "data": {"qty": 7}}])
        assert updated["qty"] == 7


@needs_db
async def test_a_bad_value_the_write_check_never_sees_is_still_a_422(tmp_path):
    async with asyncio.timeout(60), provider(tmp_path) as db:
        for query, value in (
            ('SELECT * FROM "item" WHERE id = $1', "abc"),
            ('SELECT * FROM "item" WHERE qty = $1', "abc"),
            ('SELECT $1::text::date', "someday"),
        ):
            with pytest.raises(Exception) as caught:
                await db.fetch(query, value)
            assert (caught.value.http_status, caught.value.http_code) == (422, "invalid_value")
            assert caught.value.public_message == "A value has the wrong format."


@needs_db
async def test_a_fault_in_the_query_itself_is_not_blamed_on_the_caller(tmp_path):
    async with asyncio.timeout(60), provider(tmp_path) as db:
        with pytest.raises(asyncpg.DivisionByZeroError) as caught:
            await db.fetch("SELECT 1 / $1::int", 0)
        assert not hasattr(caught.value, "http_status")


@needs_db
async def test_a_table_without_the_who_columns_is_still_written_by_a_named_user(tmp_path):
    """relay names a user (or a job) on every write. A system table declares its own columns and may have neither
    `created_by` nor `updated_by`: naming one there failed every import and export job."""
    fields = [{"id": "AA00", "name": "id", "type": "UUID", "primary_key": True}, {"id": "AA01", "name": "name", "type": "STRING", "length": 20}]
    who = [{"id": "AA02", "name": "created_by", "type": "STRING", "length": 50}]
    async with provider(tmp_path) as db:
        (tmp_path / "more").mkdir()
        (tmp_path / "more" / "_bare.json").write_text(json.dumps({"system": True, "fields": fields}))
        (tmp_path / "more" / "_made.json").write_text(json.dumps({"system": True, "fields": fields + who}))
        db.register_model(tmp_path / "more")
        async with db.acquire() as conn:
            await migrate.apply_plan(conn, await migrate.build_plan(conn, db.schemas(), db.patches()), reference="more")
        for table in ("_bare", "_made", "item"):
            one = await db.insert(table, {"name": "a"}, created_by="ann")
            two, _three = await db.insert_many(table, [{"name": "b"}, {"name": "c"}], created_by="ann")
            changed = await db.update(table, one["id"], {"name": "A"}, updated_by="bob")
            [many] = await db.update_many(table, [{"id": two["id"], "data": {"name": "B"}}], updated_by="bob")
            assert (changed["name"], many["name"]) == ("A", "B")
            assert [row.get("created_by") for row in (one, two)] == [None if table == "_bare" else "ann"] * 2
            assert [row.get("updated_by") for row in (changed, many)] == ["bob" if table == "item" else None] * 2
