"""A missing value for a NOT NULL column is a message that says what to fill in, not a raw database error.

validate_row already refuses a missing REQUIRED field before the write. What reaches the database is a column that has
no field of its own: above all a child row's `parent`. pgdb turns that violation into a ValidationError, the way it
already does for a foreign key or a unique one, so a caller answers 400 instead of 500."""

import os
import re
from pathlib import Path

import asyncpg
import pytest

from pgdb.validation import ValidationError, friendly_not_null_error

DSN = os.environ.get("ARC_TEST_PG_DSN")


def _violation(column=None, detail=None):
    exc = asyncpg.NotNullViolationError('null value in column "x" violates not-null constraint')
    exc.column_name = column
    exc.detail = detail
    return exc


def test_a_missing_parent_says_a_child_row_needs_one():
    err = friendly_not_null_error(_violation("parent"), table="paymententry")
    assert isinstance(err, ValidationError)
    assert "'paymententry'" in str(err) and "'parent' is required" in str(err) and "choose which one" in str(err)


def test_another_column_is_named():
    assert str(friendly_not_null_error(_violation("idx"), table="paymententry")) == "'paymententry': 'idx' is required"


def test_without_a_column_name_the_databases_detail_is_kept():
    err = friendly_not_null_error(_violation(None, "Failing row contains (...)"), table="t")
    assert "required value is missing" in str(err) and "Failing row contains" in str(err)


def test_every_write_path_that_translates_a_unique_violation_translates_this_too():
    src = (Path(__file__).resolve().parents[1] / "pgdb" / "__init__.py").read_text()
    unique = len(re.findall(r"except asyncpg\.UniqueViolationError", src))
    not_null = len(re.findall(r"except asyncpg\.NotNullViolationError", src))
    assert unique >= 4 and not_null == unique


@pytest.mark.skipif(not DSN, reason="needs ARC_TEST_PG_DSN")
@pytest.mark.asyncio
async def test_the_real_database_error_carries_what_the_message_needs():
    conn = await asyncpg.connect(DSN)
    try:
        await conn.execute("CREATE TEMP TABLE nn_line (parent uuid NOT NULL, note text)")
        with pytest.raises(asyncpg.NotNullViolationError) as raised:
            await conn.execute("INSERT INTO nn_line (note) VALUES ('x')")
        err = friendly_not_null_error(raised.value, table="nn_line")
        assert "'parent' is required" in str(err)
    finally:
        await conn.close()
