"""
pgdb.validation
-------------------
App-tier field validation — for what has no DB-level guarantee: the types
in fields.APP_VALIDATED_TYPES (EMAIL, PHONE, SELECT, TABLE) and a text's
shortest length (Field.min_length). REFERENCE needs
no entry here — it's a real FK constraint, the DB already enforces it.

Run from PgDbProvider.insert()/update() (see pgdb/__init__.py) so real
CRUD is exercised now, ahead of Relay; Relay's future CRUD reuses this
module rather than re-implementing per-type checks.
"""

from __future__ import annotations

import datetime as dt
import re
from decimal import ROUND_HALF_UP, Context, Decimal, InvalidOperation
from numbers import Real
from typing import Any
from uuid import UUID

from .model import TableSchema

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_PHONE_RE = re.compile(r"^\+?[0-9\s\-()]{6,20}$")
_VARCHAR_RE = re.compile(r"^VARCHAR\((\d+)\)$")
_NUMERIC_RE = re.compile(r"^NUMERIC\((\d+),\s*(\d+)\)$")
_HEX_RE = re.compile(r"^[0-9a-fA-F]{32}$")
_INT_RANGES = {"INTEGER": 2**31, "BIGINT": 2**63}

#: (public sentence, developer reason) for one value a column cannot hold.
_Problem = tuple[str, str]


class ValidationError(ValueError):
    """`str(exc)` is the full message, for a developer, the CLI and the log. An HTTP caller is told
    `public_message` with `http_status` and `http_code` instead (the gateway reads these attributes):
    no table name, no value, no list of columns."""

    def __init__(
        self,
        message: str,
        *,
        public: str = "The data is not valid.",
        status: int = 422,
        code: str = "invalid_value",
        field: str | None = None,
    ) -> None:
        super().__init__(message)
        self.public_message = public
        self.http_status = status
        self.http_code = code
        self.http_extra = {"field": field} if field else {}


def _quoted(name: str) -> str:
    return f"'{name[:64]}'"


def _key_columns(exc: Exception) -> str | None:
    """The column(s) of the constraint Postgres names in its detail: `Key (a, b)=(..)`."""
    found = re.search(r"Key \(([^)]*)\)=", getattr(exc, "detail", None) or "")
    return found.group(1).replace('"', "") if found else None


def validate_row(schema: TableSchema, data: dict[str, Any]) -> None:
    """Validates the app-tier fields of one row of `data` against `schema`.
    Raises ValidationError with every problem found (not just the first),
    so a caller can show them all at once instead of one-at-a-time."""
    problems: list[str] = []
    public: list[str] = []
    fields: list[str] = []

    for f in schema.fields:
        if f.type not in ("EMAIL", "PHONE", "SELECT") and f.min_length is None:
            continue
        value = data.get(f.name)
        if value is None:
            continue
        if f.type == "EMAIL" and not _EMAIL_RE.match(str(value)):
            problems.append(f"'{f.name}': '{value}' is not a valid email address.")
            public.append(f"{_quoted(f.name)} is not a valid email address.")
            fields.append(f.name)
        elif f.type == "PHONE" and not _PHONE_RE.match(str(value)):
            problems.append(f"'{f.name}': '{value}' is not a valid phone number.")
            public.append(f"{_quoted(f.name)} is not a valid phone number.")
            fields.append(f.name)
        elif f.min_length is not None and isinstance(value, str) and len(value) < f.min_length:
            # A text that is too long, or no text at all, is _storage_problem's to refuse.
            count = f"{f.min_length} character{'' if f.min_length == 1 else 's'}"
            sentence = f"must be exactly {count}." if f.min_length == f.length else f"is too short (minimum: {count})."
            problems.append(f"'{f.name}': {len(value)} characters, at least {f.min_length} needed (got {value!r}).")
            public.append(f"{_quoted(f.name)} {sentence}")
            fields.append(f.name)
        elif f.type == "SELECT":
            options = f.options_list()
            if value not in options:
                problems.append(f"'{f.name}': '{value}' is not one of {options}.")
                public.append(f"{_quoted(f.name)} is not an allowed value.")
                fields.append(f.name)

    if problems:
        raise ValidationError(
            f"validation failed for '{schema.table}': " + "; ".join(problems),
            public=" ".join(public),
            field=fields[0],
        )


def validate_columns_known(schema: TableSchema, data: dict[str, Any]) -> None:
    """Every key in `data` must be a real column on `schema`. insert()/
    update() (pgdb/__init__.py) build SQL identifiers directly from these
    keys (`f'"{col}"'`) — an unknown key isn't just a typo worth a clear
    error, it's an unvalidated string about to be interpolated into a SQL
    identifier position. The Query Engine (relay/query.py) already
    whitelists every column this way for reads (parse_filters); this closes
    the matching gap on the write side."""
    known = {f.name for f in schema.column_fields()}
    unknown = [k for k in data if k not in known]
    if unknown:
        raise ValidationError(
            f"'{schema.table}': unknown field(s) {sorted(unknown)} — not a declared "
            f"column (known: {sorted(known)}).",
            public=f"Unknown field: {', '.join(_quoted(str(k)) for k in sorted(unknown, key=str))}.",
            status=400,
            code="invalid_arguments",
        )


def _wrong(kind: str) -> _Problem:
    return f"is not a valid {kind}.", f"not a valid {kind}"


def _too_large(value_is_negative: bool, sql_type: str) -> _Problem:
    word = "small" if value_is_negative else "large"
    return f"is too {word}.", f"too {word} for {sql_type}"


def _text_problem(value: Any, limit: int | None) -> _Problem | None:
    if not isinstance(value, str):
        return _wrong("text value")
    if "\x00" in value:
        return "contains a character that can't be saved.", "contains a NUL character"
    # PostgreSQL drops spaces past the limit without complaint, so they don't count.
    if limit is not None and len(value) > limit and len(value.rstrip(" ")) > limit:
        return (
            f"is too long (maximum: {limit} characters).",
            f"{len(value)} characters, the column holds {limit}",
        )
    return None


def _int_problem(value: Any, sql_type: str) -> _Problem | None:
    if not hasattr(value, "__int__"):
        return _wrong("whole number")
    bound = _INT_RANGES[sql_type]
    try:
        number = int(value)
    except OverflowError:  # infinity
        return _too_large(value < 0, sql_type)
    except (ValueError, InvalidOperation):  # not a number
        return _wrong("whole number")
    return None if -bound <= number < bound else _too_large(number < 0, sql_type)


def _float_problem(value: Any) -> _Problem | None:
    if not hasattr(value, "__float__"):
        return _wrong("number")
    try:
        float(value)
    except OverflowError:
        return _too_large(value < 0, "DOUBLE PRECISION")
    except (ValueError, InvalidOperation):
        return _wrong("number")
    return None


def _decimal_problem(value: Any, precision: int, scale: int) -> _Problem | None:
    if not isinstance(value, (int, float, str, Decimal)):
        return _wrong("number")
    try:
        number = Decimal(str(value)) if isinstance(value, float) else Decimal(value)
    except (ValueError, InvalidOperation):
        return _wrong("number")
    if number.is_nan():
        return None  # NUMERIC holds NaN
    sql_type = f"NUMERIC({precision},{scale})"
    if number.is_infinite():
        return _too_large(number < 0, sql_type)
    if number and number.adjusted() >= precision - scale:
        return _too_large(number < 0, sql_type)
    # It may still round up over the limit: 9999.995 into NUMERIC(6,2) is 10000.00.
    context = Context(prec=precision + scale + 5)
    rounded = number.quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP, context=context)
    if rounded and rounded.adjusted() >= precision - scale:
        return _too_large(number < 0, sql_type)
    return None


def _is_uuid(value: Any) -> bool:
    if isinstance(value, UUID):
        return True
    return isinstance(value, str) and 32 <= len(value) <= 36 and bool(_HEX_RE.match(value.replace("-", "")))


def _storage_problem(value: Any, sql_type: str) -> _Problem | None:
    """Why a column of `sql_type` cannot hold `value`, or None. Mirrors what the driver and PostgreSQL
    accept, so nothing that saves is refused here (tests/test_value_checks.py compares the two).
    A type not listed (JSONB) is left to the database."""
    if sql_type == "TEXT":
        return _text_problem(value, None)
    if found := _VARCHAR_RE.match(sql_type):
        return _text_problem(value, int(found.group(1)))
    if sql_type in _INT_RANGES:
        return _int_problem(value, sql_type)
    if found := _NUMERIC_RE.match(sql_type):
        return _decimal_problem(value, int(found.group(1)), int(found.group(2)))
    if sql_type == "DOUBLE PRECISION":
        return _float_problem(value)
    if sql_type == "BOOLEAN":
        return None if isinstance(value, bool) else ("must be true or false.", "not true or false")
    if sql_type == "DATE":
        return None if isinstance(value, dt.date) else _wrong("date")
    if sql_type == "TIME":
        return None if isinstance(value, (dt.time, dt.datetime)) else _wrong("time")
    if sql_type == "TIMESTAMPTZ":
        return None if isinstance(value, dt.date) else _wrong("date and time")
    if sql_type == "UUID":
        return None if _is_uuid(value) else _wrong("ID")
    return None


def comparison_problem(value: Any, sql_type: str) -> str | None:
    """Why `value` can't be compared with a column of `sql_type`, or None. Not the same as what the column can hold:
    a text longer than any that is stored is a fair question (nothing matches it), and so is a number that is too
    large for a DECIMAL column. Half a whole number is not: the driver would cut it to a whole one, and find other
    rows than the ones asked for."""
    if sql_type.startswith("VARCHAR"):
        problem = _text_problem(value, None)
    elif sql_type.startswith("NUMERIC"):
        try:
            Decimal(str(value) if isinstance(value, float) else value)
            problem = _wrong("number") if isinstance(value, (bool, tuple, list)) else None
        except (TypeError, ValueError, InvalidOperation):
            problem = _wrong("number")
    elif sql_type in _INT_RANGES and (
        isinstance(value, bool) or not isinstance(value, (Real, Decimal)) or value != value // 1
    ):
        problem = _wrong("whole number")
    else:
        problem = _storage_problem(value, sql_type)
    return problem[1] if problem else None


def validate_storage(table: str, column_types: dict[str, str], data: dict[str, Any]) -> None:
    """Refuses a value its column cannot hold (too long, out of range, wrong kind) before the write,
    so the answer can name the column. PostgreSQL's own error does not say which one it was, and an
    explicit cast to VARCHAR(n), as in a bulk update, cuts long text off without any error."""
    problems: list[str] = []
    public: list[str] = []
    fields: list[str] = []
    for name, value in data.items():
        sql_type = column_types.get(name)
        if value is None or sql_type is None:
            continue
        problem = _storage_problem(value, sql_type)
        if problem is None:
            continue
        sentence, reason = problem
        problems.append(f"'{name}': {reason} (got {repr(value)[:80]}).")
        public.append(f"{_quoted(name)} {sentence}")
        fields.append(name)
    if problems:
        raise ValidationError(
            f"validation failed for '{table}': " + "; ".join(problems),
            public=" ".join(public),
            field=fields[0],
        )


def friendly_fk_error(exc: Exception, *, table: str) -> ValidationError:
    """Translates asyncpg's ForeignKeyViolationError into the same
    ValidationError shape validate_row already raises. Replaces a separate
    pre-check SELECT per REFERENCE field that used to run before every
    insert/update (pgdb/__init__.py) — the DB already enforces this via
    the real FK constraint (ON DELETE RESTRICT, pgdb.ddl), so the
    pre-check was a redundant round-trip; catching the real violation
    instead costs nothing on the success path, which is the common case.

    Constraint names for a REFERENCE column follow one deterministic
    pattern (pgdb.ddl._user_column_sql's inline `REFERENCES` clause,
    never a named CONSTRAINT — Postgres auto-names it "{table}_{column}
    _fkey"), so this can usually name the offending field; falls back to
    Postgres's own `detail` message (always present) if the pattern
    doesn't match for some reason, rather than guessing."""
    constraint = getattr(exc, "constraint_name", "") or ""
    prefix, suffix = f"{table}_", "_fkey"
    field = (
        constraint[len(prefix) : -len(suffix)]
        if constraint.startswith(prefix) and constraint.endswith(suffix)
        else None
    )
    detail = getattr(exc, "detail", None) or str(exc)
    field = field or _key_columns(exc)
    refusal = {
        "public": f"The selected {_quoted(field)} does not exist." if field else "A referenced record does not exist.",
        "code": "invalid_reference",
        "field": field,
    }
    if field:
        return ValidationError(f"'{table}': '{field}' references a row that doesn't exist ({detail})", **refusal)
    return ValidationError(f"'{table}': {detail}", **refusal)


def friendly_delete_fk_error(exc: Exception, *, table: str) -> ValidationError:
    """Translates asyncpg's ForeignKeyViolationError (or, on PostgreSQL 18,
    RestrictViolationError: the same ON DELETE RESTRICT refusal under
    another SQLSTATE) raised while DELETING
    from `table` (a real DELETE, or the arc_soft_delete_to_trash trigger's
    own internal DELETE once a soft-delete sets _state=99) — deliberately
    NOT friendly_fk_error above: that one's "{table}_{column}_fkey" naming
    convention finds the constraint ON `table` itself (an insert/update
    whose OWN column points at something missing); here the constraint
    lives on the OTHER, referencING table (some other row still points AT
    this one), so the same naming guess would either miss entirely or —
    worse — name the wrong field with the wrong ("references a row that
    doesn't exist") direction. Postgres's own `detail` ("Key (x)=(y) is
    still referenced from table \"...\""; 18 drops the word "still") already says exactly what
    happened; this just frames it instead of trying to out-guess it."""
    detail = getattr(exc, "detail", None) or str(exc)
    return ValidationError(
        f"'{table}': can't delete — {detail}",
        public="This record can't be deleted because other records depend on it.",
        status=409,
        code="in_use",
    )


def friendly_not_null_error(exc: Exception, *, table: str) -> ValidationError:
    """Translates asyncpg's NotNullViolationError the same way friendly_unique_error (below) translates a
    unique violation. validate_row already refuses a missing REQUIRED field before the write, so this is
    what is left: a column that has no field of its own, which is above all a child row's `parent` (it
    belongs to a parent row and is never a declared field). Without it the caller got a
    raw database error and a server error instead of a message that says what to fill in."""
    column = getattr(exc, "column_name", None)
    if column:
        message = (
            f"'{table}': 'parent' is required: a child row belongs to a parent row, choose which one"
            if column == "parent"
            else f"'{table}': '{column}' is required"
        )
        return ValidationError(message, public=f"{_quoted(column)} is required.", code="required", field=column)
    detail = getattr(exc, "detail", None) or str(exc)
    return ValidationError(
        f"'{table}': a required value is missing ({detail})", public="A required value is missing.", code="required"
    )


def friendly_unique_error(exc: Exception, *, table: str) -> ValidationError:
    """Translates asyncpg's UniqueViolationError the same way
    friendly_fk_error (above) translates a FK violation — a `"unique": true`
    field's constraint follows Postgres's own default naming for a plain
    column UNIQUE constraint, "{table}_{column}_key" (confirmed against a
    real migrated table, e.g. "_users_email_key"), so this can usually name
    the offending field directly instead of surfacing a raw
    UniqueViolationError traceback for what's almost always an ordinary
    operator mistake (a duplicate email, a duplicate role name)."""
    constraint = getattr(exc, "constraint_name", "") or ""
    prefix, suffix = f"{table}_", "_key"
    field = (
        constraint[len(prefix) : -len(suffix)]
        if constraint.startswith(prefix) and constraint.endswith(suffix)
        else None
    )
    detail = getattr(exc, "detail", None) or str(exc)
    columns = _key_columns(exc) or field
    if not columns:
        public = "A record with these values already exists."
    else:
        named = " and ".join(_quoted(c.strip()) for c in columns.split(","))
        public = f"A record with this {named} already exists."
    refusal = {"public": public, "status": 409, "code": "duplicate", "field": columns}
    if field:
        return ValidationError(f"'{table}': '{field}' must be unique ({detail})", **refusal)
    return ValidationError(f"'{table}': {detail}", **refusal)
