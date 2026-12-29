"""
pgdb.ddl
-------------------
Renders SQL text from a pgdb.model.TableSchema. Nothing in this module
executes anything — it only produces strings, so `arc pgdb plan` can show
exactly what would run without a DB connection touching real data.

Three kinds of output:
  1. bootstrap_sql()        — once per project: pgcrypto, the two shared
                               trigger functions, and the three system
                               tables (_trash, _field_registry, _audit_*
                               are created per-plugin as they're needed).
  2. create_table_sql(...)  — a brand new table (system fields included).
  3. AlterOp render methods — one ALTER TABLE statement per differ.Op.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from .fields import Field
from .model import CHILD_SYSTEM_FIELDS, NORMAL_SYSTEM_FIELDS, TableSchema


@dataclass(frozen=True)
class RefColumn:
    """What one REFERENCE field's target actually resolves to, once every
    plugin's schemas are known — computed in pgdb.migrate.resolve_ref_columns
    (needs the full cross-plugin schema set, so it can't live on Field itself;
    see Field.target_field). `column`/`sql_type` are "id"/"UUID" for the
    default case (no target_field declared) — same shape either way so
    callers here never need two code paths for "default" vs "custom" target."""

    table: str  # physical target table
    column: str  # physical target column ("id", or a declared unique field's name)
    sql_type: str  # that column's own SQL type — the REFERENCING column must match it


# ------------------------------------------------------------------------ #
# System fields don't go through Field.sql_type() (they use sentinel types
# not in fields.CANONICAL_TYPES) — rendered explicitly here instead.
# ------------------------------------------------------------------------ #
def _system_column_sql(f: Field, *, parent_tables: Sequence[str] = ()) -> str:
    if f.id == "_id":
        # arc_uuid_generate_v7(), not Postgres's own gen_random_uuid() (v4) —
        # see BOOTSTRAP_FUNCTIONS_SQL below for why and how.
        return '"id" UUID PRIMARY KEY DEFAULT arc_uuid_generate_v7()'
    if f.id == "_parent":
        # One parent table: a real foreign key. None, or several: a column cannot point at more than one table, so
        # the same rule is kept by triggers instead (arc_child_parent_guard / arc_child_cascade, child_link_sql).
        if len(parent_tables) == 1:
            return f'"parent" UUID NOT NULL REFERENCES "{parent_tables[0]}"(id) ON DELETE CASCADE'
        return '"parent" UUID NOT NULL'
    if f.id in ("_created_at", "_updated_at"):
        return f'"{f.name}" TIMESTAMPTZ NOT NULL DEFAULT now()'
    if f.id in ("_created_by", "_updated_by"):
        # Stores the acting user's USERNAME, not a UUID — readable without a
        # join to whatever users table (if any) exists. Nullable, no FK —
        # pgdb doesn't know a "users" table exists (§3.3), which is also
        # exactly why a UUID here was never resolvable at the pgdb layer.
        return f'"{f.name}" TEXT'
    if f.id == "_state":
        return '"_state" INTEGER NOT NULL DEFAULT 0'
    raise AssertionError(f"unhandled system field id {f.id!r}")


def _user_column_sql(
    f: Field,
    *,
    owner_table: str,
    ref_columns: dict[tuple[str, str], RefColumn],
    deferred: bool = False,
) -> str:
    if f.primary_key:
        # Same shape a normal table's auto-injected id gets (_system_column_sql's
        # "_id" branch above) — just self-declared, since a "system": true table
        # has no auto-injected system_fields at all (pgdb.model). A PRIMARY KEY
        # is already NOT NULL UNIQUE, and arc_uuid_generate_v7() is a function
        # call, not a literal, so this deliberately skips the generic
        # required/default/unique rendering below (_sql_literal would wrongly
        # quote a function call as a string).
        return f'"{f.name}" UUID PRIMARY KEY DEFAULT arc_uuid_generate_v7()'
    ref = ref_columns.get((owner_table, f.name)) if f.type == "REFERENCE" else None
    # `ref` is resolved (and, for a non-default target_field, validated as
    # pointing at a real "unique": true column) by pgdb.migrate before this
    # ever runs — this function only renders, it never decides (module
    # docstring). f.sql_type() itself would silently be wrong here (always
    # "UUID" for REFERENCE — see Field.target_field's docstring), so a
    # resolved `ref` always wins when this is a REFERENCE column.
    sql_type = ref.sql_type if ref is not None else f.sql_type()
    parts = [f'"{f.name}"', sql_type]
    if f.required:
        parts.append("NOT NULL")
    if f.default is not None or f.auto_generate:
        parts.append(f"DEFAULT {default_sql(f)}")
    if ref is not None and not deferred:
        parts.append(f'REFERENCES "{ref.table}"("{ref.column}") ON DELETE RESTRICT')
    sql = " ".join(parts)
    if f.unique:
        sql += " UNIQUE"
    return sql


def _sql_literal(value) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, (dict, list)):
        # A JSON default is written as JSON text, never as Python's repr
        # ({'a': 1}), which Postgres cannot read back as JSON.
        value = json.dumps(value, sort_keys=True)
    return "'" + str(value).replace("'", "''") + "'"


#: Words a DATETIME / DATE default may use to mean "the moment the row is
#: created" rather than "the moment this migration ran". Written as a plain
#: quoted literal, Postgres would evaluate 'now' ONCE, at DDL time, and store the
#: result as a constant, so every later row got the migration's timestamp.
_NOW_WORDS = frozenset({"now", "now()", "current_timestamp"})
_TODAY_WORDS = frozenset({"today", "current_date"})


def default_sql(f: Field) -> str:
    """The SQL after `DEFAULT` for one field. A DATETIME/DATE default of
    "now"/"now()"/"current_timestamp" (or "today"/"current_date") becomes a real
    function call that Postgres runs for each new row; everything else is a
    literal. An auto-generated UUID column (Field.auto_generate) defaults to the
    function that makes every row's own `id`."""
    if f.auto_generate:
        return "arc_uuid_generate_v7()"
    value = f.default
    if f.type in ("DATETIME", "DATE") and isinstance(value, str):
        word = value.strip().lower()
        if word in _NOW_WORDS:
            return "CURRENT_DATE" if f.type == "DATE" else "now()"
        if word in _TODAY_WORDS:
            return "CURRENT_DATE" if f.type == "DATE" else "date_trunc('day', now())"
    return _sql_literal(value)


def create_table_sql(
    schema: TableSchema,
    *,
    parent_tables: Sequence[str] = (),
    ref_columns: dict[tuple[str, str], RefColumn] | None = None,
    deferred_refs: frozenset[str] = frozenset(),
) -> list[str]:
    """Returns the statements to create `schema` from nothing: the table,
    its indexes, and — for non-system tables — the soft-delete + updated_at
    triggers. A child table's `parent_tables` are the tables whose Child table field points at it: with exactly one,
    its `parent` column gets a foreign key; otherwise child_link_sql() keeps the link (the caller adds it). A `"system": true` table self-declares its own structure
    entirely (pgdb.model) and stays outside the automatic soft-delete/
    audit machinery too, same as pgdb's own _trash/_field_registry/
    _patch_history (raw SQL, never through this function, but the same
    "fully self-managed" idea)."""
    ref_columns = ref_columns or {}
    columns: list[str] = []
    for f in schema.system_fields:
        columns.append(_system_column_sql(f, parent_tables=parent_tables))
    for f in schema.fields:
        if f.is_column():
            columns.append(
                _user_column_sql(
                    f,
                    owner_table=schema.table,
                    ref_columns=ref_columns,
                    deferred=f.name in deferred_refs,
                )
            )
    # Table-level constraints mixed into the same paren'd list Postgres
    # already accepts column defs in — a brand-new table gets its
    # unique_together groups inline here; an EXISTING table picking one up
    # on a later migrate goes through unique_together_sql's ALTER TABLE
    # instead (see its own docstring for why: no "ADD CONSTRAINT IF NOT
    # EXISTS" exists in Postgres, unlike CREATE INDEX).
    for ut in schema.unique_together:
        cols = ", ".join(f'"{c}"' for c in ut["fields"])
        columns.append(f'CONSTRAINT "{ut["key"]}" UNIQUE ({cols})')

    stmts = [
        f'CREATE TABLE IF NOT EXISTS "{schema.table}" (\n    ' + ",\n    ".join(columns) + "\n)"
    ]
    stmts += index_sql(schema)
    if not schema.system:
        stmts += trigger_attach_sql(schema.table)
    return stmts


def foreign_key_sql(table: str, column: str, ref: RefColumn) -> str:
    """The foreign key of a REFERENCE column that exists already."""
    return (
        f'ALTER TABLE "{table}" ADD CONSTRAINT "{table}_{column}_fkey" FOREIGN KEY ("{column}") '
        f'REFERENCES "{ref.table}"("{ref.column}") ON DELETE RESTRICT'
    )


def deferred_foreign_key_sql(table: str, column: str, ref: RefColumn) -> str:
    """The foreign key of a REFERENCE that points around a circle, added after
    both tables exist. NO ACTION + DEFERRABLE INITIALLY IMMEDIATE: checked
    straight away like the usual RESTRICT key, but a transaction may say
    SET CONSTRAINTS ... DEFERRED to fill both sides before the check."""
    return (
        f'ALTER TABLE "{table}" ADD CONSTRAINT "{table}_{column}_fkey" FOREIGN KEY ("{column}") '
        f'REFERENCES "{ref.table}"("{ref.column}") ON DELETE NO ACTION DEFERRABLE INITIALLY IMMEDIATE'
    )


def index_method(schema: TableSchema, idx: dict) -> str:
    """The access method index_sql() picks for one declared index: "gin" for a
    lone JSONB field, "btree" for everything else."""
    if len(idx["fields"]) == 1:
        field = schema.columns_by_name.get(idx["fields"][0])
        if field is not None and field.sql_type() == "JSONB":
            return "gin"
    return "btree"


def create_index_sql(schema: TableSchema, idx: dict) -> str:
    """CREATE INDEX for one declared index (no IF NOT EXISTS: the planner has
    already checked that it is missing, so a clash is a real error)."""
    cols = ", ".join(f'"{c}"' for c in idx["fields"])
    using = "USING GIN " if index_method(schema, idx) == "gin" else ""
    return f'CREATE INDEX "{idx["key"]}" ON "{schema.table}" {using}({cols})'


def index_sql(schema: TableSchema) -> list[str]:
    """Every declared index defaults to Postgres's own default access
    method (B-tree, via no `USING` clause at all) — except a single-field
    index on a JSONB column (JSON or MULTIFILE — both physically JSONB),
    which gets `USING GIN` instead: B-tree can only help a JSONB column
    with whole-document equality, GIN is what actually serves `@>`/`?`/
    `?&`/`?|` containment queries, so there's no real case where a lone
    JSONB field would WANT B-tree. A JSONB field combined with others in
    the same composite index still gets plain B-tree — GIN's containment
    semantics don't compose with equality on sibling columns the way a
    composite B-tree does, so that combination is left as-is rather than
    guessed at."""
    stmts = []
    for idx in schema.indexes:
        cols = ", ".join(f'"{c}"' for c in idx["fields"])
        using = ""
        if len(idx["fields"]) == 1:
            field = schema.columns_by_name.get(idx["fields"][0])
            if field is not None and field.sql_type() == "JSONB":
                using = "USING GIN "
        stmts.append(f'CREATE INDEX IF NOT EXISTS "{idx["key"]}" ON "{schema.table}" {using}({cols})')
    return stmts


def unique_together_sql(table: str, group: dict) -> str:
    """ADD CONSTRAINT for one unique_together group on an EXISTING table —
    used when a later migrate adds a group that wasn't there before (a
    brand-new table gets its groups rendered inline in create_table_sql
    instead, since CREATE TABLE can just list them as table constraints).

    Unlike index_sql's `CREATE INDEX IF NOT EXISTS`, Postgres has no `ADD
    CONSTRAINT IF NOT EXISTS` — this always renders the statement
    unconditionally; pgdb.migrate only calls it for a group
    pgdb.introspect.constraint_exists() has already confirmed is
    genuinely new, so idempotency is the caller's job, not this
    function's (same "renders, never decides" split every other function
    in this module already follows)."""
    cols = ", ".join(f'"{c}"' for c in group["fields"])
    return f'ALTER TABLE "{table}" ADD CONSTRAINT "{group["key"]}" UNIQUE ({cols})'


def drop_unique_together_sql(table: str, key: str) -> str:
    return f'ALTER TABLE "{table}" DROP CONSTRAINT IF EXISTS "{key}"'


def trigger_attach_sql(table: str) -> list[str]:
    """Every non-system table gets both shared trigger functions attached.
    The functions themselves are created once, in bootstrap_sql()."""
    return [
        f'DROP TRIGGER IF EXISTS arc_set_updated_at ON "{table}"',
        f'CREATE TRIGGER arc_set_updated_at BEFORE UPDATE ON "{table}" '
        f"FOR EACH ROW EXECUTE FUNCTION arc_set_updated_at()",
        f'DROP TRIGGER IF EXISTS arc_soft_delete_to_trash ON "{table}"',
        f'CREATE TRIGGER arc_soft_delete_to_trash AFTER INSERT OR UPDATE ON "{table}" '
        f"FOR EACH ROW EXECUTE FUNCTION arc_soft_delete_to_trash()",
    ]


# ------------------------------------------------------------------------ #
# Bootstrap. Split in two so a pgdb upgrade that fixes shared trigger
# logic actually reaches an already-bootstrapped project:
#   * BOOTSTRAP_STRUCTURAL_SQL — extension + system tables. Only ever
#     needed once; migrate.build_plan only includes it when _field_registry
#     doesn't exist yet.
#   * BOOTSTRAP_FUNCTIONS_SQL — the shared trigger functions, all
#     CREATE OR REPLACE. Re-applied on EVERY `arc pgdb migrate`, so a
#     newer pgdb version's fix to arc_soft_delete_to_trash (say) lands on
#     the next migrate, not just on a brand new project.
#
# Known gap, not new: BOOTSTRAP_STRUCTURAL_SQL is CREATE TABLE IF NOT EXISTS
# only — a project that already bootstrapped BEFORE a system table's own
# shape changed here (e.g. _field_registry.ref_field, added for
# target_field/§ pgdb.migrate.resolve_ref_columns) does NOT get that
# column automatically; pgdb has no self-migration story for its OWN
# system tables yet, only for business schemas. Until that exists, an
# already-bootstrapped project picking up a pgdb change like this one
# needs the ALTER run by hand once (e.g. `ALTER TABLE _field_registry ADD
# COLUMN ref_field TEXT`). `precision`/`scale` (added alongside the DECIMAL
# diffing fix, pgdb.migrate._diff_table) are the same class of change —
# an already-bootstrapped project needs `ALTER TABLE _field_registry ADD
# COLUMN precision INTEGER, ADD COLUMN scale INTEGER` run by hand once.
# Existing DECIMAL fields already in the registry will read back NULL for
# both until their next migrate re-registers them — the diff below treats
# that as "unknown, therefore changed" (same safe-by-default posture as
# every other destructive classification here), so the very next migrate
# after this upgrade will show a one-time, harmless ALTER COLUMN TYPE
# review op for each of them even though nothing really changed.
#
# The reverse also happens — a column can be REMOVED here without an
# automatic DROP either. `_field_registry."index"` (a BOOLEAN) was dead from
# the start: nothing wrote or read it. Removed here as dead-code cleanup; an
# already-bootstrapped project keeps the orphaned column until an operator
# runs `ALTER TABLE _field_registry DROP COLUMN "index"` by hand. Named
# indexes are tracked in their own table, _index_registry (below), not in a
# _field_registry column.
# ------------------------------------------------------------------------ #
#: Finds the `_trash` entry of a given deleted row. Admin asks for it after every delete (the undo id); without
#: this index each delete read the whole of `_trash`, so deletes got slower the more had ever been deleted.
TRASH_ROW_INDEX = "idx_trash_row_id"
TRASH_ROW_INDEX_SQL = (
    f'CREATE INDEX IF NOT EXISTS "{TRASH_ROW_INDEX}" ON _trash ("table", (snapshot->>\'id\'), id DESC) '
    "WHERE drop_type = 'Row' AND restored_at IS NULL"
)

BOOTSTRAP_STRUCTURAL_SQL: list[str] = [
    "CREATE EXTENSION IF NOT EXISTS pgcrypto",
    # -- _patch_history: durable per-table audit log of every applied schema
    # change, from either source — a generated schema-diff migration file
    # (kind='schema') or an explicit patches/<table>.json (kind='patch').
    # Distinct from _field_registry, which only ever holds CURRENT state
    # (overwritten on every apply) — this is the history that survives it.
    """
    CREATE TABLE IF NOT EXISTS _patch_history (
        plugin      TEXT NOT NULL,
        "table"     TEXT NOT NULL,
        reference   TEXT NOT NULL,
        kind        TEXT NOT NULL CHECK (kind IN ('schema', 'patch')),
        applied_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (plugin, "table", kind, reference)
    )
    """,
    # -- _routines_history: which plugins/<name>/routines/*.py files have
    # already run (pgdb.routines). One row per (plugin, routine file stem);
    # `checksum` is the file's sha256 at the time it ran, so a later edit
    # to an already-applied routine can be flagged instead of silently
    # ignored. Like _unique_together below, a whole new table: an
    # already-bootstrapped project picks it up on its next migrate
    # (bootstrap_applied() checks for it by name).
    """
    CREATE TABLE IF NOT EXISTS _routines_history (
        plugin      TEXT NOT NULL,
        name        TEXT NOT NULL,
        applied_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
        duration    DOUBLE PRECISION NOT NULL,
        checksum    TEXT NOT NULL,
        PRIMARY KEY (plugin, name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS _field_registry (
        id          TEXT NOT NULL,
        name        TEXT NOT NULL,
        "table"     TEXT NOT NULL,
        type        TEXT NOT NULL,
        length      INTEGER,
        precision   INTEGER,
        scale       INTEGER,
        reqd        BOOLEAN NOT NULL DEFAULT FALSE,
        "unique"    BOOLEAN NOT NULL DEFAULT FALSE,
        "default"   TEXT,
        ref_table   TEXT,
        ref_field   TEXT,
        source      TEXT NOT NULL DEFAULT 'schema' CHECK (source IN ('schema', 'patch')),
        plugin      TEXT NOT NULL,
        options     TEXT,
        created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
        updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY ("table", id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS _trash (
        id           UUID PRIMARY KEY DEFAULT arc_uuid_generate_v7(),
        "table"      TEXT NOT NULL,
        drop_type    TEXT NOT NULL CHECK (drop_type IN ('Table', 'Column', 'Row')),
        snapshot     JSONB NOT NULL,
        deleted_by   TEXT,
        deleted_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
        restored_at  TIMESTAMPTZ
    )
    """,
    TRASH_ROW_INDEX_SQL,
    # -- _unique_together: "the composite-unique groups as of the last
    # successful migration" — the registry pgdb.migrate diffs a schema's
    # declared unique_together list against, the same role _field_registry
    # plays for individual fields. A separate table rather than more
    # _field_registry columns because a group spans MULTIPLE fields, not
    # one row per field; `fields` is stored as a real Postgres TEXT[] (not
    # JSONB) since nothing here ever needs to query inside it, only compare
    # it whole. Added here rather than via an ALTER on an already-
    # bootstrapped project (contrast _field_registry's own precision/scale
    # note above): bootstrap_applied() checks for this table BY NAME, so an
    # existing project simply re-runs this CREATE TABLE IF NOT EXISTS block
    # on its very next migrate — no manual ALTER needed, since this is a
    # whole new table, not a new column on one that already exists.
    """
    CREATE TABLE IF NOT EXISTS _unique_together (
        "table"     TEXT NOT NULL,
        "key"       TEXT NOT NULL,
        fields      TEXT[] NOT NULL,
        plugin      TEXT NOT NULL,
        created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
        updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY ("table", "key")
    )
    """,
    # -- _index_registry: "the named indexes as of the last successful
    # migration" — what lets a later migrate notice that an index was REMOVED
    # from a schema/patch file (and drop it) instead of leaving it in the
    # database for ever. Index keys are database-wide names, so the key alone
    # is the primary key. `fields` keeps the declared column list, in order.
    # A whole new table like _unique_together: an already-bootstrapped project
    # gets it on its next migrate (bootstrap_applied() checks it by name).
    """
    CREATE TABLE IF NOT EXISTS _index_registry (
        "key"       TEXT PRIMARY KEY,
        "table"     TEXT NOT NULL,
        fields      TEXT[] NOT NULL,
        plugin      TEXT NOT NULL,
        created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
        updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
]

BOOTSTRAP_FUNCTIONS_SQL: list[str] = [
    # _field_registry.options (a SELECT field's options as JSON text) was added
    # after the table first shipped. Added here, with IF EXISTS / IF NOT EXISTS,
    # so an already-bootstrapped project picks it up on its next migrate without
    # a manual ALTER; a project that is not bootstrapped yet gets it from the
    # CREATE TABLE below.
    "ALTER TABLE IF EXISTS _field_registry ADD COLUMN IF NOT EXISTS options TEXT",
    # UUID v7 (time-ordered: 48-bit millisecond timestamp prefix, then version, variant and a tail), not Postgres's
    # built-in gen_random_uuid() (v4, fully random) — a v4 PK causes real B-tree fragmentation on every insert (each
    # one lands on a random leaf page); v7 mostly appends, like a sequential int PK would, while keeping UUID's
    # distributed-uniqueness property.
    #
    # Every table's `id` default, `_trash` and every `_audit_*` table call THIS function by name, which is why it
    # exists as a function of its own and is never dropped: what is behind the name can change without touching a
    # table. It is re-applied on every migrate, and the body is chosen then, by the server's version:
    #   * PostgreSQL 18 and newer: native uuidv7(). About three times faster, and strictly increasing within a
    #     session (the spare bits after the timestamp carry a counter). A plain `SELECT uuidv7()` in LANGUAGE sql can
    #     also be inlined into the column default.
    #   * Older servers (14 to 17 have no uuidv7()): a hand-rolled body, which needs pgcrypto for gen_random_bytes.
    #     It puts the part of the current millisecond that has already passed into the 12 spare bits that follow
    #     the version (RFC 9562, section 6.2, method 3), so ids made in one session come out in creation order, as
    #     with the native function. Without that, the random bytes straight after the millisecond left about half of
    #     the ids made within one millisecond sorting before the one made just ahead of them, which also made an
    #     audit history read with ORDER BY id DESC occasionally wrong. The fraction has microsecond resolution, so
    #     two ids made in the very same microsecond are the only ones left unordered.
    # A server upgraded in place (pg_upgrade) keeps the old body until the next migrate swaps it. Every body is a
    # valid RFC 9562 version-7 id with the millisecond timestamp in the same place, so arc.uuid7.extract_timestamp()
    # reads any of them, and ids from before and after a swap sort together by time.
    """
    DO $arc_uuid_dispatch$
    BEGIN
        IF current_setting('server_version_num')::int >= 180000 THEN
            EXECUTE $arc_uuid_native$
                CREATE OR REPLACE FUNCTION arc_uuid_generate_v7() RETURNS uuid AS $fn$
                    SELECT uuidv7()
                $fn$ LANGUAGE sql VOLATILE
            $arc_uuid_native$;
        ELSE
            EXECUTE $arc_uuid_handrolled$
                CREATE OR REPLACE FUNCTION arc_uuid_generate_v7() RETURNS uuid AS $fn$
                DECLARE
                    micros bigint;
                    frac integer;
                    result bytea;
                BEGIN
                    micros := floor(extract(epoch FROM clock_timestamp()) * 1000000)::bigint;
                    -- the part of this millisecond that has passed, as 12 bits (0 to 4095)
                    frac := ((micros % 1000) * 4096) / 1000;
                    result := substring(int8send(micros / 1000) FROM 3 FOR 6) || gen_random_bytes(10);
                    result := set_byte(result, 6, 112 | (frac >> 8));   -- version 7 in the high nibble, then the top 4 bits
                    result := set_byte(result, 7, frac & 255);          -- the low 8 bits of the fraction
                    result := set_byte(result, 8, (get_byte(result, 8) & 63) | 128);  -- variant bits
                    RETURN encode(result, 'hex')::uuid;
                END;
                $fn$ LANGUAGE plpgsql VOLATILE
            $arc_uuid_handrolled$;
        END IF;
    END
    $arc_uuid_dispatch$
    """,
    # Only bumps updated_at when the row actually changed — pgdb.update()
    # has no dirty-check of its own (it only guards "zero columns to set at
    # all", pgdb/__init__.py), so a caller that saves a row with the
    # SAME values it already has used to still issue a real UPDATE that
    # unconditionally bumped updated_at (and, on an audited table, wrote a
    # before==after row to _audit_* — see arc_audit_{plugin} below, which
    # this fix also protects). Every OTHER caller of pgdb.update() besides
    # the one place that added its own client-side dirty-check would
    # reproduce that exact bug; fixing it here, in the one function every
    # non-system table's UPDATE already goes through, protects all of them
    # at once, at zero extra cost on the genuine-change path (BEFORE
    # triggers already see both OLD and NEW for free — no extra query).
    # Compares everything EXCEPT updated_at itself (which would otherwise
    # always look "different" — OLD.updated_at is whatever it was last set
    # to, NEW.updated_at hasn't been assigned yet at this point) using
    # jsonb's `-` key-removal operator.
    """
    CREATE OR REPLACE FUNCTION arc_set_updated_at() RETURNS trigger AS $$
    BEGIN
        IF to_jsonb(OLD) - 'updated_at' IS DISTINCT FROM to_jsonb(NEW) - 'updated_at' THEN
            NEW.updated_at := now();
        END IF;
        RETURN NEW;
    END;
    $$ LANGUAGE plpgsql
    """,
    # AFTER trigger: it runs inside the SAME transaction as the UPDATE that
    # set _state=99 (an AFTER ROW trigger fires after that statement's row
    # change, NOT after commit — which is exactly what lets a rolled-back
    # batch take its trash snapshots down with it), but after the row change
    # is complete, so deleting the row here doesn't fight the original
    # statement. Snapshots OLD (the row as it was right before the
    # delete) so a _trash row always holds real pre-delete business data —
    # recovery is then a plain re-insert, no special-casing for whatever
    # _state used to mean. Cascades to child tables via _field_registry
    # (type = 'TABLE' rows whose ref_table is this table) by setting THEIR
    # _state to 99 rather than deleting them directly — since child tables
    # carry this same trigger, the cascade recurses on its own.
    """
    CREATE OR REPLACE FUNCTION arc_soft_delete_to_trash() RETURNS trigger AS $$
    DECLARE
        child RECORD;
    BEGIN
        IF NEW._state <> 99 OR (TG_OP = 'UPDATE' AND OLD._state = 99) THEN
            RETURN NULL;
        END IF;

        -- Read updated_by via to_jsonb() rather than NEW.updated_by directly:
        -- this same function is attached to every non-system table, and a
        -- direct field reference would raise "record NEW has no field
        -- updated_by" on any future table shape that happens to lack the
        -- column (normal and child tables both have it today, but system
        -- tables never get this trigger attached at all either way).
        -- ->>'...' just yields NULL when the key is absent, so this stays
        -- correct regardless of exactly which shape a given table has.
        INSERT INTO _trash ("table", drop_type, snapshot, deleted_by, deleted_at)
        VALUES (TG_TABLE_NAME, 'Row', to_jsonb(OLD), to_jsonb(NEW)->>'updated_by', now());

        -- This table's own TABLE-type fields point at its children (the
        -- field lives HERE, ref_table names the child table it owns) — NOT
        -- the other way around.
        FOR child IN
            SELECT DISTINCT ref_table AS name
            FROM _field_registry
            WHERE "table" = TG_TABLE_NAME AND type = 'TABLE' AND ref_table IS NOT NULL
        LOOP
            -- updated_by too: a child row is deleted by whoever deleted its parent, and that is who its own
            -- history (arc_audit_*) and its Trash entry should name — not whoever last edited it.
            EXECUTE format(
                'UPDATE %I SET _state = 99, updated_by = COALESCE($2, updated_by) '
                'WHERE parent = $1 AND _state IS DISTINCT FROM 99',
                child.name
            ) USING OLD.id, to_jsonb(NEW)->>'updated_by';
        END LOOP;

        EXECUTE format('DELETE FROM %I WHERE id = $1', TG_TABLE_NAME) USING OLD.id;
        RETURN NULL;
    END;
    $$ LANGUAGE plpgsql
    """,
    # A child row's `parent` must be the id of a row in one of the tables whose Child table field points at its table.
    # With exactly one such table that is a plain foreign key. A column can't be a foreign key to two tables, and a
    # child table that no parent points at yet has none to point at: for those (child_link_sql below) this trigger
    # keeps the same rule. TG_ARGV is the list of parent tables; none means no row can be added until one points at it.
    # The error is a foreign_key_violation (23503), so a caller handles it like the foreign key it stands in for.
    """
    CREATE OR REPLACE FUNCTION arc_child_parent_guard() RETURNS trigger AS $$
    DECLARE
        parent_table text;
        found boolean;
    BEGIN
        IF TG_OP = 'UPDATE' AND NEW.parent IS NOT DISTINCT FROM OLD.parent THEN
            RETURN NEW;
        END IF;
        IF TG_NARGS = 0 THEN
            RAISE EXCEPTION 'insert or update on table "%" violates its parent link: no table has a Child table field '
                'for it yet, so it cannot hold rows', TG_TABLE_NAME
                USING ERRCODE = '23503';
        END IF;
        FOREACH parent_table IN ARRAY TG_ARGV LOOP
            EXECUTE format('SELECT EXISTS (SELECT 1 FROM %I WHERE id = $1)', parent_table) INTO found USING NEW.parent;
            IF found THEN
                RETURN NEW;
            END IF;
        END LOOP;
        RAISE EXCEPTION 'insert or update on table "%" violates its parent link: parent % is not a row of %',
            TG_TABLE_NAME, NEW.parent, array_to_string(TG_ARGV, ' or ')
            USING ERRCODE = '23503';
    END;
    $$ LANGUAGE plpgsql
    """,
    # What ON DELETE CASCADE does for the foreign key, for the parents of a child that has none (see above): a row of a
    # parent table that is really deleted takes its child rows with it. TG_ARGV[0] is the child table. (A row deleted
    # through the app is soft-deleted first, and arc_soft_delete_to_trash has already moved the child rows to the
    # Trash by then; this is for a DELETE typed by hand.)
    """
    CREATE OR REPLACE FUNCTION arc_child_cascade() RETURNS trigger AS $$
    BEGIN
        EXECUTE format('DELETE FROM %I WHERE parent = $1', TG_ARGV[0]) USING OLD.id;
        RETURN OLD;
    END;
    $$ LANGUAGE plpgsql
    """,
]


# ------------------------------------------------------------------------ #
# A child table's link to its parent tables (the tables whose Child table field points at it).
#   * exactly one parent table -> a foreign key on `parent` (ON DELETE CASCADE), as it always was;
#   * none, or several         -> no foreign key (a column can't have two targets): arc_child_parent_guard on the child
#     and arc_child_cascade on each parent keep the same rule.
# ------------------------------------------------------------------------ #
CHILD_GUARD_TRIGGER = "arc_child_parent"


def child_cascade_trigger(child: str) -> str:
    """The name of the DELETE trigger a parent table carries for `child`. Postgres cuts an identifier at 63
    characters without a word, so a long table name is shortened with a hash of itself instead."""
    name = f"arc_child_{child}"
    if len(name) <= 63:
        return name
    import hashlib

    return f"arc_child_{hashlib.md5(child.encode()).hexdigest()[:20]}_{child[:20]}"[:63]


def child_cascades_off_sql(child: str) -> str:
    """Takes the DELETE trigger for `child` off every table that carries it. For a child table that is renamed or
    dropped: a trigger left behind looks for the table under its old name, and no row of that parent can be deleted."""
    trigger = _sql_literal(child_cascade_trigger(child))
    return (
        f"DO $$ DECLARE parent regclass; BEGIN "
        f"FOR parent IN SELECT tgrelid::regclass FROM pg_trigger WHERE tgname = {trigger} AND NOT tgisinternal LOOP "
        f"EXECUTE format('DROP TRIGGER %I ON %s', {trigger}, parent); END LOOP; END $$"
    )


def child_foreign_key_sql(child: str, parent: str) -> list[str]:
    """The foreign key of a child table's `parent` column to its only parent table."""
    return [
        f'ALTER TABLE "{child}" ADD CONSTRAINT "{child}_parent_fkey" FOREIGN KEY ("parent") '
        f'REFERENCES "{parent}"(id) ON DELETE CASCADE'
    ]


def child_unlink_sql(child: str, parents: Sequence[str]) -> list[str]:
    """Takes the trigger-kept link off: the guard on `child` and the cascade trigger on each of `parents`."""
    out = [f'DROP TRIGGER IF EXISTS {CHILD_GUARD_TRIGGER} ON "{child}"']
    out += [f'DROP TRIGGER IF EXISTS "{child_cascade_trigger(child)}" ON "{p}"' for p in parents]
    return out


def child_link_sql(child: str, parents: Sequence[str], previous: Sequence[str] = ()) -> list[str]:
    """The trigger-kept link of `child` to `parents` (none, or two or more): the guard on the child's `parent`,
    and a cascade trigger on each parent. The old triggers go first (`previous` are the parents it was linked to
    before), so it is also what changes the list of parents."""
    names = ", ".join(_sql_literal(p) for p in sorted(parents))
    out = child_unlink_sql(child, sorted({*parents, *previous}))
    out.append(
        f'CREATE TRIGGER {CHILD_GUARD_TRIGGER} BEFORE INSERT OR UPDATE OF parent ON "{child}" '
        f"FOR EACH ROW EXECUTE FUNCTION arc_child_parent_guard({names})"
    )
    for p in sorted(parents):
        out.append(
            f'CREATE TRIGGER "{child_cascade_trigger(child)}" AFTER DELETE ON "{p}" '
            f"FOR EACH ROW EXECUTE FUNCTION arc_child_cascade({_sql_literal(child)})"
        )
    return out


def audit_table_sql(plugin: str) -> list[str]:
    table = f"_audit_{plugin}"
    return [
        f"""
        CREATE TABLE IF NOT EXISTS "{table}" (
            id          UUID PRIMARY KEY DEFAULT arc_uuid_generate_v7(),
            "table"     TEXT NOT NULL,
            row_id      UUID NOT NULL,
            changes     JSONB NOT NULL,
            changed_by  TEXT,
            changed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """,
        # admin.audit_api.list_audit_entries's real query shape: WHERE
        # row_id = $1 ORDER BY id DESC LIMIT $2 (id, not changed_at — id
        # is UUIDv7, arc_uuid_generate_v7() above, already chronological).
        # Without this, that query is a full seq scan of the whole audit
        # table on every "Row Preview" open, and only gets worse as it
        # grows — this table has no TableSchema so it never goes through
        # the normal patches/index mechanism; IF NOT EXISTS + re-run on
        # every migrate (maintenance=True in migrate.py) is how an
        # already-existing "_audit_{plugin}" table picks this up too, not
        # just a freshly created one.
        f'CREATE INDEX IF NOT EXISTS "idx_audit_{plugin}_row_id" ON "{table}" (row_id, id DESC)',
        f"""
        CREATE OR REPLACE FUNCTION arc_audit_{plugin}() RETURNS trigger AS $$
        DECLARE
            new_json    jsonb := to_jsonb(NEW);
            old_json    jsonb := to_jsonb(OLD);
            ignored     text[] := '{{}}';
            hidden      text[] := '{{}}';
            before_diff jsonb;
            after_diff  jsonb;
            recorded    jsonb;
            actor       text;
            who         text;
            col         text;
        BEGIN
            -- Who did it: the user the caller named for this transaction (pgdb sets arc.audit_by for a restore
            -- from the Trash and for a hard delete, where no updated_by is written), else the row's own stamp.
            -- changed_by goes through the jsonb representation, not a direct NEW.updated_by/OLD.updated_by
            -- struct reference: this function is shared across every audited table for the plugin, and a
            -- "system": true table (pgdb.model) self-declares its own columns — it has no auto-injected
            -- updated_by at all. ->>'key' on jsonb degrades to NULL when the key's absent instead of raising
            -- "record has no field", so this works for both table shapes without knowing which one it's on.
            actor := NULLIF(current_setting('arc.audit_by', true), '');
            who := COALESCE(
                actor,
                new_json->>'updated_by', new_json->>'created_by',
                old_json->>'updated_by', old_json->>'created_by'
            );

            IF TG_OP = 'INSERT' THEN
                -- A new row is not an update: nothing is recorded — its creation is already on the row itself
                -- (created_by/created_at). The one INSERT that is recorded is a row put back from the Trash,
                -- which says so (arc.audit_event, set by the restore for its own transaction only).
                IF current_setting('arc.audit_event', true) = 'restored' THEN
                    recorded := jsonb_build_object('event', 'restored');
                ELSE
                    RETURN NEW;
                END IF;

            ELSIF TG_OP = 'DELETE' THEN
                -- A soft delete ends in a real DELETE of a row whose _state is 99 (arc_soft_delete_to_trash):
                -- it was already recorded when _state was set, below. Any other DELETE (a "system": true
                -- table has no soft delete) is recorded here.
                IF old_json->>'_state' = '99' THEN
                    RETURN OLD;
                END IF;
                recorded := jsonb_build_object('event', 'deleted');

            ELSIF new_json->>'_state' = '99' AND old_json->>'_state' IS DISTINCT FROM '99' THEN
                -- Setting _state to 99 IS the delete: one "deleted" row, no values — the row itself goes to the
                -- Trash with all of them, and this row has who and when.
                recorded := jsonb_build_object('event', 'deleted');

            ELSE
                -- The fields' audit options, as this trigger's arguments (pgdb.ddl.audit_attach_sql): a JSON
                -- list of the fields marked audit_ignore, then of those marked audit_hide. A trigger attached
                -- without arguments (no such fields, or attached before they existed) leaves nothing out and
                -- hides nothing.
                IF TG_NARGS > 0 THEN
                    ignored := ARRAY(SELECT jsonb_array_elements_text(TG_ARGV[0]::jsonb));
                END IF;
                IF TG_NARGS > 1 THEN
                    hidden := ARRAY(SELECT jsonb_array_elements_text(TG_ARGV[1]::jsonb));
                END IF;

                -- Only the fields that really changed: each with its value before and after. The fields
                -- marked audit_ignore are never recorded — not even when the row changes in another field
                -- too — and updated_at / updated_by, which the database stamps on every change, are not
                -- something anyone edited (the audit row has its own time, and changed_by).
                SELECT COALESCE(jsonb_object_agg(n.key, old_json -> n.key), '{{}}'::jsonb),
                       COALESCE(jsonb_object_agg(n.key, n.value), '{{}}'::jsonb)
                  INTO before_diff, after_diff
                  FROM jsonb_each(new_json) AS n
                 WHERE n.key <> ALL (ignored)
                   AND n.key NOT IN ('updated_at', 'updated_by')
                   AND (old_json -> n.key) IS DISTINCT FROM n.value;

                -- Nothing left but ignored fields (a last_login_at on every sign-in) or a change that
                -- changed nothing: no history row.
                IF before_diff = '{{}}'::jsonb THEN
                    RETURN NEW;
                END IF;

                -- Fields marked audit_hide: that one changed is recorded, its value never — always four
                -- asterisks, whatever the value was and however long.
                FOREACH col IN ARRAY hidden LOOP
                    IF before_diff ? col THEN
                        before_diff := jsonb_set(before_diff, ARRAY[col], '"****"'::jsonb);
                        after_diff := jsonb_set(after_diff, ARRAY[col], '"****"'::jsonb);
                    END IF;
                END LOOP;

                -- "format": "diff" says the two sides hold only the changed fields (older rows hold the whole
                -- row twice: admin.audit_api reads both).
                recorded := jsonb_build_object('before', before_diff, 'after', after_diff, 'format', 'diff');
            END IF;

            INSERT INTO "{table}" ("table", row_id, changes, changed_by)
            VALUES (TG_TABLE_NAME, COALESCE(NEW.id, OLD.id), recorded, who);
            RETURN COALESCE(NEW, OLD);
        END;
        $$ LANGUAGE plpgsql
        """,
    ]


def audit_trigger_args(ignore: Sequence[str] = (), hide: Sequence[str] = ()) -> list[str]:
    """The audit trigger's arguments for a table's audit options (its fields marked audit_ignore / audit_hide): two
    JSON lists, or none at all when the table has neither — the trigger then records every change, as it
    always has. pgdb.migrate compares these with the live trigger's (introspect.trigger_args). Sorted: the
    trigger doesn't care about order, so moving fields around in the file is not an audit change."""
    if not ignore and not hide:
        return []
    return [json.dumps(sorted(ignore)), json.dumps(sorted(hide))]


def audit_attach_sql(
    table: str, plugin: str, ignore: Sequence[str] = (), hide: Sequence[str] = ()
) -> list[str]:
    trigger = f"arc_audit_{plugin}"
    # The names are column names pgdb.model already checked; quoted as SQL string literals all the same.
    args = ", ".join("'" + a.replace("'", "''") + "'" for a in audit_trigger_args(ignore, hide))
    return [
        f'DROP TRIGGER IF EXISTS {trigger} ON "{table}"',
        f'CREATE TRIGGER {trigger} AFTER INSERT OR UPDATE OR DELETE ON "{table}" '
        f"FOR EACH ROW EXECUTE FUNCTION {trigger}({args})",
    ]
