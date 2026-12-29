"""
pgdb — ARC provider plugin: PostgreSQL via asyncpg.

Exports `arc.pgdb`: a connection pool plus the small set of primitives
that Relay's future bounded query engine (Architecture §3.4) will build on
— acquire/transaction/execute/fetch. Deliberately NOT a query builder or an
ORM: the bounded query engine and the raw-SQL escape hatch (`arc.sql(...)`)
both belong to Relay, not here. This plugin's whole job stops at "give me a
connection, safely, with pooling".

Lifecycle note (a known simplification, not an oversight): register() only
*constructs* the provider — it does not open the pool, because register()
itself is synchronous (arc.boot() is deliberately sync-callable) while
asyncpg.create_pool() is async. The application's own async entrypoint is
expected to `await arc.pgdb.open()` on startup and `await arc.pgdb
.close()` on shutdown. Automatic lifecycle wiring belongs to a future
Gateway/arc.health design, not to this plugin.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import re
import sys
import time
import urllib.parse
from pathlib import Path
from collections.abc import Awaitable
from typing import Any, Callable
from uuid import UUID

import asyncpg

import arc  # arc.codec is stateless and importable pre-boot — same pattern relay/gateway use
from arc import sizing

from . import budget, fields, migrate, validation  # noqa: F401 - re-exported as arc.pgdb.fields / .migrate / .validation
from .model import (  # noqa: F401
    SchemaError,
    TableSchema,
    UnknownTable,
    load_patch_file,
    load_patches_dir,
    load_schema_file,
    load_schemas_dir,
)
from .validation import ValidationError  # noqa: F401

CAPABILITY = "pgdb"
#: Broadcast by the admin after a schema or patch file is deleted; every process then reads the files again.
SCHEMAS_REREAD_EVENT = "pgdb.schemas.reread"

#: What PostgreSQL raises when a DELETE (here, the UPDATE of _state to 99 whose trigger deletes the row) hits a row
#: another table still references. PostgreSQL 14 to 17 report ON DELETE RESTRICT as foreign_key_violation (23503);
#: 18 reports it as restrict_violation (23001), a separate error class, so both are caught to keep the friendly
#: "can't delete" error (validation.friendly_delete_fk_error) on every version.
_DELETE_BLOCKED_ERRORS = (asyncpg.ForeignKeyViolationError, asyncpg.RestrictViolationError)

DSN_KEY = "pgdb_dsn"
POOL_MIN_SIZE_KEY = "pgdb_pool_min_size"
POOL_MAX_SIZE_KEY = "pgdb_pool_max_size"
SLOW_QUERY_THRESHOLD_MS_KEY = "pgdb_slow_query_threshold_ms"
STATEMENT_TIMEOUT_MS_KEY = "pgdb_statement_timeout_ms"
POOL_ACQUIRE_TIMEOUT_MS_KEY = "pgdb_pool_acquire_timeout_ms"
IDLE_IN_TRANSACTION_TIMEOUT_MS_KEY = "pgdb_idle_in_transaction_timeout_ms"
TIMEOUTS_PER_CHECKOUT_KEY = "pgdb_timeouts_per_checkout"
CLIENT_QUERY_TIMEOUT_MS_KEY = "pgdb_client_query_timeout_ms"
CONNECT_TIMEOUT_MS_KEY = "pgdb_connect_timeout_ms"

#: When pgdb_client_query_timeout_ms is unset, this process gives up on a query this long after PostgreSQL's
#: own statement timeout would have stopped it: long enough that PostgreSQL's limit (the clearer error, and the
#: one that also frees the server's side) always fires first while PostgreSQL is answering at all.
_CLIENT_LIMIT_MARGIN_MS = 5_000

#: PostgreSQL keeps at most 63 bytes of application_name.
_APPLICATION_NAME_MAX = 63
#: A word of an `arc` command line that may go into application_name: a plain lower-case command name. Anything
#: else (a path, a DSN, a value, an email address) stops the label there, so no argument reaches
#: pg_stat_activity, which every user of the database can read.
_COMMAND_WORD = re.compile(r"[a-z][a-z0-9_-]{0,31}")

_logger = logging.getLogger("pgdb")


#: How long a request waits for a free connection. Short, because with a frozen PostgreSQL every request waits this long
#: before its 503; long enough to ride out a moment when all connections are busy.
DEFAULT_POOL_ACQUIRE_TIMEOUT_MS = 2_000


class PoolExhausted(TimeoutError):
    """No database connection became available: the pool is full and stayed full for
    `pgdb_pool_acquire_timeout_ms`, or PostgreSQL itself refused a new connection (it is
    at its limit). The caller did nothing wrong and a retry in a moment will usually work, so
    an HTTP request gets a 503 with Retry-After (the gateway reads `http_status` and
    `retry_after` off the exception; it does not know about Postgres) instead of a 500.

    A TimeoutError so everything that already catches the old bare timeout keeps working."""

    http_status = 503
    retry_after = 2


#: Retry-After, in seconds, for a request that failed because the database could not be reached. Longer than
#: PoolExhausted's: a restart or a failover takes seconds, a busy pool frees up in a moment.
UNAVAILABLE_RETRY_AFTER_SECONDS = 5
_UNAVAILABLE_DETAIL = "The service is temporarily unavailable. Try again shortly."

#: Errors that mean the DATABASE could not be reached or went away, whichever query raised them: SQLSTATE
#: class 08 (connection exception, which includes asyncpg's "connection was closed in the middle of
#: operation") and the three "the server is going away / not ready" codes (57P01 admin shutdown, 57P02 crash
#: shutdown, 57P03 cannot connect now: starting up or shutting down).
_UNAVAILABLE_ERRORS = (
    asyncpg.PostgresConnectionError,
    asyncpg.AdminShutdownError,
    asyncpg.CrashShutdownError,
    asyncpg.CannotConnectNowError,
)


def _raised_by_asyncpg(exc: BaseException) -> bool:
    """Was `exc` raised inside asyncpg itself (its innermost frame), not by the caller's own code that happened to
    run while holding a connection? Tells asyncpg's own query timeout (a bare TimeoutError raised in
    asyncpg.protocol) from a caller's `asyncio.timeout()` (raised in asyncio), and a lost database socket from a
    refused connection to some other service."""
    tb = exc.__traceback__
    if tb is None:
        return False
    while tb.tb_next is not None:
        tb = tb.tb_next
    return str(tb.tb_frame.f_globals.get("__name__", "")).startswith("asyncpg")


def _database_unavailable(exc: BaseException, *, connecting: bool) -> bool:
    """Is `exc` the database being unreachable (stopped, restarting, crashed, frozen, cut off) rather than a fault
    in the request or the code? `connecting`: raised while getting a connection from the pool, where the only
    thing that can fail is reaching the server, so any OS-level error counts (refused, reset, unreachable host,
    name not found) and asyncpg's "pool is closing" (this process is shutting down). Not counted either way:
    a wrong password or database name (a configuration fault, which a retry does not cure), PostgreSQL's own
    statement timeout (a slow query), and every error about the SQL itself."""
    if isinstance(exc, _UNAVAILABLE_ERRORS):
        return True
    if connecting:
        return isinstance(exc, OSError) or (isinstance(exc, asyncpg.InterfaceError) and "pool is closing" in str(exc))
    # While a connection is held, OSError (and TimeoutError, one of them) counts only from asyncpg itself: the
    # caller's code may be reading a file or calling another service with the connection in hand.
    return isinstance(exc, (TimeoutError, ConnectionError)) and _raised_by_asyncpg(exc)


#: PostgreSQL's refusals of a value, and what an HTTP caller is told. Deliberately not all of class 22:
#: division by zero in a query is a fault in the query, and stays a 500.
_BAD_VALUE_ERRORS: tuple[tuple[tuple[type[BaseException], ...], str], ...] = (
    ((asyncpg.StringDataRightTruncationError,), "A value is too long."),
    ((asyncpg.NumericValueOutOfRangeError,), "A number is too large."),
    (
        (
            asyncpg.InvalidTextRepresentationError,
            asyncpg.InvalidDatetimeFormatError,
            asyncpg.DatetimeFieldOverflowError,
            asyncpg.CharacterNotInRepertoireError,
            asyncpg.UntranslatableCharacterError,
        ),
        "A value has the wrong format.",
    ),
)


def _mark_bad_value(exc: BaseException) -> None:
    """Marks a value the database or the driver refused as a 422 the caller can act on, in place, so
    every `except` already written still catches it. Writes are checked by name before they get here
    (validation.validate_storage); this is for the rest. The log gets the full error."""
    public = next((text for kinds, text in _BAD_VALUE_ERRORS if isinstance(exc, kinds)), None)
    # The driver's own refusal to encode an argument is this exact class. Not isinstance: its subclasses
    # include faults in a query (DivisionByZeroError).
    if public is None and type(exc) is asyncpg.DataError:
        public = "A value has the wrong format."
    if public is None or getattr(exc, "http_status", None) is not None:
        return
    exc.public_message = public  # type: ignore[attr-defined]
    exc.http_status, exc.http_code = 422, "invalid_value"  # type: ignore[attr-defined]
    exc.http_log_level = logging.ERROR  # type: ignore[attr-defined]


def _mark_unavailable(exc: BaseException, *, client_query_timeout: float | None = None) -> None:
    """Marks `exc` IN PLACE (`http_status = 503`, `retry_after`, `http_detail`) rather than replacing it, so
    every `except ConnectionRefusedError` / `except OSError` / `except asyncpg.PostgresError` already written
    keeps catching exactly what it caught before. The gateway reads these three attributes off any exception
    and answers 503 with Retry-After instead of a 500 (it does not know about PostgreSQL). asyncpg's own query
    timeout is a bare TimeoutError with no message; it is given one, so a log line says what happened."""
    if getattr(exc, "http_status", None) is not None:
        return
    if isinstance(exc, TimeoutError) and not exc.args and client_query_timeout:
        exc.args = (
            f"PostgreSQL did not answer within {client_query_timeout:g}s ({CLIENT_QUERY_TIMEOUT_MS_KEY}): "
            "the server is frozen or cut off",
        )
    exc.http_status = 503  # type: ignore[attr-defined]
    exc.retry_after = UNAVAILABLE_RETRY_AFTER_SECONDS  # type: ignore[attr-defined]
    exc.http_detail = _UNAVAILABLE_DETAIL  # type: ignore[attr-defined]


# Only the fields the DB (or the CRUD helpers themselves) always supplies a
# correct value for get silently stripped from a caller's insert()/update()
# payload. `parent` is also system-injected DDL (every child table gets it
# automatically), but it has no value the database can invent on its own —
# it is required with no default (which row this child belongs to) — so it
# must stay caller-settable.
_SYSTEM_COLUMN_NAMES = frozenset(
    {"id", "created_at", "updated_at", "created_by", "updated_by", "_state"}
)


def _as_dict(record: asyncpg.Record | None) -> dict | None:
    """asyncpg.Record is read-only and doesn't compare equal to a dict with
    the same contents — every consumer of a pgdb row used to have to know
    to `dict(row)` it themselves before it behaved like a normal Python
    value (relay's own code already did this at every call site). Converting
    HERE, once, at the source, makes pgdb's own CRUD primitives return the
    same plain-dict shape relay's public API already promises."""
    return dict(record) if record is not None else None


def _as_dicts(records: list[asyncpg.Record]) -> list[dict]:
    return [dict(r) for r in records]


# asyncpg hard-caps a single prepared statement at 32767 bind parameters
# (a wire-protocol limit, not configurable) — insert_many/update_many each
# bind every row's own values as individual positional parameters in ONE
# statement, so a WIDE table hits this at a much smaller ROW count than
# "bulk" would suggest (a 90-column table: ~360 rows). Found by a real
# crash benchmarking relay.save_many() at 20k rows on a 5-column table
# (`the number of query arguments cannot exceed 32767`). A little under
# the true ceiling, not flush against it, purely for headroom.
_MAX_BIND_PARAMS = 32_000

#: The least time a connection is given to be cleaned up and returned to the pool.
_RELEASE_TIMEOUT_SECONDS = 10.0


def _blank(value: Any) -> bool:
    """An empty cell: nothing was typed or sent (None, or text that is only spaces)."""
    return value is None or (isinstance(value, str) and not value.strip())


def _records_who(schema: TableSchema, column: str, who: str | None) -> bool:
    """Whether a write fills `column` ("created_by" / "updated_by") with `who`. Every normal and child table has both;
    a `"system": true` table declares its own columns and may leave either out, and is then written without it."""
    return who is not None and column in schema.columns_by_name


def _generated_names(schema: TableSchema) -> set[str]:
    """The columns whose empty cell on an INSERT means "make one": the auto-generated UUID fields
    (Field.auto_generate). Their INSERT says DEFAULT there, so the column's own default fills it."""
    return {f.name for f in schema.fields if f.auto_generate}


def _insert_values(schema: TableSchema, data: dict[str, Any]) -> dict[str, Any]:
    """What an INSERT writes for one row. The system columns are the database's own. An empty value for a column that
    has a default (a declared one, or an auto-generated UUID) is left out, so that the default fills the column."""
    fills_itself = {f.name for f in schema.fields if f.auto_generate or f.default is not None}
    return {
        k: v for k, v in data.items() if k not in _SYSTEM_COLUMN_NAMES and not (k in fills_itself and _blank(v))
    }


def _chunk_rows(rows: list, params_per_row: int) -> list[list]:
    """Splits `rows` into groups that each stay under _MAX_BIND_PARAMS once
    multiplied by `params_per_row` — insert_many/update_many run one SQL
    statement per group instead of one for the whole call, transparently:
    a caller never needs to know this limit exists, or compute chunk sizes
    itself. `params_per_row` is always >= 1 by the time either caller
    reaches this."""
    chunk_size = max(1, _MAX_BIND_PARAMS // params_per_row)
    return [rows[i : i + chunk_size] for i in range(0, len(rows), chunk_size)]


def _process_label(role: str | None, argv: list[str]) -> str:
    """What kind of ARC process this is, for application_name: its role when `arc deploy` or `arc run` gave
    it one (gateway-worker, lineup-worker, ...); otherwise the `arc` command it is running, at most two plain
    command words (`cli pgdb migrate`); otherwise the program's own name."""
    if role:
        return role
    program = os.path.basename(argv[0]) if argv and argv[0] else ""
    if program == "__main__.py":  # python -m <module>: the module's name
        program = os.path.basename(os.path.dirname(argv[0]))
    program = program.removesuffix(".exe")
    if not program or program.startswith("-"):  # python -c ..., or an interactive interpreter
        return "python"
    if program == "arc":
        words: list[str] = []
        for word in argv[1:3]:
            if not _COMMAND_WORD.fullmatch(word):
                break
            words.append(word)
        return " ".join(["cli", *words])
    return re.sub(r"[^A-Za-z0-9._-]", "", program)[:32] or "python"


def application_name(role: str | None, argv: list[str] | None = None, pid: int | None = None) -> str:
    """`arc <what this process is> <pid>`, e.g. `arc gateway-worker 4123` or `arc cli pgdb migrate 5120`: what
    pg_stat_activity shows for every connection this process opens, so a long or stuck one can be traced to
    the process holding it. Kept to PostgreSQL's 63 bytes with the pid intact."""
    pid = os.getpid() if pid is None else pid
    label = _process_label(role, sys.argv if argv is None else argv)
    room = _APPLICATION_NAME_MAX - len("arc ") - len(f" {pid}")
    return f"arc {label[:room].rstrip()} {pid}"


def _dsn_names_application(dsn: str) -> bool:
    """True when the operator's own DSN already sets application_name (`...?application_name=billing`): theirs wins."""
    try:
        return "application_name" in urllib.parse.parse_qs(urllib.parse.urlsplit(dsn).query)
    except ValueError:
        return False


def _sql_string(value: str) -> str:
    """A SQL string literal (standard_conforming_strings, on since PostgreSQL 9.1)."""
    return "'" + value.replace("'", "''") + "'"


class PgDbProvider:
    """Thin asyncpg wrapper: a pool, the schema/migration system
    (register_model/plan/migrate), and the small set of CRUD primitives
    Relay's future bounded query engine will build on top of — see
    docs/arc.MD §3.4. Deliberately not a query builder or an ORM."""

    def __init__(
        self,
        kernel: Any,
        dsn: str,
        min_size: int = 1,
        max_size: int = 10,
        *,
        slow_query_threshold_ms: int = 0,
        statement_timeout_ms: int = 30_000,
        pool_acquire_timeout_ms: int = DEFAULT_POOL_ACQUIRE_TIMEOUT_MS,
        idle_in_transaction_timeout_ms: int = 60_000,
        timeouts_per_checkout: bool = False,
        client_query_timeout_ms: int | None = None,
        connect_timeout_ms: int = 10_000,
        role: str | None = None,
        plan: "sizing.ConnectionPlan | None" = None,
        size_source: str = "setting pgdb_pool_max_size",
        connection_budget: int = 0,
    ) -> None:
        self._kernel = kernel
        self.dsn = dsn
        #: which kind of ARC process this is (gateway-worker, lineup-worker, ...), if it was told
        self.role = role
        self._plan = plan
        self.size_source = size_source
        self._connection_budget = connection_budget
        self.min_size = min_size
        self.max_size = max_size
        # 0 disables each — a deliberate, explicit opt-out, not a magic
        # sentinel someone has to already know about.
        self.slow_query_threshold_ms = slow_query_threshold_ms
        self.statement_timeout_ms = statement_timeout_ms
        self.pool_acquire_timeout_ms = pool_acquire_timeout_ms
        self.idle_in_transaction_timeout_ms = idle_in_transaction_timeout_ms
        self.timeouts_per_checkout = timeouts_per_checkout
        # None = derived from statement_timeout_ms (client_query_timeout()); 0 = off.
        self.client_query_timeout_ms = client_query_timeout_ms
        self.connect_timeout_ms = connect_timeout_ms
        #: The session time zone every connection uses, fixed when the pool opens (arc_server_timezone).
        self._session_timezone: str | None = None
        self._pool: asyncpg.Pool | None = None
        self._schemas: list[TableSchema] = []
        self._by_table: dict[str, TableSchema] = {}
        self._patches: list[TableSchema] = []
        # (plugin, directory) pairs exactly as register_model/
        # register_patches received them — what reconcile() re-scans on a
        # system.reload. Recorded rather than derived from source_paths so
        # a directory that was EMPTY at boot (a plugin's first-ever schema
        # authored later via admin's Schema Builder) is still watched.
        self._model_dirs: list[tuple[str, Path]] = []
        self._patch_dirs: list[tuple[str, Path]] = []
        # (plugin, directory) pairs from register_routines(), in the order
        # plugins registered — i.e. boot (`requires`) order, which is the
        # order routines run across plugins (pgdb/routines.py).
        self._routine_dirs: list[tuple[str, Path]] = []
        # Post-boot memoization: schemas/patches are immutable once every
        # plugin's register() has run, but schema() (a patch merge) and
        # ref_targets()/ref_columns() (a walk over EVERY plugin's every
        # field) used to be recomputed on every single query build — a real
        # per-request cost that grows with each installed plugin. All three
        # caches are invalidated by register_model()/register_patches(),
        # which only ever run during boot.
        self._schema_cache: dict[str, TableSchema] = {}
        self._ref_targets_cache: dict[str, str] | None = None
        self._ref_columns_cache: dict[tuple[str, str], migrate.ddl.RefColumn] | None = None
        # Plain observer list, fired once per table at the end of every
        # register_model() call — exists so a plugin whose OWN register()
        # runs before some other plugin's schema is registered (topological
        # order, §3.1) can still react to that schema once it does show up,
        # without pgdb needing to know or care who's listening or why. The
        # kernel has no "every plugin has finished booting" phase (arc.runtime
        # .boot() just runs each register() in order and returns), so this —
        # not a one-shot post-boot hook — is what makes a subscriber's own
        # discovery boot-order-independent. See docs/filer-attachment-storage
        # -proposal.md §4 for the motivating case (filer discovering every
        # FILE/MULTIFILE field regardless of load order).
        self._on_schema_registered: list[Callable[[str], None]] = []
        self._on_restored: list[Callable[[str, list[Any]], Awaitable[None]]] = []

    # ------------------------------------------------------------------ #
    # Schema registration — called from a business plugin's own
    # register(kernel), e.g. `arc.pgdb.register_model(Path(__file__).parent / "schemas")`.
    # Attributed to whichever plugin is currently registering (Kernel
    # tracks this already — see Kernel.current_plugin()) so callers never
    # pass their own name by hand.
    # ------------------------------------------------------------------ #
    def register_model(self, schemas_dir: str | Path) -> list[TableSchema]:
        plugin = self._kernel.current_plugin() or "<direct>"
        self._model_dirs.append((plugin, Path(schemas_dir)))
        schemas = load_schemas_dir(Path(schemas_dir), plugin=plugin)
        for schema in schemas:
            if schema.table in self._by_table:
                raise SchemaError(
                    f"table '{schema.table}' is declared by both plugin "
                    f"'{self._by_table[schema.table].plugin}' and '{plugin}' — "
                    f"table names must be globally unique (mirrors the kernel's "
                    f"own duplicate-capability-name rule, §3.1)."
                )
            self._by_table[schema.table] = schema
        self._schemas.extend(schemas)
        self._invalidate_schema_caches()
        for schema in schemas:
            for callback in self._on_schema_registered:
                callback(schema.table)
        return schemas

    def schemas(self) -> list[TableSchema]:
        return list(self._schemas)

    def on_schema_registered(self, callback: Callable[[str], None]) -> None:
        """Subscribe to be called with `table` once for every schema OR
        patch this process registers from here on — NOT retroactively for
        ones already registered before this call (a subscriber that also
        cares about those should walk `schemas()` once, itself, right
        after subscribing; see filer's own register() for the two-part
        pattern this exists for). Patches fire this too, deliberately: a
        patch can add a field (e.g. filer's FILE/MULTIFILE) to a table
        whose base schema was registered long before this subscriber
        existed — `table` is what's passed either way, so a subscriber
        that re-derives its interest from `pgdb.schema(table)` (the
        merged, patches-included view) sees the correct current shape
        regardless of which registration call actually triggered it."""
        self._on_schema_registered.append(callback)

    def on_restored(self, callback: Callable[[str, list[Any]], Awaitable[None]]) -> None:
        """Subscribe to be called with a table and the ids of the rows of it that came back from the Trash (or got the
        values of a dropped column back). No hook of the table runs for a restore: the rows are put back as they were."""
        self._on_restored.append(callback)

    async def restored(self, table: str, row_ids: list[Any]) -> None:
        """Tells every on_restored() subscriber. For whoever restores rows, once they are saved. What a subscriber
        fails at is logged: the rows are back either way."""
        for callback in self._on_restored:
            try:
                await callback(table, row_ids)
            except Exception:  # noqa: BLE001
                logging.getLogger("arc.pgdb").exception(f"after a restore of {len(row_ids)} row(s) of '{table}'")

    # ------------------------------------------------------------------ #
    # Patch registration — `arc.pgdb.register_patches(Path(__file__).parent / "patches")`.
    # Unlike register_model(), no table-name collision check happens here:
    # multiple plugins legitimately targeting the same table via patches is
    # the whole point. Field-id-level ownership collisions are caught later,
    # at plan/migrate time (pgdb.migrate — needs a DB round-trip to know
    # who owns what), not here.
    # ------------------------------------------------------------------ #
    def register_patches(self, patches_dir: str | Path) -> list[TableSchema]:
        plugin = self._kernel.current_plugin() or "<direct>"
        self._patch_dirs.append((plugin, Path(patches_dir)))
        patches = load_patches_dir(Path(patches_dir), plugin=plugin)
        self._patches.extend(patches)
        self._invalidate_schema_caches()
        for patch in patches:
            for callback in self._on_schema_registered:
                callback(patch.table)
        return patches

    def patches(self) -> list[TableSchema]:
        return list(self._patches)

    # ------------------------------------------------------------------ #
    # Routine registration — `arc.pgdb.register_routines(Path(__file__).parent.parent / "routines")`.
    # Run-once Python setup/seed work; see pgdb/routines.py for the rules.
    # Only records the directory (attributed to the registering plugin) —
    # nothing is imported or run until `arc pgdb migrate` / `arc pgdb
    # routines`.
    # ------------------------------------------------------------------ #
    def register_routines(self, routines_dir: str | Path) -> None:
        plugin = self._kernel.current_plugin() or "<direct>"
        self._routine_dirs.append((plugin, Path(routines_dir)))

    def routine_dirs(self) -> list[tuple[str, Path]]:
        return list(self._routine_dirs)

    def _invalidate_schema_caches(self) -> None:
        self._schema_cache.clear()
        self._ref_targets_cache = None
        self._ref_columns_cache = None

    # ------------------------------------------------------------------ #
    # Live, table-scoped, IN-PROCESS reload — the in-memory half of
    # admin's "Apply Now" (admin/api/schema_api.py). Call ONLY after the
    # matching DDL has already been applied for real (migrate.apply_plan);
    # this method itself never touches the database, it only makes THIS
    # process's own registry agree with what the database now looks like.
    # ------------------------------------------------------------------ #
    def forget_schema_file(self, path: Path) -> None:
        """Removes ONE schema file's entry from this process's in-memory registry
        (a table whose file was renamed: the old name must stop resolving here).
        The counterpart of reload_schema_file; also in-process only. A patch file is forgotten the same way."""
        self._schemas = [s for s in self._schemas if s.source_path != path]
        self._by_table = {t: s for t, s in self._by_table.items() if s.source_path != path}
        self._patches = [p for p in self._patches if p.source_path != path]
        self._invalidate_schema_caches()

    def reload_schema_file(self, path: Path, *, plugin: str, is_patch: bool) -> TableSchema:
        """Re-parses ONE schema/patch file from disk and replaces its entry
        in this process's in-memory registry (self._schemas/_patches,
        self._by_table) so every subsequent arc.relay/arc.pgdb read or
        write in THIS process sees the new shape immediately — no restart
        needed here. Matches (and replaces) the previous registration for
        the same file by `source_path`; a file never seen before (a
        brand-new table's first-ever apply) is simply appended, the same
        outcome register_model() would have produced at boot.

        `plugin`/`is_patch` are explicit rather than inferred: `plugin`
        because Kernel.current_plugin() (what register_model/
        register_patches normally rely on) is only valid during boot's own
        register() call, §3.1 — there is no "current plugin" once the
        process is serving requests; `is_patch` because a schema and a
        patch for the same table are tracked as two separate, independent
        entries (self._schemas vs self._patches), and only the caller
        (which already knows which file it read) can say which one this is.

        Deliberately narrow, matching the "in-process only" phase of this
        feature (2026-07-17): this does NOT notify or reload any OTHER
        process — a second Gateway worker, a `arc lineup worker`/
        `scheduler` process, each keeps serving the shape it booted with
        until it is itself restarted. Cross-process propagation (a redix
        pub/sub broadcast + subscriber in every process, reloading on
        receipt) is a deliberate later increment, not built yet — the
        caller must say so in its own response."""
        if is_patch:
            schema = load_patch_file(path, plugin=plugin)
            self._patches = [p for p in self._patches if p.source_path != path]
            self._patches.append(schema)
        else:
            schema = load_schema_file(path, plugin=plugin)
            self._schemas = [s for s in self._schemas if s.source_path != path]
            self._schemas.append(schema)
            self._by_table[schema.table] = schema
        self._invalidate_schema_caches()
        # Rich, process-local domain event (proposal §10) — local
        # subscribers get full context; other processes only ever get the
        # generic system.reload and reconcile from the source of truth.
        # Fire-and-log semantics are emit()'s own; nothing here depends on
        # any subscriber's outcome.
        import asyncio as _asyncio

        with contextlib.suppress(
            RuntimeError
        ):  # no running loop (sync/test caller) — event skipped
            _asyncio.get_running_loop()
            _asyncio.ensure_future(
                arc.events.emit("pgdb.schema.changed", table=schema.table, plugin=plugin)
            )
        return schema

    # ------------------------------------------------------------------ #
    # system.reload — full reconciliation against the source of truth
    # (schema/patch FILES on disk), plus the reload stamp the kernel's
    # process bridge polls (arc.events' duck-typed `reload_stamp()`).
    # ------------------------------------------------------------------ #
    async def reconcile(self, **_payload: Any) -> dict:
        """Re-scan every schemas/patches directory registered at boot and
        replace this process's ENTIRE in-memory registry with what disk
        says now — new files appear, edited files update, deleted files
        vanish. The arc.events "system.reload" handler (subscribed in
        register() below).

        Build-completely-THEN-swap, never clear-then-rebuild: parsing is
        done into local variables first, so an in-flight request on this
        worker never observes a half-empty registry, and a file that's
        currently INVALID on disk aborts the whole reconcile with the old,
        working state left fully intact (logged; the next reload retries).
        The swap itself is a few plain attribute assignments with no await
        between them — atomic enough under the GIL for every reader here."""
        new_schemas: list[TableSchema] = []
        new_by_table: dict[str, TableSchema] = {}
        new_patches: list[TableSchema] = []
        for plugin, directory in self._model_dirs:
            for schema in load_schemas_dir(directory, plugin=plugin):
                if schema.table in new_by_table:
                    raise SchemaError(
                        f"reconcile: table '{schema.table}' is declared by both plugin "
                        f"'{new_by_table[schema.table].plugin}' and '{plugin}'."
                    )
                new_by_table[schema.table] = schema
                new_schemas.append(schema)
        for plugin, directory in self._patch_dirs:
            new_patches.extend(load_patches_dir(directory, plugin=plugin))

        self._schemas = new_schemas
        self._by_table = new_by_table
        self._patches = new_patches
        self._invalidate_schema_caches()
        return {"tables": len(new_schemas), "patches": len(new_patches)}

    async def reload_stamp(self) -> Any:
        """Duck-typed contract for arc.events' process bridge: an opaque
        token that changes whenever this capability's reloadable state may
        have changed. _patch_history.applied_at moves on EVERY schema
        apply, from any process (`arc pgdb migrate`, admin's Apply Now)
        — the DB itself is the notification medium, so no redix, no
        supervisor, no configuration is needed for cross-process schema
        propagation (proposal §9/§14). Pre-bootstrap (table doesn't exist
        yet) returns None — the bridge treats an erroring/absent stamp as
        'no vote this tick', never a failure."""
        return await self.fetch_val("SELECT max(applied_at) FROM _patch_history")

    def schema(self, table: str) -> TableSchema:
        """The table's CURRENT shape — its own schema's fields plus every
        patch registered against it, merged (a patch redeclaring an
        existing field id — a legitimate rename/retype of a field it owns —
        supersedes the schema's own version; a patch's NEW field ids are
        appended). This is "what fields actually exist on this table right
        now", which is what every caller outside the migration system
        wants — CRUD validation (validate_row/validate_columns_known)
        and the Query Engine (relay.query) both need to know about a
        patch-added column exactly the same way they know about a
        schema-declared one, or a real column becomes invisible to
        filters/fields/order_by while still being perfectly insertable
        (found via manual testing against a real Postgres — a patch-added
        REFERENCE column worked for insert/update, since those build SQL
        from the payload's own keys, but every Query Engine lookup that
        validates a field name against schema.column_fields() rejected it
        as "unknown").

        pgdb.migrate deliberately does NOT go through this — the
        ownership-scoped diffing in _diff_table needs schema and patches
        kept SEPARATE (self._schemas / self._patches), and works from
        those directly.

        `table` may be written another way than the table is called ("Payments", "Payment Entry" — see
        fields.to_table_name): use the returned schema's `.table` for anything that needs the real name."""
        cached = self._schema_cache.get(table)
        if cached is not None:
            return cached
        base = self._by_table.get(table)
        if base is None:  # written another way: "Payments", "Payment Entry"
            name = fields.to_table_name(table)
            if name == table or name not in self._by_table:
                raise UnknownTable(table)
            return self.schema(name)
        patch_fields = [f for p in self._patches if p.table == table for f in p.fields]
        if not patch_fields:
            result = base
        else:
            merged: dict[str, Any] = {f.id: f for f in base.fields}
            for f in patch_fields:
                merged[f.id] = f
            from dataclasses import replace

            result = replace(base, fields=list(merged.values()))
        self._schema_cache[table] = result
        return result

    def ref_targets(self) -> dict[str, str]:
        if self._ref_targets_cache is None:
            self._ref_targets_cache = migrate.resolve_ref_targets([*self._schemas, *self._patches])
        return self._ref_targets_cache

    def ref_columns(self) -> dict[tuple[str, str], migrate.ddl.RefColumn]:
        """(owning table, field name) -> resolved target (table, column,
        real SQL type) for every REFERENCE field — see
        migrate.resolve_ref_columns. Memoized after boot: relay's query
        builder calls this per query, and the resolution walks every
        plugin's every field — schemas are immutable once boot completes,
        so recomputing it each time was pure per-request cost."""
        if self._ref_columns_cache is None:
            self._ref_columns_cache = migrate.resolve_ref_columns(
                [*self._schemas, *self._patches], self.ref_targets()
            )
        return self._ref_columns_cache

    async def open(self) -> None:
        """Create the pool. Idempotent — safe to call more than once.
        Registers a json/jsonb codec on every connection so JSON-typed
        columns (business JSON fields, and _trash.snapshot) round-trip as
        Python dict/list — asyncpg returns raw text for json/jsonb by
        default, which is surprising for every caller of insert()/get().
        Serialization goes through arc.codec (§3.10's one shared codec),
        not stdlib json — set_type_codec wants str, so encode()'s bytes
        are decoded once here.

        Also gives every connection the session `TimeZone`
        arc.tz.server_timezone() names (arc_server_timezone setting, default
        UTC), read once, here. That is what makes DATETIME (TIMESTAMPTZ)
        values that pass through SQL as text (a literal such as
        '2026-01-01 10:00', ::date, to_char) and the `today` column defaults
        (CURRENT_DATE, date_trunc('day', now()), pgdb.ddl.default_sql) follow
        the configured zone rather than the database server's own
        `timezone`: TIMESTAMPTZ always stores a real UTC instant, but
        converts to and from text with the SESSION's zone. It is a STARTUP
        setting (_startup_settings()), like the two timeouts below, and not
        a SET in the pool's `init=` hook as it once was: asyncpg resets
        every connection with RESET ALL when it goes back to the pool, so a
        zone set in `init=` held for the connection's first checkout only
        and every later one used the server's zone (measured: on one
        connection, checkout 1 reported UTC and checkouts 2 and 3 the
        server's Asia/Kolkata, so 22:00 UTC became the next day's date).

        Every connection is also named in pg_stat_activity
        (`application_name`, see application_name()), unless the DSN names
        it already.

        Also bounds two waits on this side of the connection, for when
        PostgreSQL cannot answer at all (a frozen server, a network that
        silently drops packets), which no server-side setting can cover:
        each query (asyncpg's `command_timeout`, client_query_timeout(),
        by default 5 s more than the statement timeout) and opening a
        connection (pgdb_connect_timeout_ms, default 10 s instead of
        asyncpg's 60 s). Code that runs a longer query on purpose passes
        `timeout=` to that call, as the migration code does
        (migrate.LONG_STATEMENT_TIMEOUT_SECONDS).

        Also applies `statement_timeout` (pgdb_statement_timeout_ms,
        default 30s) so one runaway query can't hold a connection (and
        whatever locks it's taken) forever; `idle_in_transaction_session_timeout`
        (pgdb_idle_in_transaction_timeout_ms, default 60s) so an open-but-
        idle transaction (an abandoned BEGIN, a hung task) can't do the same
        thing for a different reason — no query running, just never
        committed or rolled back; and — if
        pgdb_slow_query_threshold_ms is set above 0 — registers a slow-
        query logger via asyncpg's own `add_query_logger` (its official
        instrumentation hook, not a hand-rolled wrapper around every CRUD
        method), so every query through this pool is measured the same
        way regardless of which helper it came through."""

        def _encode_json(value: Any) -> str:
            return arc.codec.encode(value).decode()

        async def _init_connection(conn: asyncpg.Connection) -> None:
            await conn.set_type_codec(
                "jsonb", encoder=_encode_json, decoder=arc.codec.decode, schema="pg_catalog"
            )
            await conn.set_type_codec(
                "json", encoder=_encode_json, decoder=arc.codec.decode, schema="pg_catalog"
            )
            # TimeZone, statement_timeout and idle_in_transaction_session_timeout
            # are DELIBERATELY NOT set here with SET: a SET made in this
            # callback is undone by asyncpg's reset (RESET ALL) when the
            # connection goes back to the pool, so it would hold for the first
            # checkout only. They are the connection's startup settings instead
            # (_startup_settings(), passed to create_pool below) — see open()'s
            # and acquire()'s docstrings.
            # ALWAYS registered now, not just when slow_query_threshold_ms
            # is set - arc.tracing's DB-query spans piggyback on this same
            # hook (the one place every query funnels through regardless
            # of entry point - the CRUD helpers call the raw connection
            # directly in 13+ places, bypassing fetch/execute/etc.
            # entirely) and need it firing on EVERY query, not just slow
            # ones. _log_slow_query checks each concern's own enablement
            # independently, per call - a couple of cheap comparisons per
            # query, negligible next to real DB round-trip time.
            conn.add_query_logger(self._log_slow_query)

        if self._pool is None:
            await self._fit_pool_to_server()
            self._session_timezone = str(arc.tz.server_timezone())
            self._pool = await asyncpg.create_pool(
                self.dsn,
                min_size=self.min_size,
                max_size=self.max_size,
                init=_init_connection,
                server_settings=self._startup_settings() or None,
                command_timeout=self.client_query_timeout(),
                timeout=self.connect_timeout(),
            )

    def client_query_timeout(self) -> float | None:
        """Seconds this process waits for the answer to any one query before giving up on its own
        (asyncpg's `command_timeout`), or None for no limit. pgdb_client_query_timeout_ms unset (the
        default): the statement timeout plus _CLIENT_LIMIT_MARGIN_MS, so while PostgreSQL answers at
        all its own limit fires first, and this one only when it cannot (frozen, unreachable); no limit
        when the statement timeout is off, since a query may then run for as long as it likes. 0 turns
        it off. A call that passes its own `timeout=` uses that instead."""
        ms = self.client_query_timeout_ms
        if ms is None:
            ms = self.statement_timeout_ms + _CLIENT_LIMIT_MARGIN_MS if self.statement_timeout_ms > 0 else 0
        return ms / 1000 if ms > 0 else None

    def connect_timeout(self) -> float | None:
        """Seconds opening one connection may take (pgdb_connect_timeout_ms), or None for no limit."""
        return self.connect_timeout_ms / 1000 if self.connect_timeout_ms > 0 else None

    def _startup_settings(self) -> dict[str, str]:
        """The connection's STARTUP settings (asyncpg `server_settings`): the session time zone and the
        two timeouts, unless `pgdb_timeouts_per_checkout` asks for those three to be sent on every
        checkout instead, and always application_name (PgBouncer passes it through: it is one of the
        parameters it tracks), unless the DSN names one. A timeout of 0 leaves that timeout to the
        server's own default. Startup settings are the connection's defaults, so asyncpg's reset on
        release puts them back after a caller has changed them, and they cost no round trip at all per
        checkout."""
        settings: dict[str, str] = {}
        if not _dsn_names_application(self.dsn):
            settings["application_name"] = application_name(self.role)
        if self.timeouts_per_checkout:
            return settings
        if self._session_timezone:
            settings["TimeZone"] = self._session_timezone
        if self.statement_timeout_ms > 0:
            settings["statement_timeout"] = str(int(self.statement_timeout_ms))
        if self.idle_in_transaction_timeout_ms > 0:
            settings["idle_in_transaction_session_timeout"] = str(int(self.idle_in_transaction_timeout_ms))
        return settings

    async def _fit_pool_to_server(self) -> None:
        """Before the pool exists: if this process's size came from a deployment plan, check the
        plan still fits what PostgreSQL allows NOW (its limit may have been lowered since) and,
        if not, shrink to the share the same planner gives this role. One short connection and
        one query, once per process start. Never stops a process from starting: if the server can't
        be asked, the planned size stands."""
        if self._plan is None or self.role is None or self.size_source != budget.PLAN_SOURCE:
            return
        try:
            limits = await budget.fetch_limits_for_dsn(self.dsn)
        except Exception as exc:  # noqa: BLE001 - this is a safety check, not a gate
            _logger.debug("pgdb: could not read PostgreSQL's connection limits (%r); keeping the planned pool", exc)
            return
        usable = budget.usable_connections(limits, self._connection_budget)
        fitted = sizing.fit_pool_to_server(self._plan, self.role, usable)
        if fitted < self.max_size:
            _logger.warning(
                "pgdb: this deployment was planned for %d connections but PostgreSQL now allows %d "
                "(%d reserved) — shrinking this %s process's pool from %d to %d. "
                "Run `arc deploy` again to re-plan.",
                self._plan.total, usable, self._plan.reserve, self.role, self.max_size, fitted,
            )
            self.max_size = fitted
            self.min_size = min(self.min_size, fitted)

    def _log_slow_query(self, record: Any) -> None:
        """asyncpg's add_query_logger callback - fires for EVERY query on
        this connection regardless of entry point. Slow-query logging and
        tracing each check their own enablement independently (this
        method, and _maybe_trace_query below) since asyncpg has no
        cheaper way to scope either one and both checks cost nothing."""
        self._maybe_trace_query(record)

        elapsed_ms = record.elapsed * 1000
        # slow_query_threshold_ms<=0 must mean "disabled" — its own declared
        # doc says exactly that ("0 disables slow-query logging") — but
        # elapsed_ms is never negative, so `elapsed_ms < 0` was never true
        # and every query fell through to the warning below regardless of
        # this setting. Verified directly: at the documented default (0),
        # this logged a warning for literally every query ever run.
        if self.slow_query_threshold_ms <= 0 or elapsed_ms < self.slow_query_threshold_ms:
            return
        query = record.query if len(record.query) <= 500 else record.query[:500] + "…"
        _logger.warning(
            "slow query (%.1fms >= %dms threshold): %s",
            elapsed_ms,
            self.slow_query_threshold_ms,
            query,
        )

    def _maybe_trace_query(self, record: Any) -> None:
        """A post-hoc span, reconstructed from record.elapsed after the
        query already finished - asyncpg's query logger is a completion
        callback, not a before/after wrap, so start_time/end_time are
        computed here rather than the span opening before the query
        starts. Accepted tradeoff for covering every query site
        (including the CRUD helpers that bypass this class's own
        fetch/execute/etc. methods and call the raw connection directly)
        with this one hook instead of a much larger, riskier refactor.

        Attribute is record.query ONLY, never record.args - args are
        BOUND PARAMETERS and can carry real secret/PII values (a
        password, a token, a DSN fragment); the query text alone (with
        its placeholders, never the substituted values) is safe to ship
        to a trace backend, the parameters are not.

        Runs within the same async context the query itself executed in
        (asyncpg invokes this callback synchronously, in the calling
        task, immediately after the query completes) - so this
        automatically becomes a child of whatever span was active there
        (a relay call, the gateway root span) via OTel's own contextvar-
        based propagation, no explicit parent-passing needed here.

        Only creates a span when there's a REAL active parent — starting
        one with no current span doesn't skip tracing, it silently opens
        a brand-new, single-span trace (OTel's normal behavior when
        nothing is currently being traced). This connection runs plenty
        of queries with no request anywhere near them — pool setup at
        connection-init, maintenance queries between checkouts, a lineup
        worker's own housekeeping — and giving every one of those its
        own standalone trace would flood a trace backend's UI with noise
        that was never a real "trace" anyone would follow, burying the
        traces that actually matter. Skipping here is silent and cheap:
        just one more context check next to the tracer-is-None one
        above."""
        tracer = arc.tracing.get_tracer()
        if tracer is None:
            return
        from opentelemetry import trace

        if not trace.get_current_span().get_span_context().is_valid:
            return
        end_ns = time.time_ns()
        start_ns = end_ns - int(record.elapsed * 1_000_000_000)
        query = record.query if len(record.query) <= 500 else record.query[:500] + "…"
        span = tracer.start_span(
            "arc.pgdb.query", start_time=start_ns, attributes={"db.statement": query}
        )
        if record.exception is not None:
            span.record_exception(record.exception)
        span.end(end_time=end_ns)

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    def acquire(self):
        """`async with arc.pgdb.acquire() as conn:` — one pooled connection.

        Bounded by `pgdb_pool_acquire_timeout_ms` (default 2s, 0
        disables it) — asyncpg's own `Pool.acquire()` default is an
        UNBOUNDED wait, which turns ordinary pool contention into a
        silent, permanent hang the instant demand exceeds supply, rather
        than a clear, timely error. This matters most for a caller doing
        `new_transaction=True` from inside a hook that's already holding
        one connection: if enough concurrent callers do this at once and
        the pool is smaller than 2x that concurrency, every one of them
        ends up holding one connection while waiting forever for a second
        one only another equally-stuck caller could free — a genuine
        circular-wait deadlock, confirmed via a real two-connection
        reproduction (2 concurrent outer writes, each with a
        new_transaction=True nested write, against a pool of exactly 2:
        both hang indefinitely with no timeout). A bounded acquire turns
        that permanent hang into a raised `asyncio.TimeoutError` within a
        few seconds — still a failure, but a caller (or its own HTTP
        client) can retry or surface it, instead of a coroutine (and the
        connection it's already holding) stuck forever.

        statement_timeout and idle_in_transaction_session_timeout are the
        connection's STARTUP settings (`server_settings`, see
        _startup_settings()), so a checkout sends no statement for them.
        That is deliberate and the reason is a real bug found by this
        project's failure-mode audit: setting them once with a plain `SET`
        in the pool's `init=` callback reads back correctly from `SHOW
        statement_timeout` but stops being ENFORCED once the connection has
        been through a checkout/release cycle that included a write
        (reproduced with a bare asyncpg pool: init=SET statement_timeout =
        500, one acquire to CREATE TABLE, a second to INSERT + pg_sleep(2)
        in one transaction - the sleep ran to completion). Re-sending the
        SETs on every checkout fixed it, at the price of two extra round
        trips per checkout (measured: 423 us instead of 191 us for a bare
        acquire). Startup settings fix it too, for free: they are the
        connection's defaults, so they survive asyncpg's reset on release,
        and a caller that changes one with SET gets the configured value
        back at the next checkout. The session time zone is a startup
        setting for the same reason (open()). tests/test_connection_settings.py
        pins all of this.

        Behind a pooler that refuses startup settings (PgBouncer in
        transaction mode, unless it lists them in ignore_startup_parameters)
        set `pgdb_timeouts_per_checkout`: both, and the time zone, are then
        sent with every checkout in ONE statement (one round trip)."""
        if self._pool is None:
            raise RuntimeError(
                "pgdb pool is not open — call `await arc.pgdb.open()` "
                "during your application's startup first."
            )
        timeout = self.pool_acquire_timeout_ms / 1000 if self.pool_acquire_timeout_ms > 0 else None
        return self._acquire_cm(timeout)

    @contextlib.asynccontextmanager
    async def _acquire_cm(self, timeout: float | None):
        try:
            conn = await self._pool.acquire(timeout=timeout)
        except (asyncio.TimeoutError, asyncpg.TooManyConnectionsError) as exc:
            stats = self.pool_stats()
            raise PoolExhausted(
                f"no database connection available"
                + (f" within {timeout:g}s" if isinstance(exc, asyncio.TimeoutError) and timeout else "")
                + f" (this process's pool: {stats['size']} open of {stats['max_size']} allowed"
                + (", PostgreSQL refused another connection: it is at its limit" if isinstance(exc, asyncpg.TooManyConnectionsError) else "")
                + ")"
            ) from exc
        except Exception as exc:
            # The pool had to open a connection and could not: PostgreSQL is down, restarting or out of
            # reach. A 503 the caller can retry, not a 500 (see _mark_unavailable).
            if _database_unavailable(exc, connecting=True):
                _mark_unavailable(exc)
            raise
        caller_failed = False
        try:
            if self.timeouts_per_checkout:
                # Only for a pooler that refuses startup settings (see acquire()). A plain `SET`
                # utility statement takes no bind parameters, which is safe here only because both
                # values are real ints (the settings are declared type=int), never user input.
                statements = [
                    f"SET {name} = {int(value)}"
                    for name, value in (
                        ("statement_timeout", self.statement_timeout_ms),
                        ("idle_in_transaction_session_timeout", self.idle_in_transaction_timeout_ms),
                    )
                    if value > 0
                ]
                if self._session_timezone:
                    # A real IANA name (arc.tz checked it), quoted as a literal all the same.
                    statements.append(f"SET TimeZone = {_sql_string(self._session_timezone)}")
                if statements:
                    await conn.execute("; ".join(statements))
            yield conn
        except Exception as exc:
            # Whatever the caller ran on this connection: the server went away mid-query (stopped, crashed,
            # restarted) or never answered (asyncpg's own query timeout, client_query_timeout()). Marked, then
            # re-raised unchanged; anything else passes through untouched.
            caller_failed = True
            if _database_unavailable(exc, connecting=False):
                _mark_unavailable(exc, client_query_timeout=self.client_query_timeout())
            else:
                _mark_bad_value(exc)
            raise
        except BaseException:  # cancelled (a handler deadline, a client gone, shutdown)
            caller_failed = True
            raise
        finally:
            # asyncpg's release() defaults its budget to the ACQUIRE timeout, so a short acquire timeout
            # (a busy pool answering fast with a 503 is the point of it) would also make the connection's
            # own cleanup fail with TimeoutError, i.e. a 500 for a request whose work had succeeded.
            try:
                await self._pool.release(
                    conn, timeout=None if timeout is None else max(timeout, _RELEASE_TIMEOUT_SECONDS)
                )
            except Exception as release_exc:
                # The cleanup after use failed: the server went away or stopped answering while the
                # connection was being reset. asyncpg has already closed the connection and freed its slot,
                # so nothing is left to undo. Raising here would REPLACE what happened in the caller's block:
                # its own error (the one that says why, marked as above) or, when its work had finished (and
                # committed), its success, turning a request that did what it was asked into a 500.
                if caller_failed:
                    _logger.debug("pgdb: connection closed after a failed cleanup (%r)", release_exc)
                else:
                    _logger.warning(
                        "pgdb: a connection could not be cleaned up after use and was closed instead (%r); "
                        "the work done on it was not affected",
                        release_exc,
                    )

    async def execute(self, query: str, *params: Any) -> str:
        async with self.acquire() as conn:
            return await conn.execute(query, *params)

    async def fetch(self, query: str, *params: Any) -> list[dict]:
        async with self.acquire() as conn:
            return _as_dicts(await conn.fetch(query, *params))

    async def fetch_one(self, query: str, *params: Any) -> dict | None:
        async with self.acquire() as conn:
            return _as_dict(await conn.fetchrow(query, *params))

    async def fetch_val(self, query: str, *params: Any) -> Any:
        async with self.acquire() as conn:
            return await conn.fetchval(query, *params)

    async def health(self) -> dict:
        """The standard report (admin/_health.py describes it) plus the original `version` and `pool` keys."""
        pool = self.pool_stats()
        in_use = pool["size"] - pool["idle"]
        crowded = pool["max_size"] > 0 and in_use >= pool["max_size"]
        pool_check = {
            "label": "Connection pool",
            "status": "warning" if crowded else "ok",
            "detail": f"{in_use} of {pool['max_size']} connections in use" + (" - requests may wait for one" if crowded else ""),
        }
        metrics = [{"label": "Connections open", "value": pool["size"]}, {"label": "Connections idle", "value": pool["idle"]}]
        try:
            version = await self.fetch_val("select version()")
        except Exception as exc:
            return {
                "ok": False, "error": str(exc), "pool": pool,
                "checks": [{"label": "Database", "status": "down", "detail": str(exc)}, pool_check],
                "metrics": metrics,
            }
        return {
            "ok": True, "version": version, "pool": pool,
            "checks": [{"label": "Database", "status": "ok", "detail": str(version).split(" on ")[0]}, pool_check],
            "metrics": metrics,
        }

    def metrics(self) -> dict:
        """arc.metrics.collect()'s duck-typed hook. Deliberately NOT just
        pool_stats() verbatim: arc.metrics.aggregate() sums every numeric
        field across processes, which is exactly right for `size`/`idle`
        (each worker's own pool, so the SUM is the real system-wide
        open-connection count) but wrong for `min_size`/`max_size` — those
        are static PER-WORKER CONFIGURATION, identical across every
        worker, and summing 8 workers' identical max_size=5 into "40"
        would be actively misleading rather than just unhelpful. `open`
        (bool) is dropped by aggregate() automatically either way."""
        stats = self.pool_stats()
        return {"size": stats["size"], "idle": stats["idle"]}

    def pool_stats(self) -> dict:
        """Real pool saturation numbers — size/idle/min/max — or all-zero
        with `open` false if the pool hasn't been opened at all (never
        raises; a caller checking "is this saturated" shouldn't have to
        also handle "was it ever opened" separately)."""
        if self._pool is None:
            return {
                "open": False,
                "size": 0,
                "idle": 0,
                "min_size": self.min_size,
                "max_size": self.max_size,
            }
        return {
            "open": True,
            "size": self._pool.get_size(),
            "idle": self._pool.get_idle_size(),
            "min_size": self._pool.get_min_size(),
            "max_size": self._pool.get_max_size(),
        }

    @contextlib.asynccontextmanager
    async def _conn_or(self, conn: Any):
        """Every CRUD primitive below accepts an optional `conn` — when
        given (Relay, running hooks + the write in one shared transaction),
        it's used directly and the caller owns the transaction; when None
        (direct pgdb use, unrelated to Relay), a connection is acquired
        and released here exactly as before."""
        if conn is not None:
            yield conn
        else:
            async with self.acquire() as c:
                yield c

    @staticmethod
    async def _hard_delete(c: Any, query: str, *params: Any, by: str | None) -> str:
        """A real DELETE (a "system": true table has no soft delete), run as `by`: a hard delete writes no
        updated_by, so the table's audit trigger (pgdb.ddl) is told who is deleting through arc.audit_by, which
        lasts for this transaction only. Without `by` it is the plain statement."""
        if not by:
            return await c.execute(query, *params)
        async with c.transaction():
            await c.execute("SELECT set_config('arc.audit_by', $1, true)", by)
            return await c.execute(query, *params)

    # ------------------------------------------------------------------ #
    # CRUD primitives — enough to exercise real tables now, ahead of Relay.
    # Relay's future engine wraps these with hooks/RBAC/query bounds; it
    # doesn't reinvent field validation or the soft-delete contract below.
    # ------------------------------------------------------------------ #
    def _column_types(self, schema: TableSchema) -> dict[str, str]:
        """Column name -> the SQL type it really has in the database.

        f.sql_type() alone is wrong for a REFERENCE field whose target_field points at a non-"id"
        column (it always says UUID, but the column may be e.g. VARCHAR(8)), so those go through the
        cross-schema resolution. schema.all_fields(), not schema.fields: a write can include
        "updated_by" or a child row's "parent", which are system fields. REFERENCE_PK and
        REFERENCE_UUID (id and parent) have no SQL template; both are plain UUID columns."""
        ref_columns = self.ref_columns()

        def _type(f) -> str:
            if f.type == "REFERENCE":
                return ref_columns[(schema.table, f.name)].sql_type
            if f.type in ("REFERENCE_PK", "REFERENCE_UUID"):
                return "UUID"
            return f.sql_type()

        return {f.name: _type(f) for f in schema.all_fields() if f.is_column()}

    def _check_values(self, schema: TableSchema, rows: list[dict[str, Any]]) -> None:
        """validation.validate_storage for every row of a write. A blank generated field is left out:
        the database fills it (DEFAULT)."""
        types = self._column_types(schema)
        generated = _generated_names(schema)
        for row in rows:
            given = {k: v for k, v in row.items() if not (k in generated and _blank(v))}
            validation.validate_storage(schema.table, types, given)

    def check_values(self, table: str, data: dict[str, Any]) -> None:
        """Raises the ValidationError that writing `data` to `table` would raise before it reaches the database: a value
        that is no email address, not one of the options, too long, out of range. Writes nothing and asks the database
        nothing, so what only the database knows (a value that must be unique, a missing link) is not found here."""
        schema = self.schema(table)
        validation.validate_row(schema, data)
        validation.validate_columns_known(schema, data)
        self._check_values(schema, [data])

    async def insert(
        self, table: str, data: dict[str, Any], *, created_by: str | None = None, conn: Any = None
    ) -> dict:
        schema = self.schema(table)
        table = schema.table
        clean = _insert_values(schema, data)
        validation.validate_row(schema, clean)
        validation.validate_columns_known(schema, clean)
        self._check_values(schema, [clean])

        async with self._conn_or(conn) as c:
            if _records_who(schema, "created_by", created_by):
                clean = {**clean, "created_by": created_by}
            col_list = ", ".join(f'"{col}"' for col in clean)
            cells = ", ".join(f"${i}" for i in range(1, len(clean) + 1))
            values = f"({col_list}) VALUES ({cells})" if clean else "DEFAULT VALUES"
            query = f'INSERT INTO "{table}" {values} RETURNING *'
            try:
                return _as_dict(await c.fetchrow(query, *clean.values()))
            except asyncpg.ForeignKeyViolationError as exc:
                raise validation.friendly_fk_error(exc, table=table) from exc
            except asyncpg.UniqueViolationError as exc:
                raise validation.friendly_unique_error(exc, table=table) from exc
            except asyncpg.NotNullViolationError as exc:
                raise validation.friendly_not_null_error(exc, table=table) from exc

    async def update(
        self,
        table: str,
        id: UUID,
        data: dict[str, Any],
        *,
        updated_by: str | None = None,
        conn: Any = None,
    ) -> dict | None:
        schema = self.schema(table)
        table = schema.table
        clean = {k: v for k, v in data.items() if k not in _SYSTEM_COLUMN_NAMES}
        validation.validate_row(schema, clean)
        validation.validate_columns_known(schema, clean)
        self._check_values(schema, [clean])

        async with self._conn_or(conn) as c:
            columns = list(clean.keys())
            if _records_who(schema, "updated_by", updated_by):
                columns.append("updated_by")
                clean = {**clean, "updated_by": updated_by}
            if not columns:
                # Nothing to set — an empty SET clause is a Postgres syntax
                # error, and this is reachable through a perfectly ordinary
                # call (save(table, data, match_on=...) where data only
                # carries the match_on fields). A clean no-op returning the
                # current row keeps save()'s "returns the persisted row"
                # contract intact.
                return _as_dict(await c.fetchrow(f'SELECT * FROM "{table}" WHERE id = $1', id))
            set_clause = ", ".join(f'"{col}" = ${i + 2}' for i, col in enumerate(columns))
            query = f'UPDATE "{table}" SET {set_clause} WHERE id = $1 RETURNING *'
            try:
                return _as_dict(await c.fetchrow(query, id, *(clean[col] for col in columns)))
            except asyncpg.ForeignKeyViolationError as exc:
                raise validation.friendly_fk_error(exc, table=table) from exc
            except asyncpg.UniqueViolationError as exc:
                raise validation.friendly_unique_error(exc, table=table) from exc
            except asyncpg.NotNullViolationError as exc:
                raise validation.friendly_not_null_error(exc, table=table) from exc

    async def soft_delete(
        self, table: str, id: UUID, *, deleted_by: str | None = None, conn: Any = None
    ) -> None:
        """Never a hard DELETE for a normal/child table — sets `_state = 99`.
        The DB-level arc_soft_delete_to_trash trigger (pgdb.ddl) takes it
        from there: snapshots the row into `_trash`, cascades to any child
        tables via the same mechanism, then physically removes the row.

        A `"system": true` table (pgdb.model) has none of that machinery —
        no `_state` column, no trigger attached (§3.9) — so soft-delete
        genuinely isn't applicable to it, only a real hard DELETE is. Not an
        error case: a system table simply IS the "always hard delete" table
        kind, same as `_trash`/`_field_registry`/`_patch_history` themselves
        would be if anything ever deleted from those. `_users`/`_access_keys`
        still get an audit-trail row ("deleted", by `deleted_by`) via their own
        `arc_audit_{plugin}` trigger (fires on DELETE too), same as any other
        audited table — only `_trash` recovery doesn't apply."""
        schema = self.schema(table)  # raises SchemaError with a clear message if unknown
        table = schema.table
        async with self._conn_or(conn) as c:
            try:
                if schema.system:
                    await self._hard_delete(c, f'DELETE FROM "{table}" WHERE id = $1', id, by=deleted_by)
                else:
                    # A real DELETE too, once the soft-delete UPDATE above
                    # sets _state=99 — the arc_soft_delete_to_trash trigger
                    # (pgdb.ddl) snapshots the row into _trash and then
                    # physically removes it in the same statement, so a row
                    # still referenced by another table's plain REFERENCE
                    # column (not a child/TABLE field, which cascades) can
                    # raise a FK violation right here — same as insert_many/
                    # update_many already translate for their own writes.
                    await c.execute(
                        f'UPDATE "{table}" SET _state = 99, updated_by = $2 WHERE id = $1',
                        id,
                        deleted_by,
                    )
            except _DELETE_BLOCKED_ERRORS as exc:
                raise validation.friendly_delete_fk_error(exc, table=table) from exc

    # ------------------------------------------------------------------ #
    # Batch primitives — one multi-row SQL statement each, not a Python
    # loop over the single-row versions above. Relay's create_many/
    # update_many wrap these with per-row hooks (see relay's own module
    # docstring on why per-row, not per-batch).
    #
    # Rows in one batch may have different fields. An insert lists every field
    # any row has and says DEFAULT where a row has none; an update writes the
    # rows with the same fields together, so no row has a field touched that
    # its own data did not have.
    # ------------------------------------------------------------------ #
    async def insert_many(
        self,
        table: str,
        rows: list[dict[str, Any]],
        *,
        created_by: str | None = None,
        conn: Any = None,
    ) -> list[dict]:
        if not rows:
            return []
        schema = self.schema(table)
        table = schema.table
        cleaned = []
        for data in rows:
            clean = _insert_values(schema, data)
            validation.validate_row(schema, clean)
            validation.validate_columns_known(schema, clean)
            cleaned.append(clean)
        self._check_values(schema, cleaned)
        if _records_who(schema, "created_by", created_by):
            cleaned = [{**c, "created_by": created_by} for c in cleaned]
        # One column list for the statement: every field any row has. A row without one says DEFAULT there, so it
        # gets what a single insert() of that row would get.
        columns = list(dict.fromkeys(col for clean in cleaned for col in clean))
        columns = columns or [next(iter(schema.columns_by_name))]  # every row empty: one DEFAULT cell each

        async with self._conn_or(conn) as c:
            col_list = ", ".join(f'"{col}"' for col in columns)
            # c.transaction() nested inside a caller's own (Relay's
            # _write_transaction, when `conn` was given) becomes a real
            # SAVEPOINT, not a second transaction — same asyncpg behavior
            # relay/__init__.py's own module docstring already relies on.
            # Called directly with conn=None, this IS the only transaction
            # guarding the batch, restoring the single-statement version's
            # implicit all-or-nothing guarantee across however many chunks
            # _chunk_rows produces.
            async with c.transaction():
                results: list[dict] = []
                try:
                    for chunk in _chunk_rows(cleaned, len(columns)):
                        value_rows: list[str] = []
                        params: list[Any] = []
                        for clean in chunk:
                            cells: list[str] = []
                            for col in columns:
                                if col in clean:
                                    params.append(clean[col])
                                    cells.append(f"${len(params)}")
                                else:
                                    cells.append("DEFAULT")
                            value_rows.append(f"({', '.join(cells)})")
                        query = (
                            f'INSERT INTO "{table}" ({col_list}) VALUES {", ".join(value_rows)} '
                            f"RETURNING *"
                        )
                        results.extend(_as_dicts(await c.fetch(query, *params)))
                except asyncpg.ForeignKeyViolationError as exc:
                    raise validation.friendly_fk_error(exc, table=table) from exc
                except asyncpg.UniqueViolationError as exc:
                    raise validation.friendly_unique_error(exc, table=table) from exc
                except asyncpg.NotNullViolationError as exc:
                    raise validation.friendly_not_null_error(exc, table=table) from exc
                return results

    async def update_many(
        self,
        table: str,
        updates: list[dict[str, Any]],
        *,
        updated_by: str | None = None,
        conn: Any = None,
    ) -> list[dict]:
        """`updates` is `[{"id": ..., "data": {...}}, ...]`. Each entry changes the fields its own `data` has, and no
        others, so entries may differ: those with the same fields are written by one statement."""
        if not updates:
            return []
        schema = self.schema(table)
        table = schema.table
        ids, cleaned = [], []
        for i, u in enumerate(updates):
            if "id" not in u or "data" not in u:
                raise ValueError(f"update_many: entry {i} must have 'id' and 'data' keys.")
            clean = {k: v for k, v in u["data"].items() if k not in _SYSTEM_COLUMN_NAMES}
            validation.validate_row(schema, clean)
            validation.validate_columns_known(schema, clean)
            ids.append(u["id"])
            cleaned.append(clean)
        self._check_values(schema, cleaned)
        if _records_who(schema, "updated_by", updated_by):
            cleaned = [{**c, "updated_by": updated_by} for c in cleaned]
        by_fields: dict[tuple[str, ...], list[tuple[UUID, dict]]] = {}
        for row_id, clean in zip(ids, cleaned):
            by_fields.setdefault(tuple(sorted(clean)), []).append((row_id, clean))

        async with self._conn_or(conn) as c:
            # See insert_many's own comment on c.transaction() here.
            async with c.transaction():
                results: list[dict] = []
                for columns, rows in by_fields.items():
                    if not columns:
                        # Same empty-SET guard as update() above — return the current
                        # rows unchanged rather than rendering invalid SQL.
                        results.extend(await self.get_many(table, [row_id for row_id, _ in rows], conn=c))
                    else:
                        results.extend(await self._update_same_fields(c, schema, columns, rows))
                return results

    async def _update_same_fields(
        self, c: Any, schema: TableSchema, columns: tuple[str, ...], rows: list[tuple[UUID, dict]]
    ) -> list[dict]:
        """update_many()'s statement, for rows that all change the fields in `columns`."""
        table = schema.table
        # Every value in an anonymous VALUES(...) list needs an explicit
        # cast — Postgres plans a prepared statement before it ever sees
        # the actual parameter values, so it can't infer "this matches
        # the numeric salary column" on its own; it silently falls back
        # to `text`, and every later reference to that column (in WHERE,
        # in SET) fails with a type mismatch. Casting per-value here,
        # right where each one enters the query, is what actually fixes
        # it — casting only the WHERE/SET reference isn't enough once a
        # second, differently-typed column is involved.
        #
        # f.sql_type() itself is wrong for a REFERENCE field whose
        # target_field points at a non-"id" column — it always returns
        # "UUID" (Field.sql_type() only knows what ONE field alone can
        # determine; see its docstring), but such a field's real
        # physical type could be e.g. VARCHAR(8). Casting a business-key
        # string to ::UUID here would fail outright, so REFERENCE columns
        # go through the cross-schema-resolved type instead.
        field_types = self._column_types(schema)
        data_columns = ["_row_id", *columns]
        data_casts = ["uuid", *(field_types[col] for col in columns)]
        set_clause = ", ".join(f'"{col}" = data."{col}"' for col in columns)
        data_col_list = ", ".join(f'"{col}"' for col in data_columns)
        results: list[dict] = []
        try:
            for chunk in _chunk_rows(rows, len(data_columns)):
                value_rows, params, pi = [], [], 1
                for row_id, clean in chunk:
                    values = [row_id, *(clean[col] for col in columns)]
                    value_rows.append(
                        "("
                        + ", ".join(
                            f"${pi + j}::{data_casts[j]}" for j in range(len(data_columns))
                        )
                        + ")"
                    )
                    params.extend(values)
                    pi += len(data_columns)
                query = (
                    f'UPDATE "{table}" SET {set_clause} '
                    f"FROM (VALUES {', '.join(value_rows)}) AS data({data_col_list}) "
                    f'WHERE "{table}".id = data._row_id RETURNING "{table}".*'
                )
                results.extend(_as_dicts(await c.fetch(query, *params)))
        except asyncpg.ForeignKeyViolationError as exc:
            raise validation.friendly_fk_error(exc, table=table) from exc
        except asyncpg.UniqueViolationError as exc:
            raise validation.friendly_unique_error(exc, table=table) from exc
        except asyncpg.NotNullViolationError as exc:
            raise validation.friendly_not_null_error(exc, table=table) from exc
        return results

    async def soft_delete_many(
        self, table: str, ids: list[UUID], *, deleted_by: str | None = None, conn: Any = None
    ) -> None:
        if not ids:
            return
        schema = self.schema(table)
        table = schema.table
        async with self._conn_or(conn) as c:
            try:
                if schema.system:
                    await self._hard_delete(c, f'DELETE FROM "{table}" WHERE id = ANY($1::uuid[])', ids, by=deleted_by)
                else:
                    # See soft_delete()'s own comment above — the same
                    # arc_soft_delete_to_trash trigger can raise a FK
                    # violation here too, one row still referenced by
                    # another table's plain REFERENCE column blocking the
                    # WHOLE batch (same all-or-nothing statement).
                    await c.execute(
                        f'UPDATE "{table}" SET _state = 99, updated_by = $1 WHERE id = ANY($2::uuid[])',
                        deleted_by,
                        ids,
                    )
            except _DELETE_BLOCKED_ERRORS as exc:
                raise validation.friendly_delete_fk_error(exc, table=table) from exc

    async def get_many(self, table: str, ids: list[UUID], *, conn: Any = None) -> list[dict]:
        table = self.schema(table).table
        if not ids:
            return []
        async with self._conn_or(conn) as c:
            return _as_dicts(
                await c.fetch(f'SELECT * FROM "{table}" WHERE id = ANY($1::uuid[])', ids)
            )

    async def clear(self, table: str, *, cleared_by: str | None = None) -> int:
        """`arc pgdb clear` — every row in `table` goes through the same
        soft-delete-to-trash trigger as a single soft_delete() would, not a
        raw TRUNCATE: recoverable from _trash, and cascades to child tables
        automatically (same mechanism, no special-casing here). Slower than
        TRUNCATE for a very large table (one trigger firing per row) —
        deliberate, matching every other destructive path in this system.
        A `"system": true` table has no _state/trigger machinery (see
        soft_delete's docstring) — cleared via a real DELETE instead, same
        "always hard delete" exception. Returns the number of rows cleared."""
        schema = self.schema(table)  # raises SchemaError with a clear message if unknown
        table = schema.table
        if schema.system:
            async with self.acquire() as c:
                result = await self._hard_delete(c, f'DELETE FROM "{table}"', by=cleared_by)
        else:
            result = await self.execute(
                f'UPDATE "{table}" SET _state = 99, updated_by = $1 WHERE _state IS DISTINCT FROM 99',
                cleared_by,
            )
        return int(result.split()[-1]) if result else 0

    # ------------------------------------------------------------------ #
    # `arc plugin disable <name> --wipe` — DDL-level, irreversible (unlike
    # clear() above, there's no _trash for a dropped TABLE, only for a
    # dropped ROW). Two real dependency questions, checked two different
    # ways because only one of them is something Postgres itself knows
    # about:
    #   1. Did another plugin PATCH extra fields onto a table this plugin
    #      owns? Postgres has no concept of "which ARC plugin owns this
    #      column" — dropping the table trivially takes those columns with
    #      it and Postgres raises nothing. Checked ourselves, against
    #      _field_registry, before touching anything.
    #   2. Does some OTHER plugin's table have a live REFERENCE (a real
    #      FK) pointing at one of these? Postgres already enforces this —
    #      a plain DROP TABLE (no CASCADE) fails outright with
    #      DependentObjectsStillExistError if so. Caught, not
    #      pre-checked ourselves — same "let the real constraint be the
    #      safety net" posture as the FK-existence pre-check that used to
    #      exist on the write path and was removed for being redundant
    #      (§3.9's write-path hardening notes).
    # Both are refused by default; `force=True` overrides both — dropping
    # the table anyway (patch case) or retrying with CASCADE (FK case).
    # ------------------------------------------------------------------ #
    async def wipe_plugin_tables(
        self, plugin: str, *, force: bool = False, dry_run: bool = False
    ) -> dict:
        """One plugin's tables: `wipe_plugins_tables` for a single name. Returns {"tables": [...ordered...],
        "audit_table": str | None, "row_counts": {table: int}}."""
        result = await self.wipe_plugins_tables([plugin], force=force, dry_run=dry_run)
        audit = result["audit_tables"]
        return {
            "tables": result["tables"],
            "audit_table": audit[0] if audit else None,
            "row_counts": result["row_counts"],
        }

    async def wipe_plugins_tables(
        self, plugins: list[str], *, force: bool = False, dry_run: bool = False
    ) -> dict:
        """Drops every table owned by ANY of `plugins` (and each one's audit table) in one pass. Returns
        {"tables": [...ordered...], "audit_tables": [...], "row_counts": {table: int}}. `row_counts` is always
        computed (even on a real, non-dry-run call) so the caller can show what was about to be destroyed either
        way. `dry_run=True` stops after computing the plan — no DDL executed at all, safe to call purely to
        preview.

        The plugins are wiped TOGETHER, which changes two checks that a plugin-by-plugin loop would get wrong:
        fields that one of the named plugins patched onto another named plugin's table do not count as "another
        plugin's data" (they go with the table, and the owner of those fields is being wiped too), and the drop
        order covers REFERENCE edges between tables of different named plugins (the referencing table first).
        Raises MigrationError (never touches anything) if a plugin NOT in `plugins` owns fields on one of these
        tables and force=False, or if the tables reference each other in a cycle."""
        names = list(dict.fromkeys(plugins))
        owner_of = {s.table: s.plugin for s in self.schemas() if s.plugin in names}
        tables = set(owner_of)
        if not tables:
            return {"tables": [], "audit_tables": [], "row_counts": {}}

        if not force:
            foreign = await self.fetch(
                'SELECT DISTINCT "table", plugin FROM _field_registry '
                'WHERE "table" = ANY($1) AND NOT (plugin = ANY($2))',
                list(tables),
                names,
            )
            if foreign:
                detail = ", ".join(
                    f"'{r['table']}' (has fields owned by '{r['plugin']}')" for r in foreign
                )
                wiping = ", ".join(f"'{name}'" for name in names)
                raise migrate.MigrationError(
                    f"cannot wipe {wiping}: {detail} — a plugin that is not being wiped has patched fields onto "
                    f"a table being dropped; dropping it would destroy that plugin's columns "
                    f"and data too. Pass force=True to do it anyway."
                )

        ordered = (
            migrate.order_for_clear(tables, self.ref_columns())
            if len(tables) > 1
            else sorted(tables)
        )

        audit_names = {f"_audit_{plugin}": plugin for plugin in sorted(set(owner_of.values()))}
        existing = await self.fetch(
            "SELECT table_name FROM information_schema.tables WHERE table_name = ANY($1)",
            list(audit_names),
        )
        audit_tables = sorted(row["table_name"] for row in existing)
        all_tables = [*ordered, *audit_tables]

        row_counts = {t: await self.fetch_val(f'SELECT COUNT(*) FROM "{t}"') for t in all_tables}

        if dry_run:
            return {"tables": ordered, "audit_tables": audit_tables, "row_counts": row_counts}

        # One transaction: every table goes, with what is written down about it, or none does. One statement for the
        # tables, so that links between them are no obstacle in whichever order they come.
        listed = ", ".join(f'"{table}"' for table in all_tables)
        async with self.acquire() as conn, conn.transaction():
            try:
                await conn.execute(f"DROP TABLE {listed}" + (" CASCADE" if force else ""))
            except asyncpg.exceptions.DependentObjectsStillExistError as exc:
                raise migrate.MigrationError(
                    f"cannot drop these tables: something outside this plugin still references one of them "
                    f"({exc}). Nothing was dropped. Pass force=True to CASCADE — this destroys the dependent object too."
                ) from exc
            for table in ordered:  # a child table's parents may belong to a plugin that stays
                await conn.execute(migrate.ddl.child_cascades_off_sql(table))
            for audit_table in audit_tables:
                # The trigger itself disappears along with its table (a
                # trigger is a property of the table it's attached to) — only
                # the shared trigger FUNCTION is a separate object that
                # outlives it and needs its own cleanup.
                await conn.execute(f'DROP FUNCTION IF EXISTS "arc_audit_{audit_names[audit_table]}"() CASCADE')
            for registry in ("_field_registry", "_unique_together", "_index_registry", "_patch_history"):
                await conn.execute(f'DELETE FROM {registry} WHERE "table" = ANY($1)', all_tables)

        return {"tables": ordered, "audit_tables": audit_tables, "row_counts": row_counts}

    async def get(self, table: str, id: UUID, *, conn: Any = None) -> dict | None:
        table = self.schema(table).table
        async with self._conn_or(conn) as c:
            return _as_dict(await c.fetchrow(f'SELECT * FROM "{table}" WHERE id = $1', id))

    # get_by() is gone (docs/arc.MD §3.11): it was a narrow single-field-
    # equality stopgap superseded by arc.relay.get(table, {field: value}),
    # which validates through the real Query Engine. Nothing in-tree called
    # it anymore — removed rather than left as a second, weaker filter path.


def register(kernel: Any) -> None:
    kernel.settings.declare(
        DSN_KEY, secret=True,
        type=str,
        doc="The address of the PostgreSQL database ARC uses, written like "
        "`postgresql://user:password@host:5432/database`. It contains the password, so it is kept as a secret. "
        "ARC cannot start without it.",
        applies="restart",
    )
    # Typed declare (§1 P0, Improvement Doc's own example key): get() below
    # now returns a real int, defaulting to 1/10 when unset, and a bad
    # value (non-numeric, hand-edited arc.toml) fails at arc.boot() with a
    # clear message instead of this register() raising a bare ValueError.
    kernel.settings.declare(
        POOL_MIN_SIZE_KEY,
        type=int,
        default=1,
        doc="The fewest database connections one ARC process keeps open and ready.",
        applies="restart",
    )
    kernel.settings.declare(
        POOL_MAX_SIZE_KEY,
        type=int,
        default=10,
        doc="The most database connections one ARC process keeps open (the size of its connection pool). `arc "
        "deploy` may give each kind of process its own number.",
        applies="restart",
    )
    kernel.settings.declare(
        budget.BUDGET_KEY,
        type=int,
        default=0,
        doc="The total number of database connections ARC may use. `0` (the default) means ARC works it out from "
        "PostgreSQL: its `max_connections` minus the ones kept for administrators, and the limits of the role "
        "and the database. Set it yourself when those numbers are not the real limit, for example behind "
        "PgBouncer or on a managed database that hides them.",
        applies="restart",
    )
    kernel.settings.declare(
        budget.RESERVE_KEY,
        type=int,
        default=sizing.DEFAULT_CONNECTION_RESERVE,
        doc="How many database connections to keep free for everything that is not a long-running ARC process: "
        "migrations, `arc console`, backups, an administrator using psql, and other applications.",
    )
    kernel.settings.declare(
        budget.PLAN_KEY,
        default="",
        type=str,
        doc="A note written by `arc deploy`: how many database connections each kind of process may use, and the "
        "limit it was planned for. Do not edit it. To change the number for one kind of process, set "
        "`pgdb_pool_max_size_<role>`.",
        applies="restart",
    )
    kernel.settings.declare(
        SLOW_QUERY_THRESHOLD_MS_KEY,
        type=int,
        default=0,
        doc="Write a warning to the log for any database query that takes longer than this many milliseconds. 0 "
        "(the default) turns slow-query logging off.",
        applies="restart",
    )
    kernel.settings.declare(
        STATEMENT_TIMEOUT_MS_KEY,
        type=int,
        default=30_000,
        doc="The longest one database query may run, in milliseconds (default 30000, which is 30 seconds). "
        "PostgreSQL cancels a longer one. 0 turns the limit off.",
        applies="restart",
    )
    kernel.settings.declare(
        POOL_ACQUIRE_TIMEOUT_MS_KEY,
        type=int,
        default=DEFAULT_POOL_ACQUIRE_TIMEOUT_MS,
        doc="How long, in milliseconds, a request waits for a free database connection before giving up with an "
        "error (default 2000, which is 2 seconds). It is also how long requests wait when PostgreSQL has stopped "
        "answering. 0 means wait for ever.",
        applies="restart",
    )
    kernel.settings.declare(
        "pgdb_migration_lock_wait_seconds",
        type=int,
        default=900,
        doc="How long `arc pgdb migrate` (and the admin schema pages) wait for another migrate that is already "
        "running before giving up with an error that names it (default 900, which is 15 minutes). Without a limit "
        "one stuck migrate keeps every other one waiting until someone ends it. 0 means wait for ever.",
    )
    kernel.settings.declare(
        IDLE_IN_TRANSACTION_TIMEOUT_MS_KEY,
        type=int,
        default=60_000,
        doc="How long, in milliseconds, a database transaction may sit open doing nothing before PostgreSQL ends "
        "it (default 60000, which is 1 minute). It stops a stuck or forgotten transaction from holding a "
        "connection and locks for ever. 0 turns it off.",
        applies="restart",
    )
    kernel.settings.declare(
        TIMEOUTS_PER_CHECKOUT_KEY,
        type=bool,
        default=False,
        doc="How the two time limits above reach PostgreSQL. Off (the default): they are set once, when a "
        "connection is opened, at no cost per request. Turn it on only if the database is reached through a "
        "connection pooler that refuses such start-up settings (PgBouncer in transaction mode, unless it ignores "
        "them): both limits are then sent with every request, in one extra round trip. Takes effect the next "
        "time the server starts.",
        applies="restart",
    )
    kernel.settings.declare(
        CLIENT_QUERY_TIMEOUT_MS_KEY,
        type=int,
        default=None,
        doc="How long, in milliseconds, ARC waits for the answer to one database query before giving up by itself, "
        "even when PostgreSQL never answers (a frozen server, a network that silently drops packets), which "
        "pgdb_statement_timeout_ms cannot cover. Unset (the default): 5 seconds more than "
        "pgdb_statement_timeout_ms, so PostgreSQL's own limit stops a slow query first, and no limit when that one "
        "is off. 0 turns it off. Code that runs a longer query on purpose passes its own `timeout=` to that call; "
        "schema migrations already do. Takes effect the next time the server starts.",
        applies="restart",
    )
    kernel.settings.declare(
        CONNECT_TIMEOUT_MS_KEY,
        type=int,
        default=10_000,
        doc="How long, in milliseconds, opening one new database connection may take before it fails (default "
        "10000, which is 10 seconds). 0 means wait for ever. Takes effect the next time the server starts.",
        applies="restart",
    )

    dsn = kernel.settings.get(DSN_KEY, reveal=True)
    if dsn is None:
        raise RuntimeError(
            f"'{DSN_KEY}' is not set. Run: "
            f"arc settings set {DSN_KEY} postgresql://user:pass@host:5432/dbname --secret"
        )
    arc.guard.allow("pgdb", [dsn])

    min_size = kernel.settings.get(POOL_MIN_SIZE_KEY)
    # Which kind of process is this, and what pool should it have? An operator's per-role setting
    # beats the deployment's plan, which beats the global default (budget.resolve_pool_size).
    role = budget.role_from_environment()
    plan = sizing.ConnectionPlan.from_json(budget.plan_text(kernel.settings.get(budget.PLAN_KEY)))
    max_size, size_source = budget.resolve_pool_size(
        role,
        get=kernel.settings.get,
        plan=plan,
        global_size=kernel.settings.get(POOL_MAX_SIZE_KEY),
    )
    min_size = min(min_size, max_size)
    slow_query_threshold_ms = kernel.settings.get(SLOW_QUERY_THRESHOLD_MS_KEY)
    statement_timeout_ms = kernel.settings.get(STATEMENT_TIMEOUT_MS_KEY)
    pool_acquire_timeout_ms = kernel.settings.get(POOL_ACQUIRE_TIMEOUT_MS_KEY)
    idle_in_transaction_timeout_ms = kernel.settings.get(IDLE_IN_TRANSACTION_TIMEOUT_MS_KEY)
    timeouts_per_checkout = kernel.settings.get(TIMEOUTS_PER_CHECKOUT_KEY)
    client_query_timeout_ms = kernel.settings.get(CLIENT_QUERY_TIMEOUT_MS_KEY)
    connect_timeout_ms = kernel.settings.get(CONNECT_TIMEOUT_MS_KEY)
    for key, value in ((CLIENT_QUERY_TIMEOUT_MS_KEY, client_query_timeout_ms), (CONNECT_TIMEOUT_MS_KEY, connect_timeout_ms)):
        if value is not None and value < 0:
            raise RuntimeError(
                f"'{key}' is {value}; it cannot be negative. Fix it with "
                f"`arc settings set {key} <milliseconds>` (0 turns the limit off)."
            )

    provider = PgDbProvider(
        kernel,
        dsn,
        min_size=min_size,
        max_size=max_size,
        slow_query_threshold_ms=slow_query_threshold_ms,
        statement_timeout_ms=statement_timeout_ms,
        pool_acquire_timeout_ms=pool_acquire_timeout_ms,
        idle_in_transaction_timeout_ms=idle_in_transaction_timeout_ms,
        timeouts_per_checkout=timeouts_per_checkout,
        client_query_timeout_ms=client_query_timeout_ms,
        connect_timeout_ms=connect_timeout_ms,
        role=role,
        plan=plan,
        size_source=size_source,
        connection_budget=kernel.settings.get(budget.BUDGET_KEY) or 0,
    )
    kernel.export(CAPABILITY, provider, requires=[], optional_requires=[])
    # system.reload -> full re-scan of every registered schemas/patches
    # directory (see reconcile()'s own docstring). Subscribed here, inside
    # register(), so the subscription is attributed to "pgdb" and dies
    # with this kernel on a re-boot (arc.events' per-Kernel registry).
    arc.events.on(arc.events.RELOAD_EVENT, provider.reconcile)
    # The same re-scan, asked for by name: the admin broadcasts it after it deletes a schema or patch FILE. Nothing in
    # the database changes then, so the reload stamp above does not move, and without this every other process would
    # keep serving a table whose schema is gone (the Data Browser would still list it and take new rows).
    arc.events.on(SCHEMAS_REREAD_EVENT, provider.reconcile)
    arc.events.declare(
        SCHEMAS_REREAD_EVENT,
        doc="Read every schema and patch file again now. Broadcast (arc.events.broadcast) by the admin after it "
        "deletes a schema or patch file; each process then forgets the tables whose files are gone.",
    )
    # What pgdb emits, so `arc events` can list it. Payload fields are the keyword arguments every handler gets.
    arc.events.declare(
        "pgdb.schema.changed",
        doc="A table's schema was registered or changed in THIS process (rich, process-local; other processes get "
        "the generic system.reload and reconcile from the database).",
        payload=["table", "plugin"],
    )
    arc.events.declare(
        migrate.PRE_MIGRATION_EVENT,
        doc="A migration was confirmed and is about to be applied; the database still has the OLD shape. Fires "
        "only when there is real work, from `arc pgdb migrate` and the admin's Apply Now.",
        payload=["schema_version", "source", "reference", "plugin", "table", "changes", "routines"],
    )
    arc.events.declare(
        migrate.POST_MIGRATION_EVENT,
        doc="A migration finished and the lock was released; the database has the NEW shape. Never fires for a "
        "failed or aborted migration. Same payload as pgdb.premigration.",
        payload=["schema_version", "source", "reference", "plugin", "table", "changes", "routines"],
    )
