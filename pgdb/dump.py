"""
pgdb.dump
-----------------
`pg_dump` / `pg_restore` around a DSN: what `arc pgdb backup` / `restore` use for a database or a
slice of it, and what `arc backup` (the kernel's full backup) uses for the whole database.

Real client tools, not a reimplementation. The one thing worth doing here is how they are called: the
DSN is split so that the password travels in the child's environment (PGPASSWORD), never in argv,
where any local user can read it out of /proc/<pid>/cmdline or `ps`.
"""

from __future__ import annotations

import asyncio
import glob
import os
import re
import shutil
import subprocess
import tempfile
from collections.abc import Sequence
from pathlib import Path
from urllib.parse import unquote, urlparse

import asyncpg
from arc import permissions


class DumpError(RuntimeError):
    """A pg_dump / pg_restore run failed, or the tools are missing."""


def connection_args(dsn: str) -> tuple[list[str], str, dict[str, str]]:
    """Splits `dsn` into (connection args, dbname, environment) for pg_dump/pg_restore, instead of
    handing either tool the raw DSN as a single argv element.

    argv is world-readable for the life of the process - any local user can read the full DSN,
    password included, out of /proc/<pid>/cmdline or `ps aux` - but a process's own environment is
    not. host/port/user/dbname aren't secret, so only the password moves to PGPASSWORD (the standard
    env var every libpq client tool already reads for exactly this). `unquote()` undoes this
    project's own DSN construction, which quote_plus's user/password so `@`/`:`/`/` in either can't
    be misparsed as DSN structure - urlparse's .username/.password hand back the still-encoded form."""
    parsed = urlparse(dsn)
    args: list[str] = []
    if parsed.hostname:
        args += ["-h", parsed.hostname]
    if parsed.port:
        args += ["-p", str(parsed.port)]
    if parsed.username:
        args += ["-U", unquote(parsed.username)]
    env = dict(os.environ)
    if parsed.password:
        env["PGPASSWORD"] = unquote(parsed.password)
    return args, parsed.path.lstrip("/"), env


#: Where the packages of one PostgreSQL version keep its tools, beside what is on PATH. Several versions are often
#: installed together, and only one of them can be first on PATH.
_TOOL_FOLDERS = (
    "/opt/homebrew/opt/postgresql@*/bin",
    "/usr/local/opt/postgresql@*/bin",
    "/usr/lib/postgresql/*/bin",
    "/usr/pgsql-*/bin",
    "/Applications/Postgres.app/Contents/Versions/*/bin",
)


def _installed(name: str) -> list[tuple[int, str]]:
    """(major version, path) of every `name` (pg_dump, pg_restore) on this machine, those on PATH first."""
    folders = [f for f in os.environ.get("PATH", "").split(os.pathsep) if f]
    folders += [folder for pattern in _TOOL_FOLDERS for folder in sorted(glob.glob(pattern))]
    found: list[tuple[int, str]] = []
    for path in dict.fromkeys(os.path.join(folder, name) for folder in folders):
        if not (os.path.isfile(path) and os.access(path, os.X_OK)):
            continue
        try:
            said = subprocess.run([path, "--version"], capture_output=True, text=True, timeout=10).stdout
        except (OSError, subprocess.TimeoutExpired):
            continue
        if version := re.search(r"\b(\d+)", said):
            found.append((int(version[1]), path))
    return found


def client_tool(name: str, server: int | None = None) -> str:
    """The `name` to use with a server of major version `server`: of the same version, else the nearest newer one,
    else the newest there is (which then says itself that it is too old). Without `server`: the newest."""
    found = _installed(name)
    if not found:
        require_tools(name)
        raise DumpError(f"`{name}` was found but does not run")
    if server is not None and (fits := [tool for tool in found if tool[0] >= server]):
        return min(fits, key=lambda tool: tool[0])[1]
    return max(found, key=lambda tool: tool[0])[1]


def require_tools(*names: str) -> None:
    """Raise DumpError naming whichever of `names` (pg_dump, pg_restore) is not on this machine."""
    missing = [n for n in names if shutil.which(n) is None and not _installed(n)]
    if missing:
        raise DumpError(
            f"{' and '.join('`' + n + '`' for n in missing)} not found - install the "
            f"PostgreSQL client tools (e.g. `apt install postgresql-client`)."
        )


#: What each tool prints when something is in the way, and what to do about it. PostgreSQL's tools refuse to
#: dump a server newer than themselves, and a restore cannot read an archive made by newer tools; neither is fixed by
#: retrying, only by installing client tools of the right version.
_HINTS = (
    (
        "server version mismatch",
        "The PostgreSQL client tools are older than the server, and they refuse to dump a newer server. Install "
        "postgresql-client-<the server's major version> (or newer); on Debian and Ubuntu that package comes from the "
        "PostgreSQL apt repository.",
    ),
    (
        "unsupported version",
        "This archive was made by newer PostgreSQL tools than this pg_restore. Restore it with a pg_restore of the "
        "same major version as the tool that made it, or newer.",
    ),
    (
        "because other objects depend on it",
        "Something that is not being restored links to a table that is. Restore them together, or remove that link first.",
    ),
)


def _hint(output: str) -> str:
    return next((hint for marker, hint in _HINTS if marker in output), "")


def _run(argv: list[str], env: dict[str, str], what: str) -> subprocess.CompletedProcess:
    result = subprocess.run(argv, env=env, capture_output=True, text=True)
    if result.returncode != 0:
        output = result.stderr or result.stdout
        lines = [line.strip() for line in output.splitlines() if line.strip()]
        # the lines that say what went wrong, not the "errors ignored on restore: 3" summary after them
        errors = [line for line in lines if "error" in line.lower() and "ignored on restore" not in line]
        errors = errors[:4] + [line for line in lines if line.startswith("DETAIL:")][:1]
        detail = errors or lines[-3:]
        message = f"{what} failed (exit {result.returncode}): " + (" | ".join(detail) or "no output")
        hint = _hint(output)
        raise DumpError(message + (f"\n{hint}" if hint else ""))
    return result


def _look(dsn: str) -> tuple[int, set[str], set[str]]:
    """(major version, extensions, tables) of the database `dsn` names."""

    async def look() -> tuple[int, set[str], set[str]]:
        conn = await asyncpg.connect(dsn, timeout=10)
        try:
            extensions = await conn.fetch("SELECT extname FROM pg_extension")
            tables = await conn.fetch("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
            return conn.get_server_version().major, {r[0] for r in extensions}, {r[0] for r in tables}
        finally:
            await conn.close()

    try:
        return asyncio.run(look())
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        raise DumpError(f"cannot reach the database: {exc or type(exc).__name__}") from exc


def dump(dsn: str, out: Path, *, tables: Sequence[str] = ()) -> None:
    """pg_dump the database (or only `tables`) to `out` in the custom format (compressed, and what
    pg_restore needs for selective restores)."""
    tool = client_tool("pg_dump", _look(dsn)[0])
    existed = out.exists()
    permissions.ensure_private_file(out)  # holds every row, password hashes included
    args, dbname, env = connection_args(dsn)
    argv = [tool, "-Fc", "-f", str(out), *args, dbname]
    for table in tables:
        argv += ["-t", table]
    try:
        _run(argv, env, "pg_dump")
    except DumpError:
        if not existed:  # an empty file would look like a backup
            out.unlink(missing_ok=True)
        raise


#: One line of `pg_restore --list`: "3857; 1259 17865 INDEX public idx_job_log_status arc_user"
_ENTRY = re.compile(r"\d+; \d+ \d+ (?P<kind>[A-Z]+(?: [A-Z]+)*) (?P<schema>\S+) (?P<name>.+)")
_INDEX_ON = re.compile(r'^CREATE (?:UNIQUE )?INDEX "?([^" ]+)"? ON (?:ONLY )?(?:"[^"]+"|[^". ]+)\."?([^" ]+)"? ', re.MULTILINE)
#: Entries named "<table> <what>", or just "<table>"
_OF_A_TABLE = {
    "TABLE", "TABLE DATA", "CONSTRAINT", "CHECK CONSTRAINT", "FK CONSTRAINT", "TRIGGER", "DEFAULT", "RULE", "POLICY",
    "ROW SECURITY", "STATISTICS DATA",
}  # fmt: skip


def _table_of(kind: str, name: str, index_tables: dict[str, str]) -> str | None:
    """The table that an entry of a dump belongs to."""
    words = name.split()
    if kind in _OF_A_TABLE:
        return words[0]
    if kind == "INDEX":
        return index_tables.get(words[0])
    if kind in ("COMMENT", "ACL"):  # "TABLE <table>", "COLUMN <table>.<column>", "INDEX <index>", "TRIGGER <name> ON <table>"
        if words[0] == "INDEX":
            return index_tables.get(words[1])
        if "ON" in words[2:]:
            return words[words.index("ON", 2) + 1]
        if words[0] in ("TABLE", "COLUMN"):
            return words[1].split(".")[0]
    return None


def restore(
    dsn: str,
    dump_file: Path,
    *,
    tables: Sequence[str] = (),
    replace: bool = True,
    portable: bool = False,
) -> list[str]:
    """pg_restore `dump_file` into the database `dsn` names, whole or not at all: it is one transaction.

    tables:  only these, each with its keys, indexes and triggers. Returns those the dump does not hold, which are
             left as they are; DumpError if it holds none of them.
    replace: drop each object first (--clean --if-exists) - what `arc pgdb restore` has always done
             to put a table back. False: restore into an empty database, and fail on a clash.
    portable: ignore the original owners and grants (--no-owner --no-privileges) - for restoring a whole
             backup somewhere else, where the role that owned things may not exist.

    An extension the database already has is left alone: it often belongs to an administrator, and only its owner may
    drop it."""
    server, extensions, present = _look(dsn)
    tool = client_tool("pg_restore", server)
    entries = [(line, m) for line in _contents(tool, dump_file).splitlines() if (m := _ENTRY.match(line))]
    held = {m["name"].split()[0] for _, m in entries if m["kind"] == "TABLE"}
    if tables:
        if not held & set(tables):
            raise DumpError(f"the dump does not hold {', '.join(sorted(tables))}; nothing was restored")
        script = _run([tool, "--section=post-data", "-f", "-", str(dump_file)], dict(os.environ), "pg_restore").stdout
        index_tables = dict(_INDEX_ON.findall(script))
        chosen = [line for line, m in entries if _table_of(m["kind"], m["name"], index_tables) in tables]
    else:
        def installed(m: re.Match[str]) -> bool:
            words = m["name"].split()
            return (m["kind"] == "EXTENSION" and words[0] in extensions) or (
                m["kind"] == "COMMENT" and words[0] == "EXTENSION" and words[1] in extensions
            )

        chosen = [line for line, m in entries if not installed(m)]

    args, dbname, env = connection_args(dsn)
    argv = [tool, *args, "-d", dbname, "--single-transaction"]
    if replace:
        argv += ["--clean", "--if-exists"]
    if portable:
        argv += ["--no-owner", "--no-privileges"]
    with tempfile.NamedTemporaryFile("w", suffix=".list") as listing:
        listing.write("\n".join(chosen) + "\n")
        listing.flush()
        try:
            _run([*argv, "-L", listing.name, str(dump_file)], env, "pg_restore")
        except DumpError as exc:
            message = f"{exc}\nThe database was not changed."
            newer = sorted(present - held)
            if "depend on it" in str(exc) and not tables and newer:
                message += f" Tables that this dump does not hold: {', '.join(newer)}. Drop the ones made after it first."
            raise DumpError(message) from exc
    return sorted(set(tables) - held)


def _contents(tool: str, dump_file: Path) -> str:
    return _run([tool, "--list", str(dump_file)], dict(os.environ), "pg_restore --list").stdout


def describe(dump_file: Path) -> str:
    """The dump's table of contents (`pg_restore --list`). Raises DumpError if the file is not a
    readable pg_dump custom-format archive - the cheapest check that a backup is not garbage."""
    return _contents(client_tool("pg_restore"), dump_file)


_RELATIONS_SQL = """
SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg\\_toast%'
  AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
"""


def is_empty(dsn: str) -> bool:
    """Does the database hold no tables, views or sequences of its own? A restore target should."""

    async def count() -> int:
        conn = await asyncpg.connect(dsn, timeout=10)
        try:
            return int(await conn.fetchval(_RELATIONS_SQL))
        finally:
            await conn.close()

    return asyncio.run(count()) == 0
