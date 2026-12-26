"""
pgdb.protected
--------------
Tables a REFERENCE field may not point at.

These are the tables the framework and the bundled plugins keep for themselves: sign-in and sessions, the field
registry, the audit trails, background-job logs, the admin console's own bookkeeping. A REFERENCE to one of them
would make an app's table depend on something it does not own: the foreign key (ON DELETE RESTRICT) would block
the owner's own clean-up, a schema change in the owner would break the app, and a row in a table meant to be
managed only through its plugin's own screens and API could be pointed at directly.

The rule: a protected table can be referenced ONLY by a schema or patch of the plugin that owns it
(authn's `_sessions.user` -> `_users`; admin's `_data_import_row.job` -> `_data_import_export_job`).
Any other plugin is refused. To keep a person, a role or a job against a row of its own, a table stores a plain value
(a username in a STRING field, an id in a UUID field), which carries no foreign key.

Enforced twice, so the problem shows early and cannot slip past:
  * when a schema or patch FILE is loaded (pgdb.model) — the Schema Builder's save and the CLI both stop here;
  * when every loaded file's targets are resolved (pgdb.migrate.resolve_ref_targets) — covers a target spelled as
    a table name instead of a file stem.

To protect another table, add it to PROTECTED_TABLES below with its owning plugin. Tables that are not in
Postgres at all are not listed: arc's own settings/secrets store is a SQLite file (`.arc/arc.store.db`), which
no foreign key can reach.
"""

from __future__ import annotations

# table name -> the plugin that owns it (the only plugin allowed to point a REFERENCE at it)
PROTECTED_TABLES: dict[str, str] = {
    # authn — sign-in, sessions and access
    "_users": "authn",
    "_roles": "authn",
    "_sessions": "authn",
    "_access_keys": "authn",
    "_password_resets": "authn",
    "_impersonation_tickets": "authn",
    # admin — the console's own bookkeeping
    "_data_import_export_job": "admin",
    "_data_import_row": "admin",
    "_table_views": "admin",
    # relay — the background-job log
    "_job_log": "relay",
    # pgdb — created by its own bootstrap SQL, not by any schema file, so no plugin may point at them
    "_field_registry": "pgdb",
    "_index_registry": "pgdb",
    "_patch_history": "pgdb",
    "_routines_history": "pgdb",
    "_trash": "pgdb",
    "_unique_together": "pgdb",
}

# `_audit_<plugin>`: the audit trail pgdb keeps for each plugin that audits a table
AUDIT_TABLE_PREFIX = "_audit_"
AUDIT_OWNER = "pgdb"


def owner_of(table: str) -> str | None:
    """The plugin that owns `table` if it is protected, else None. `table` is a physical table name or a schema-file
    stem; the match ignores case and surrounding spaces."""
    name = (table or "").strip().lower()
    if name in PROTECTED_TABLES:
        return PROTECTED_TABLES[name]
    if name.startswith(AUDIT_TABLE_PREFIX):
        return AUDIT_OWNER
    return None


def reference_refusal(plugin: str, target: str) -> str | None:
    """Why a REFERENCE from `plugin`'s schema or patch to `target` is refused, or None when it is allowed."""
    owner = owner_of(target)
    if owner is None or owner == plugin:
        return None
    return (
        f"a REFERENCE cannot point at '{target}': it is a table {owner} keeps for itself, and only {owner}'s own "
        f"schemas may reference it. To keep a value that matches a row there, store it in a plain field instead "
        f"(a username in a STRING field, an id in a UUID field)."
    )
