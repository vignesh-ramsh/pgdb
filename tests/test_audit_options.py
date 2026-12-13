"""A field's audit options: `"audit_ignore": true` (never recorded, not even when the row changes in another field
too) and `"audit_hide": true` (a change is recorded, its value is shown as ****). The audit row holds only the fields
that changed. The file checks need nothing; the trigger runs against a real PostgreSQL (ARC_TEST_PG_DSN), on a scratch
table of its own."""

import asyncio
import dataclasses
import importlib
import json
import os
from types import SimpleNamespace

import pytest

import arc
from pgdb import ddl
from pgdb.model import SchemaError, load_schema_file

DSN = os.environ.get("ARC_TEST_PG_DSN")

WIDGET = {
    "audit": True,
    "fields": [
        {"id": "AA01", "name": "code", "type": "STRING", "length": 20, "required": True, "unique": True},
        {"id": "AA02", "name": "label", "type": "STRING", "length": 80},
        {"id": "AA03", "name": "seen_at", "type": "DATETIME", "audit_ignore": True},
        {"id": "AA04", "name": "secret", "type": "STRING", "length": 200, "audit_hide": True},
    ],
}


# the same table with a second ignored field, for the trigger test
WIDGET_AUDITED = {**WIDGET, "fields": [*WIDGET["fields"], {"id": "AA05", "name": "visits", "type": "INT", "audit_ignore": True}]}
NOT_IGNORED = {"seen_at": {"audit_ignore": False}, "visits": {"audit_ignore": False}}


def _marked(content, **flags):
    """`content` with the named fields' audit flags set as given ({"seen_at": {"audit_ignore": False}})."""
    return {**content, "fields": [{**f, **flags.get(f["name"], {})} for f in content["fields"]]}


def _replan(schema, **flags):
    """`schema` with the named fields' audit flags changed — what an edited file would load as."""
    fields = [dataclasses.replace(f, **flags.get(f.name, {})) for f in schema.fields]
    return dataclasses.replace(schema, fields=fields)


def _load(tmp_path, content, name="AudOptWidget"):
    path = tmp_path / f"{name}.json"
    path.write_text(json.dumps(content))
    return load_schema_file(path, plugin="audopt")


# ------------------------------------------------------------------ the file


def test_the_table_lists_its_marked_fields_in_file_order(tmp_path):
    schema = _load(tmp_path, _marked(WIDGET, label={"audit_ignore": True}))
    assert schema.audit_ignore == ("label", "seen_at")
    assert schema.audit_hide == ("secret",)
    assert [f.name for f in schema.fields if f.audit_hide] == ["secret"]
    plain = _load(tmp_path, _marked(WIDGET, seen_at={"audit_ignore": False}, secret={"audit_hide": False}))
    assert (plain.audit_ignore, plain.audit_hide) == ((), ())


@pytest.mark.parametrize(
    ("content", "message"),
    [
        ({**WIDGET, "audit": False}, 'seen_at, secret are marked audit_ignore/audit_hide, but the table has no "audit": true'),
        (_marked(WIDGET, secret={"audit_hide": "yes"}), "audit_hide"),  # a boolean (the structural check)
        ({**WIDGET, "audit_ignore": ["seen_at"]}, "audit_ignore"),  # no longer a table key
        (
            {**WIDGET, "fields": [*WIDGET["fields"], {"id": "AA05", "name": "lines", "type": "TABLE", "target": "X", "audit_hide": True}]},
            "a TABLE field is a child table",
        ),
    ],
)
def test_a_wrong_option_is_refused_with_what_is_wrong(tmp_path, content, message):
    with pytest.raises(SchemaError, match=message):
        _load(tmp_path, content)


def test_the_trigger_gets_the_options_as_arguments_and_none_without_options():
    assert ddl.audit_trigger_args() == []
    assert ddl.audit_trigger_args(["seen_at"], []) == ['["seen_at"]', "[]"]
    # in any order: moving fields around in the file is not an audit change
    assert ddl.audit_trigger_args(["seen_at", "label"], []) == ddl.audit_trigger_args(["label", "seen_at"], [])
    plain = ddl.audit_attach_sql("t", "audopt")[1]
    assert plain.endswith("EXECUTE FUNCTION arc_audit_audopt()")  # exactly what it always was
    assert ddl.audit_attach_sql("t", "audopt", ["seen_at"], ["secret"])[1].endswith(
        """EXECUTE FUNCTION arc_audit_audopt('["seen_at"]', '["secret"]')"""
    )


# ------------------------------------------------------------------ the trigger


@pytest.mark.skipif(not DSN, reason="ARC_TEST_PG_DSN not set")
def test_the_trigger_stores_only_what_changed_leaves_ignored_out_and_masks_hidden(tmp_path, monkeypatch):
    import asyncpg
    from pgdb import introspect
    from pgdb import migrate as pm

    monkeypatch.setattr(arc, "tz", importlib.import_module("arc.tz"), raising=False)
    monkeypatch.setattr(arc, "settings", SimpleNamespace(get=lambda *a, **k: None), raising=False)
    schema = _load(tmp_path, WIDGET_AUDITED)
    table, audit = schema.table, "_audit_audopt"

    async def run():
        conn = await asyncpg.connect(DSN)

        async def migrate(s):
            plan = await pm.build_plan(conn, [s], [])
            await pm.apply_plan(conn, plan, reference=pm.migration_reference())
            return plan

        async def history():
            rows = await conn.fetch(f'SELECT changes, changed_by FROM "{audit}" ORDER BY id')
            return [(json.loads(r["changes"]), r["changed_by"]) for r in rows]

        async def newest():
            return (await history())[-1][0]

        def only(changes, before, after):
            """The row holds exactly these fields, before and after, and says it is a diff."""
            assert changes == {"format": "diff", "before": before, "after": after}

        try:
            for name in (table, audit):
                await conn.execute(f'DROP TABLE IF EXISTS "{name}" CASCADE')
            await migrate(schema)
            assert await introspect.trigger_args(conn, table, "arc_audit_audopt") == ['["seen_at", "visits"]', '["secret"]']

            row = await conn.fetchval(
                f'INSERT INTO "{table}" (code, label, secret, created_by, updated_by) '
                "VALUES ('w1', 'one', 's3cret', 'ann', 'ann') RETURNING id"
            )
            upd = f'UPDATE "{table}" SET {{}} WHERE id = $1'
            assert await history() == []  # a new row is not an update: nothing recorded

            # only ignored fields (and the stamps that move with them), however many: no history
            await conn.execute(upd.format("seen_at = now(), visits = 5"), row)
            await conn.execute(upd.format("seen_at = now() + interval '1 hour', updated_by = 'bob'"), row)
            assert await history() == []
            await conn.execute(upd.format("label = label"), row)  # an update that changes nothing
            assert await history() == []

            # a real change with ignored fields changing alongside: only the real one is recorded
            await conn.execute(upd.format("label = 'two', visits = 6, seen_at = now() + interval '2 hours'"), row)
            [(changes, who)] = await history()
            only(changes, {"label": "one"}, {"label": "two"})
            assert who == "bob"

            # two real fields: both, each with its old and new value, and nothing that stayed the same
            await conn.execute(upd.format("code = 'w2', label = 'three'"), row)
            only(await newest(), {"code": "w1", "label": "two"}, {"code": "w2", "label": "three"})

            # the hidden field changes: recorded, as **** on both sides, never either value
            await conn.execute(upd.format("secret = 'n3w'"), row)
            only(await newest(), {"secret": "****"}, {"secret": "****"})
            await conn.execute(upd.format("secret = 'n4', label = 'four'"), row)
            only(await newest(), {"label": "three", "secret": "****"}, {"label": "four", "secret": "****"})
            dump = json.dumps(await history())
            assert not any(v in dump for v in ("s3cret", "n3w", "n4"))
            assert len(await history()) == 4

            # an option off in the file: a real change in the plan, the trigger follows it, the field is recorded
            plan = await migrate(_replan(schema, **NOT_IGNORED))
            [op] = [o for o in plan.ops if o.table == table and "audit" in o.description and not o.maintenance]
            assert "update audit options" in op.description and "secret shown as ****" in op.description
            assert await introspect.trigger_args(conn, table, "arc_audit_audopt") == ["[]", '["secret"]']
            await conn.execute(upd.format("visits = 7"), row)
            only(await newest(), {"visits": 6}, {"visits": 7})

            # a field another plugin's patch adds can be marked too: it joins the table's own
            (tmp_path / "patches").mkdir()
            (tmp_path / "patches" / "AudOptWidget.json").write_text(json.dumps({"fields": [
                {"id": "AB01", "name": "synced_at", "type": "DATETIME", "audit_ignore": True},
            ]}))
            from pgdb.model import load_patch_file

            patch = load_patch_file(tmp_path / "patches" / "AudOptWidget.json", plugin="audopt2")
            plan = await pm.build_plan(conn, [_replan(schema, **NOT_IGNORED)], [patch])
            [op] = [o for o in plan.ops if o.table == table and "audit" in o.description and not o.maintenance]
            assert "synced_at never recorded" in op.description

            # unchanged options: the re-attach stays quiet upkeep
            plan = await pm.build_plan(conn, [_replan(schema, **NOT_IGNORED)], [])
            assert not [o for o in plan.ops if o.table == table and not o.maintenance]

            # no options at all: attached without arguments; still only the changed fields, now with values
            await migrate(_replan(schema, **NOT_IGNORED, secret={"audit_hide": False}))
            assert await introspect.trigger_args(conn, table, "arc_audit_audopt") == []
            await conn.execute(upd.format("secret = 'plain'"), row)
            only(await newest(), {"secret": "n4"}, {"secret": "plain"})

            # a soft delete (what the Admin and relay do: _state 99): ONE row, "deleted", no values — the row's
            # copy is in the Trash, this row has who (updated_by) and when. The DELETE that follows adds none.
            await migrate(schema)
            seen = len(await history())
            await conn.execute(upd.format("_state = 99, updated_by = 'dee'"), row)
            assert (await history())[seen:] == [({"event": "deleted"}, "dee")]
            assert await conn.fetchval(f'SELECT count(*) FROM "{table}" WHERE id = $1', row) == 0

            # put back from the Trash: the restore says so, and by whom; a brand-new row is still not recorded
            snapshot = await conn.fetchval('SELECT snapshot FROM _trash WHERE "table" = $1 ORDER BY deleted_at DESC LIMIT 1', table)
            async with conn.transaction():
                await conn.execute("SELECT set_config('arc.audit_event', 'restored', true), set_config('arc.audit_by', 'eve', true)")
                await conn.execute(f'INSERT INTO "{table}" SELECT * FROM jsonb_populate_record(null::"{table}", $1::jsonb)', snapshot)
            assert (await history())[seen + 1 :] == [({"event": "restored"}, "eve")]
            await conn.execute(f"INSERT INTO \"{table}\" (code, created_by, updated_by) VALUES ('w9', 'ann', 'ann')")
            assert len(await history()) == seen + 2  # the setting ended with that transaction

            # a hard delete (a "system": true table has no soft delete): "deleted" too, by whoever pgdb is told
            from pgdb import PgDbProvider

            await PgDbProvider._hard_delete(conn, f'DELETE FROM "{table}" WHERE id = $1', row, by="fay")
            assert (await history())[seen + 2 :] == [({"event": "deleted"}, "fay")]
            await conn.execute(f'DELETE FROM "{table}" WHERE code = \'w9\'')  # no one named: the row's own stamp
            assert (await history())[-1] == ({"event": "deleted"}, "ann")
        finally:
            for name in (table, audit):
                await conn.execute(f'DROP TABLE IF EXISTS "{name}" CASCADE')
            await conn.execute('DROP FUNCTION IF EXISTS "arc_audit_audopt"() CASCADE')
            await conn.close()

    asyncio.run(run())
