"""A schema or patch FILE that is deleted: the running process stops serving it. No database needed.

The admin deletes the file, tells this process to forget it (forget_schema_file) and every other process to read the
files again (the pgdb.schemas.reread event, handled by reconcile). Before this, the file went but each process kept
its copy, so the Data Browser still listed the table and still took new rows for it."""

import json
from types import SimpleNamespace

import pytest

import pgdb
from pgdb import fields, migrate
from pgdb.model import SchemaError, load_schemas_dir

NAME = {"id": "AA01", "name": "name", "type": "STRING", "length": 40, "required": True, "unique": True}


def _provider(tmp_path):
    (tmp_path / "schemas").mkdir()
    (tmp_path / "patches").mkdir()
    for stem in ("Alpha", "Beta"):
        (tmp_path / "schemas" / f"{stem}.json").write_text(json.dumps({"fields": [NAME]}))
    (tmp_path / "patches" / "Alpha.json").write_text(json.dumps({"fields": [{"id": "BB01", "name": "extra", "type": "STRING", "length": 10}]}))
    provider = pgdb.PgDbProvider(SimpleNamespace(current_plugin=lambda: "demo"), "postgresql://nobody@127.0.0.1:1/none")
    provider.register_model(tmp_path / "schemas")
    provider.register_patches(tmp_path / "patches")
    return provider


def test_a_forgotten_schema_file_stops_resolving_here_at_once(tmp_path):
    provider = _provider(tmp_path)
    assert provider.schema("alpha").table == "alpha"
    provider.forget_schema_file(tmp_path / "schemas" / "Alpha.json")
    assert {s.table for s in provider.schemas()} == {"beta"}
    with pytest.raises(SchemaError):
        provider.schema("alpha")  # what the Data Browser's reads and writes ask first


@pytest.mark.parametrize("name", ["gamma", "Gamma", "_alpha", "Älpha", "alpha;drop", "", None])
def test_an_unknown_table_is_refused_without_naming_the_others(tmp_path, name):
    with pytest.raises(SchemaError) as exc:
        _provider(tmp_path).schema(name)
    told = f'Unknown table "{name}".'
    assert str(exc.value) == told  # the log
    # what every web client is told, whoever they are
    assert (exc.value.http_status, exc.value.http_code, exc.value.public_message) == (400, "schema_error", told)


@pytest.mark.parametrize("name", ["alpha", "Alpha", "ALPHA", " Alpha ", "Alpha!"])
def test_a_table_is_found_however_its_name_is_written(tmp_path, name):
    provider = _provider(tmp_path)
    schema = provider.schema(name)
    assert schema.table == "alpha" and "extra" in schema.columns_by_name  # the patch's column too
    assert set(provider._schema_cache) == {"alpha"}  # remembered by its real name only


@pytest.mark.parametrize(
    ("written", "table"),
    [
        ("payments", "payments"), ("Payments", "payments"), ("PaymentEntry", "paymententry"), ("Payment Entry", "payment_entry"),
        ("payment-entry", "payment_entry"), ("a__b", "a__b"), ("_Users", "_users"), (" _users ", "_users"),
        # "_" is only ever kept, never added or dropped: these are not `_users`
        ("users", "users"), ("-users", "users"), ("!_users", "users"),
        # no table can be called this: left as it is, so it is refused by the name that was given
        ("2024 sales", "2024 sales"), ("Übersicht", "Übersicht"), ("", ""), ("___", "___"),
    ],
)  # fmt: skip
def test_the_rule_for_a_written_table_name(written, table):
    assert fields.to_table_name(written) == table
    assert fields.to_table_name(table) == table


def test_a_target_may_be_written_as_the_table_or_the_old_file_name(tmp_path):
    folder = tmp_path / "s"
    folder.mkdir()
    (folder / "pay_line.json").write_text(json.dumps({"child": True, "fields": [NAME]}))
    for stem, target in (("one", "pay_line"), ("two", "Pay Line")):
        link = {"id": "AA02", "name": "lines", "type": "TABLE", "target": target}
        ref = {"id": "AA03", "name": "other", "type": "REFERENCE", "target": "One", "target_field": "name"}
        (folder / f"{stem}.json").write_text(json.dumps({"fields": [NAME, link, ref]}))
    schemas = load_schemas_dir(folder, plugin="demo")
    assert migrate._resolve_child_parents(schemas) == {"pay_line": ["one", "two"]}
    targets = migrate.resolve_ref_targets(schemas)
    assert targets == {"pay_line": "pay_line", "one": "one"}
    assert {(k, v.table, v.column) for k, v in migrate.resolve_ref_columns(schemas, targets).items()} == {
        (("one", "other"), "one", "name"), (("two", "other"), "one", "name"),
    }


def test_a_forgotten_patch_file_stops_adding_its_columns(tmp_path):
    provider = _provider(tmp_path)
    assert [p.table for p in provider.patches()] == ["alpha"]
    provider.forget_schema_file(tmp_path / "patches" / "Alpha.json")
    assert provider.patches() == []
    assert [s.table for s in provider.schemas() if s.table == "alpha"] == ["alpha"]  # the table itself is untouched


async def test_another_process_reads_the_files_again_and_the_deleted_one_is_gone(tmp_path):
    provider = _provider(tmp_path)
    (tmp_path / "schemas" / "Alpha.json").unlink()
    (tmp_path / "patches" / "Alpha.json").unlink()
    await provider.reconcile()  # what the pgdb.schemas.reread broadcast makes every process do
    assert {s.table for s in provider.schemas()} == {"beta"}
    assert provider.patches() == []


def test_the_event_the_admin_broadcasts_is_the_one_pgdb_listens_for():
    import inspect

    assert pgdb.SCHEMAS_REREAD_EVENT == "pgdb.schemas.reread"
    assert "arc.events.on(SCHEMAS_REREAD_EVENT, provider.reconcile)" in inspect.getsource(pgdb.register)
