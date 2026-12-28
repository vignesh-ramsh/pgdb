"""A schema or patch FILE that is deleted: the running process stops serving it. No database needed.

The admin deletes the file, tells this process to forget it (forget_schema_file) and every other process to read the
files again (the pgdb.schemas.reread event, handled by reconcile). Before this, the file went but each process kept
its copy, so the Data Browser still listed the table and still took new rows for it."""

import json
from types import SimpleNamespace

import pytest

import pgdb
from pgdb.model import SchemaError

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


@pytest.mark.parametrize(("name", "message"), [("gamma", "Unknown table 'gamma'."), ("Alpha", "Unknown table 'Alpha'. Table names are lower-case.")])
def test_an_unknown_table_is_refused_without_naming_the_others(tmp_path, name, message):
    with pytest.raises(SchemaError) as exc:
        _provider(tmp_path).schema(name)
    assert str(exc.value) == message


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
