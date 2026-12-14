"""A normal table is not required to declare a unique field: every row has its own generated `id`. A unique field,
or a `unique_together` group, is still allowed, and a REFERENCE's `target_field` still has to be unique."""

import json

from pgdb.model import load_schema_file


def _load(tmp_path, fields, stem="Note", **extra):
    path = tmp_path / f"{stem}.json"
    path.write_text(json.dumps({"fields": fields, **extra}))
    return load_schema_file(path, plugin="demo")


def test_a_normal_table_with_no_unique_field_loads(tmp_path):
    schema = _load(tmp_path, [{"id": "AA01", "name": "body", "type": "TEXT"}, {"id": "AA02", "name": "amount", "type": "DECIMAL", "precision": 12, "scale": 2}])
    assert not any(f.unique for f in schema.fields)
    assert [f.name for f in schema.system_fields][:1] == ["id"]  # still identified by the generated id


def test_a_unique_field_and_a_unique_together_group_are_still_allowed(tmp_path):
    fields = [{"id": "AA01", "name": "code", "type": "STRING", "length": 10, "unique": True}, {"id": "AA02", "name": "a", "type": "INT"}, {"id": "AA03", "name": "b", "type": "INT"}]
    assert any(f.unique for f in _load(tmp_path, fields).fields)
    grouped = _load(tmp_path, fields[1:], stem="Pair", unique_together=[{"key": "ab", "fields": ["a", "b"]}])
    assert grouped.unique_together
