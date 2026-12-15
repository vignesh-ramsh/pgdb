"""A child table is made of `parent` and the usual system columns: no `idx` position column. Rows are listed newest
first by id; a table that needs an order declares its own field."""

import json

from pgdb import ddl
from pgdb.model import load_schema_file


def _child(tmp_path):
    path = tmp_path / "Line.json"
    path.write_text(json.dumps({"child": True, "fields": [{"id": "AA01", "name": "note", "type": "TEXT"}]}))
    return load_schema_file(path, plugin="demo")


def test_a_child_table_gets_parent_but_no_idx(tmp_path):
    names = [f.name for f in _child(tmp_path).system_fields]
    assert "parent" in names
    assert "idx" not in names


def test_the_create_statement_has_no_idx_column(tmp_path):
    sql = " ".join(ddl.create_table_sql(_child(tmp_path), parent_tables=["order"]))
    assert 'CREATE TABLE' in sql and '"parent" UUID' in sql
    assert '"idx"' not in sql
