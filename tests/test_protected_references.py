"""A REFERENCE may not point at a table another plugin keeps for itself (authn's sessions and users, pgdb's own
tables, admin's, relay's, the audit trails) — in a schema or in a patch. A plugin may still reference its own."""

import json

import pytest

from pgdb import protected
from pgdb.migrate import MigrationError, resolve_ref_targets
from pgdb.model import SchemaError, load_patch_file, load_schema_file

NAME = {"id": "AA01", "name": "name", "type": "STRING", "length": 40, "required": True, "unique": True}


KEY = {"id": "AA00", "name": "id", "type": "UUID", "primary_key": True}


def _ref(target, **extra):
    return {"id": "BB01", "name": "owner", "type": "REFERENCE", "target": target, **extra}


def _schema(tmp_path, fields, *, plugin="shop", stem="Order", system=False):
    path = tmp_path / f"{stem}.json"
    path.write_text(json.dumps({"system": system, "fields": fields}))
    return load_schema_file(path, plugin=plugin)


def _patch(tmp_path, fields, *, plugin="shop", stem="Order"):
    path = tmp_path / f"{stem}.json"
    path.write_text(json.dumps({"fields": fields}))
    return load_patch_file(path, plugin=plugin)


# ------------------------------------------------------------------ the list


@pytest.mark.parametrize(
    ("table", "owner"),
    [
        ("_users", "authn"),
        ("_sessions", "authn"),
        ("_Roles", "authn"),
        (" _access_keys ", "authn"),
        ("_job_log", "relay"),
        ("_data_import_row", "admin"),
        ("_table_views", "admin"),
        ("_field_registry", "pgdb"),
        ("_trash", "pgdb"),
        ("_audit_authn", "pgdb"),
        ("_audit_any_plugin", "pgdb"),
    ],
)
def test_the_list_names_each_protected_table_and_its_owner(table, owner):
    assert protected.owner_of(table) == owner


@pytest.mark.parametrize("table", ["Order", "customer", "filerfile", "users", "audit_log", "", None])
def test_other_tables_are_not_protected(table):
    assert protected.owner_of(table) is None


def test_every_listed_name_is_a_system_table_name():
    assert all(name.startswith("_") for name in protected.PROTECTED_TABLES)


# ------------------------------------------------------------------ a schema


@pytest.mark.parametrize("target", ["_users", "_sessions", "_roles", "_access_keys", "_job_log", "_trash", "_audit_authn"])
def test_another_plugins_schema_cannot_reference_one(tmp_path, target):
    with pytest.raises(SchemaError, match=rf"field 'owner': a REFERENCE cannot point at '{target}'"):
        _schema(tmp_path, [NAME, _ref(target)])


def test_the_message_says_who_owns_it_and_what_to_do_instead(tmp_path):
    with pytest.raises(SchemaError) as e:
        _schema(tmp_path, [NAME, _ref("_users")])
    text = str(e.value)
    assert "authn keeps for itself" in text and "STRING" in text and "UUID" in text and "Order.json" in text


def test_the_owning_plugin_may_reference_its_own_table(tmp_path):
    schema = _schema(tmp_path, [KEY, {**_ref("_users"), "required": True}], plugin="authn", stem="_sessions", system=True)
    assert schema.fields[1].target == "_users"


def test_an_ordinary_table_can_still_be_referenced(tmp_path):
    assert _schema(tmp_path, [NAME, _ref("Customer")]).fields[1].target == "Customer"


def test_only_a_reference_is_checked(tmp_path):
    # a plain UUID or STRING field never points at anything, so it is the way to keep a user's id or email
    fields = [NAME, {"id": "BB01", "name": "owner_id", "type": "UUID"}, {"id": "BB02", "name": "owner_email", "type": "STRING", "length": 255}]
    assert len(_schema(tmp_path, fields).fields) == 3


# ------------------------------------------------------------------ a patch


def test_a_patch_cannot_add_one_either(tmp_path):
    with pytest.raises(SchemaError, match="a REFERENCE cannot point at '_users'"):
        _patch(tmp_path, [_ref("_users")])


def test_a_patch_from_the_owner_may(tmp_path):
    assert _patch(tmp_path, [_ref("_users")], plugin="authn", stem="_sessions").fields[0].target == "_users"


# ------------------------------------------------------------------ resolved across files


def _users_table(tmp_path):
    return _schema(tmp_path, [KEY], plugin="authn", stem="_users", system=True)


def test_the_owners_own_reference_resolves(tmp_path):
    sessions = _schema(tmp_path, [KEY, {**_ref("_users"), "name": "user"}], plugin="authn", stem="_sessions", system=True)
    assert resolve_ref_targets([_users_table(tmp_path), sessions]) == {"_users": "_users"}


def test_a_reference_that_got_past_loading_is_still_refused_when_the_files_are_resolved(tmp_path):
    """The loader checks the target as written; the resolver checks the table it resolves to. A file built in memory
    (or a spelling the loader does not recognise) therefore cannot reach a protected table either."""
    shop = _schema(tmp_path, [NAME, _ref("Placeholder")], stem="Forced")
    object.__setattr__(shop.fields[1], "target", "_users")
    with pytest.raises(MigrationError, match="a REFERENCE cannot point at '_users'"):
        resolve_ref_targets([_users_table(tmp_path), shop])


def test_a_plugin_that_does_not_own_it_is_refused_even_when_the_stem_is_the_same(tmp_path):
    shop_users = _schema(tmp_path, [KEY], plugin="shop", stem="_users", system=True)
    other = _schema(tmp_path, [NAME, _ref("Placeholder")], plugin="mail", stem="Note")
    object.__setattr__(other.fields[1], "target", "_users")
    # `_users` here is shop's own table, but the name is on the list and mail is not its owner: refused, never guessed
    with pytest.raises(MigrationError, match="authn keeps for itself"):
        resolve_ref_targets([shop_users, other])
