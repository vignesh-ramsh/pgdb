"""`arc pgdb trash recover` and `arc plugin disable --wipe` on a real database: each does all it says, or nothing and says why
(see arc.testing; needs ARC_TEST_PG_DSN)."""

import json
import subprocess
from pathlib import Path
from uuid import uuid4

import pytest
from arc.testing import arc_command, live_project

PLUGINS = Path(__file__).parents[2]


@pytest.fixture(scope="module")
def project(tmp_path_factory):
    with live_project(tmp_path_factory.mktemp("trash"), PLUGINS, ("pgdb", "redix"), migrate=False) as project:
        change_schema(project, "TrialOrder", lambda schema: schema.update(audit=True, index=[{"key": "idx_trial_customer", "fields": ["customer"]}]))
        yield project


@pytest.fixture(autouse=True)
def empty(project):
    project.sql("DROP TABLE IF EXISTS outsider")
    project.sql("TRUNCATE trialorder, trialnote, trialline, _trash, _audit_trial")


def change_schema(project, name, change):
    path = project.root / "plugins" / "trial" / "schemas" / f"{name}.json"
    schema = json.loads(path.read_text())
    change(schema)
    path.write_text(json.dumps(schema))
    project.arc("pgdb", "migrate", "--yes", "--allow-drops")


def add(project, *numbers, customer="ann"):
    for number in numbers:
        project.sql(f"INSERT INTO trialorder (number, customer) VALUES ('{number}', '{customer}')")


def delete(project, table, where="true"):
    project.sql(f"UPDATE {table} SET _state = 99, updated_by = 'bob' WHERE {where}")


def entries(project):
    return [str(id) for (id,) in project.sql("SELECT id FROM _trash WHERE restored_at IS NULL ORDER BY id")]


def orders(project):
    return project.sql("SELECT number, customer FROM trialorder ORDER BY number")


def refused(project, entry):
    """What it says, on one line. It has to leave the entry as it was."""
    before = project.sql("SELECT id, restored_at FROM _trash ORDER BY id")
    message = " ".join(project.arc("pgdb", "trash", "recover", entry, fails=True).split())
    assert project.sql("SELECT id, restored_at FROM _trash ORDER BY id") == before
    assert "Recovered" not in message
    return message


def test_a_deleted_row_comes_back_once_and_its_history_says_who(project):
    add(project, "A-1")
    delete(project, "trialorder")
    (entry,) = entries(project)
    assert "Recovered" in project.arc("pgdb", "trash", "recover", entry)
    assert orders(project) == [("A-1", "ann")] and entries(project) == []
    ((event, who),) = project.sql("SELECT changes->>'event', changed_by FROM _audit_trial WHERE changes->>'event' = 'restored'")
    assert event == "restored" and who.startswith("cli:")
    assert "already restored at" in refused(project, entry)
    assert orders(project) == [("A-1", "ann")]


@pytest.mark.parametrize(("entry", "says"), [("17", "is not the id of a _trash entry"), (str(uuid4()), "there is no _trash entry")])
def test_an_id_that_is_none_is_a_message(project, entry, says):
    assert says in refused(project, entry)


def test_a_row_whose_id_is_taken_is_not_reported_as_recovered(project):
    add(project, "A-1")
    ((id,),) = project.sql("SELECT id FROM trialorder")
    delete(project, "trialorder")
    project.sql(f"INSERT INTO trialorder (id, number) VALUES ('{id}', 'other')")
    (entry,) = entries(project)
    assert "already has a row with this id" in refused(project, entry)
    project.sql("DELETE FROM trialorder")
    project.arc("pgdb", "trash", "recover", entry)
    assert orders(project) == [("A-1", "ann")]


def test_a_value_that_another_row_took_meanwhile(project):
    add(project, "A-1")
    delete(project, "trialorder")
    add(project, "A-1", customer="new")
    message = refused(project, entries(project)[0])
    assert "another row of 'trialorder' has the same value" in message and "A-1" in message
    assert orders(project) == [("A-1", "new")]


def test_a_row_that_points_at_one_that_is_gone(project):
    project.sql("INSERT INTO trialnote (title) VALUES ('N')")
    project.sql("INSERT INTO trialline (note, item) SELECT id, 'x' FROM trialnote")
    delete(project, "trialline")
    delete(project, "trialnote")
    line, note = [project.sql(f"SELECT id FROM _trash WHERE \"table\" = '{table}'")[0][0] for table in ("trialline", "trialnote")]
    assert "points at a row that does not exist" in refused(project, str(line))
    project.arc("pgdb", "trash", "recover", str(note))
    project.arc("pgdb", "trash", "recover", str(line))
    assert project.sql("SELECT l.item, n.title FROM trialline l JOIN trialnote n ON l.note = n.id") == [("x", "N")]


def test_two_people_recovering_the_same_entry(project):
    add(project, "A-1")
    delete(project, "trialorder")
    command = [arc_command(), "pgdb", "trash", "recover", entries(project)[0]]
    both = [subprocess.Popen(command, cwd=project.root, env=project.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) for _ in range(2)]
    said = [process.communicate()[0].decode() for process in both]
    assert sorted(process.returncode for process in both) == [0, 1], said
    assert orders(project) == [("A-1", "ann")]


def test_the_values_of_a_dropped_column(project):
    add(project, "A-1", "A-2", "A-3")
    fields = {}

    def drop(schema):
        fields["customer"] = schema["fields"].pop()
        fields["index"] = schema.pop("index")

    def put_back(schema):
        schema["fields"].append(fields["customer"])
        schema["index"] = fields["index"]

    change_schema(project, "TrialOrder", drop)
    (entry,) = entries(project)
    try:
        assert "has no column 'customer'" in refused(project, entry)
    finally:
        change_schema(project, "TrialOrder", put_back)
    project.sql("DELETE FROM trialorder")
    assert "none of the 3 row(s) of 'trialorder' it belongs to exists any more" in refused(project, entry)
    ids = [id for (id,) in project.sql(f"SELECT jsonb_array_elements(snapshot)->>'_row_id' FROM _trash WHERE id = '{entry}'")]
    for number, id in enumerate(ids[:2], start=1):
        project.sql(f"INSERT INTO trialorder (id, number) VALUES ('{id}', 'A-{number}')")
    output = " ".join(project.arc("pgdb", "trash", "recover", entry).split())
    assert "'customer' of 2 of 3 rows. The other rows no longer exist." in output
    assert orders(project) == [("A-1", "ann"), ("A-2", "ann")] and entries(project) == []


def test_a_table_that_is_gone_is_a_message(project):
    snapshot = json.dumps({"id": str(uuid4())})
    project.sql(f"INSERT INTO _trash (\"table\", drop_type, snapshot) VALUES ('gone', 'Table', '{snapshot}')")
    assert "the table 'gone' does not exist" in refused(project, entries(project)[0])


def tables(project):
    return {
        name
        for (name,) in project.sql(
            "SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'trial%' OR table_name = '_audit_trial'"
        )
    }


def written_down(project):
    return [
        project.sql(f"SELECT count(*) FROM {name} WHERE \"table\" LIKE 'trial%'")[0][0]
        for name in ("_field_registry", "_unique_together", "_index_registry", "_patch_history")
    ]


ALL = {"trialorder", "trialnote", "trialline", "_audit_trial"}


# Last: it disables the plugin the others use.
def test_a_wipe_drops_everything_or_nothing(project):
    add(project, "A-1")
    # the last table to go is the one that something else still points at
    project.sql("CREATE TABLE outsider (note uuid REFERENCES trialnote (id))")
    before = written_down(project)
    assert before[0] > 0 and before[2] > 0
    message = " ".join(project.arc("plugin", "disable", "trial", "--wipe", "--yes", fails=True).split())
    assert "still references one of them" in message and "outsider" in message and "Nothing was dropped" in message
    assert tables(project) == ALL and orders(project) == [("A-1", "ann")] and written_down(project) == before
    assert "enabled = false" not in (project.root / ".arc" / "plugins.lock").read_text()

    project.arc("plugin", "disable", "trial", "--wipe", "--yes", "--force")
    assert tables(project) == set() and written_down(project) == [0, 0, 0, 0]
    assert project.sql("SELECT count(*) FROM outsider") == [(0,)]  # it lost the link, not itself
    assert project.sql("SELECT count(*) FROM pg_proc WHERE proname = 'arc_audit_trial'") == [(0,)]
    assert "enabled = false" in (project.root / ".arc" / "plugins.lock").read_text()

    project.arc("plugin", "enable", "trial")  # and it can start afresh
    project.arc("pgdb", "migrate", "--yes")
    assert tables(project) == ALL and orders(project) == [] and written_down(project)[:3] == before[:3]
