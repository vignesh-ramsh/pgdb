"""`arc pgdb` from the command line: a table is renamed with "y", and a longer field takes the column that refers to it
along (see arc.testing; needs ARC_TEST_PG_DSN)."""

import json
import subprocess
from pathlib import Path

import pytest
from arc.testing import arc_command, live_project


@pytest.fixture(scope="module")
def project(tmp_path_factory):
    with live_project(tmp_path_factory.mktemp("changes"), Path(__file__).parents[2], ("pgdb", "redix")) as project:
        yield project


def schema_file(project, name):
    return project.root / "plugins" / "trial" / "schemas" / f"{name}.json"


def test_a_row_deleted_before_a_rename_can_be_recovered(project):
    project.sql("INSERT INTO trialorder (number, customer) VALUES ('1', 'ann')")
    project.sql("UPDATE trialorder SET _state = 99, updated_by = 'bob'")
    schema_file(project, "TrialOrder").rename(schema_file(project, "TrialSale"))
    asked = subprocess.run(
        [arc_command(), "pgdb", "migrate"], cwd=project.root, env=project.env, input="y\ny\n", capture_output=True, text=True
    )
    assert asked.returncode == 0 and "Rename 'trialorder' to 'trialsale'" in " ".join(asked.stdout.split()), asked.stdout + asked.stderr
    [(entry,)] = project.sql("SELECT id FROM _trash")
    project.arc("pgdb", "trash", "recover", str(entry))
    assert project.sql("SELECT number, customer FROM trialsale") == [("1", "ann")]


def test_a_longer_field_and_the_column_that_refers_to_it(project):
    path = schema_file(project, "TrialNote")
    schema = json.loads(path.read_text())
    [title] = [f for f in schema["fields"] if f["name"] == "title"]
    title["length"] = 250
    path.write_text(json.dumps(schema))
    assert "note_title" in project.arc("pgdb", "plan")
    project.arc("pgdb", "migrate", "--yes")
    length = "SELECT character_maximum_length FROM information_schema.columns WHERE column_name IN ('title', 'note_title')"
    assert project.sql(length) == [(250,), (250,)]
    assert "No schema changes" in project.arc("pgdb", "plan")


def migrate(project, *options, answers=""):
    done = subprocess.run(
        [arc_command(), "pgdb", "migrate", *options], cwd=project.root, env=project.env, input=answers, capture_output=True, text=True
    )
    return done.returncode, " ".join((done.stdout + done.stderr).split())


def test_a_rename_that_other_rows_depend_on(project):
    """trialline refers to trialnote, by its title."""
    project.sql("INSERT INTO trialnote (title) VALUES ('a')")
    project.sql("INSERT INTO trialline (item, note_title) VALUES ('x', 'a')")
    schema_file(project, "TrialNote").rename(schema_file(project, "TrialMemo"))
    path = schema_file(project, "TrialLine")
    path.write_text(path.read_text().replace('"TrialNote"', '"TrialMemo"').replace('"trialnote"', '"trialmemo"'))
    assert "needs a rename" in project.arc("pgdb", "plan")
    for options, answers in ((["--yes"], ""), ([], "n\n")):
        code, output = migrate(project, *options, answers=answers)
        assert code == 1 and "accept the rename" in output and "Traceback" not in output, output
    code, output = migrate(project, answers="y\ny\n")
    assert code == 0, output
    assert project.sql("SELECT l.item FROM trialline l JOIN trialmemo m ON m.title = l.note_title") == [("x",)]


def test_a_field_that_becomes_required_too_early(project):
    path = schema_file(project, "TrialLine")
    schema = json.loads(path.read_text())
    schema["fields"].append({"id": "ZZ01", "name": "colour", "type": "STRING"})
    path.write_text(json.dumps(schema))
    project.arc("pgdb", "migrate", "--yes")
    schema["fields"][-1]["required"] = True
    path.write_text(json.dumps(schema))
    code, output = migrate(project, "--yes")
    assert code == 1 and "cannot become required" in output and "Traceback" not in output, output
    project.sql("UPDATE trialline SET colour = 'red'")
    project.arc("pgdb", "migrate", "--yes")


def test_check_finds_a_patch_on_the_plugins_own_table(project):
    patches = project.root / "plugins" / "trial" / "patches"
    patches.mkdir(exist_ok=True)
    (patches / "TrialSale.json").write_text(json.dumps({"extends": "TrialSale", "fields": [{"id": "ZZ02", "name": "size", "type": "INT"}]}))
    try:
        output = " ".join(project.arc("pgdb", "check", fails=True).split())
        assert "TrialSale" in output and "own" in output, output
    finally:
        (patches / "TrialSale.json").unlink()
    project.arc("pgdb", "check")


def test_migrate_is_listed_once(project):
    listed = [line for line in project.arc("pgdb", "--help").splitlines() if "migrate" in line.split()[:3]]
    assert len(listed) == 1 and "migrate-" not in project.arc("pgdb", "--help"), listed
