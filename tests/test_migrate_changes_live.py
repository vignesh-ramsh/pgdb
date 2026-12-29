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
