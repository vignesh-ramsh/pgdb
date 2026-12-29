"""`arc pgdb backup` and `arc pgdb restore` with the real pg_dump and pg_restore, in a throw-away project (see arc.testing;
needs ARC_TEST_PG_DSN). The full backup, `arc backup`, is tested in the kernel's tests/test_backup_live.py."""

import subprocess
from pathlib import Path

import pytest
from arc.testing import arc_command, live_project


@pytest.fixture(scope="module")
def project(tmp_path_factory):
    with live_project(tmp_path_factory.mktemp("live"), Path(__file__).parents[2]) as project:
        project.use_pg_tools()
        project.sql("INSERT INTO trialorder (number, customer) SELECT 'order' || i, 'c' FROM generate_series(1, 50) i")
        project.sql("INSERT INTO trialnote (title) VALUES ('a note')")
        yield project


def damage(project):
    project.sql("UPDATE trialorder SET customer = 'overwritten' WHERE number = 'order1'")
    project.sql("DELETE FROM trialorder WHERE number = 'order2'")
    project.sql("ALTER TABLE trialorder DROP CONSTRAINT trialorder_number_key")
    project.sql("DROP TRIGGER arc_soft_delete_to_trash ON trialorder")
    project.sql("DELETE FROM _trash")


@pytest.mark.parametrize("scope", [[], ["--table", "trialorder"], ["--plugin", "trial"]], ids=["everything", "one table", "one plugin"])
def test_a_dump_puts_back_what_it_holds(project, tmp_path, scope):
    dump = str(tmp_path / "a.dump")
    before = project.database_content()
    project.arc("pgdb", "backup", "--out", dump, *scope)
    damage(project)
    assert project.database_content() != before
    project.arc("pgdb", "restore", "--yes", dump)
    assert sorted(set(before) ^ set(project.database_content())) == []


def test_a_dump_is_only_for_its_owner_to_read(project, tmp_path):
    project.arc("pgdb", "backup", "--out", str(tmp_path / "a.dump"))
    assert (tmp_path / "a.dump").stat().st_mode & 0o777 == 0o600


def test_a_file_that_is_not_a_dump_changes_nothing(project, tmp_path):
    (tmp_path / "a.dump").write_bytes(b"not a dump")
    before = project.database_content()
    project.arc("pgdb", "restore", "--yes", str(tmp_path / "a.dump"), fails=True)
    assert project.database_content() == before


@pytest.mark.parametrize("scope", [["--table", "trialorder"], ["--plugin", "trial"]], ids=["one table", "one plugin"])
def test_part_of_a_whole_dump_comes_back_complete(project, tmp_path, scope):
    dump = str(tmp_path / "a.dump")
    before = project.database_content()
    project.arc("pgdb", "backup", "--out", dump)
    damage(project)
    project.sql("INSERT INTO _trash (\"table\", drop_type, snapshot) VALUES ('kept', 'Row', '{}')")
    project.arc("pgdb", "restore", "--yes", dump, *scope)
    left = set(before) ^ set(project.database_content())
    assert len(left) == 1 and "kept" in left.pop()  # the rest of the database is not touched
    project.sql("DELETE FROM _trash")


@pytest.mark.parametrize(
    ("options", "reason"),
    [
        (["--table", "trialnote"], "links to a table that is"),  # trialline does
        (["--table", "nothing"], "does not hold nothing"),
        (["--plugin", "nothing"], "No schemas registered"),
    ],
    ids=["another table links to it", "no such table", "no such plugin"],
)
def test_a_refused_restore_changes_nothing(project, tmp_path, options, reason):
    dump = str(tmp_path / "a.dump")
    project.arc("pgdb", "backup", "--out", dump)
    project.sql("UPDATE trialorder SET customer = 'later' WHERE number = 'order3'")
    before = project.database_content()
    output = project.arc("pgdb", "restore", "--yes", dump, *options, fails=True)
    assert reason in " ".join(output.split()), output
    assert project.database_content() == before


def test_an_extension_is_left_alone(project, tmp_path):
    """It often belongs to an administrator, and then dropping it fails."""
    dump = str(tmp_path / "a.dump")
    project.sql("CREATE EXTENSION IF NOT EXISTS pgcrypto")
    project.arc("pgdb", "backup", "--out", dump)
    before = project.sql("SELECT oid FROM pg_extension WHERE extname = 'pgcrypto'")
    project.arc("pgdb", "restore", "--yes", dump)
    assert project.sql("SELECT oid FROM pg_extension WHERE extname = 'pgcrypto'") == before


def test_tools_that_are_too_old_come_first_on_the_path(project, tmp_path):
    for name in ("pg_dump", "pg_restore"):
        (tmp_path / name).write_text(f"#!/bin/sh\necho '{name} (PostgreSQL) 9.6.1'\n[ \"$1\" = --version ]\n")
        (tmp_path / name).chmod(0o755)
    path = {"PATH": f"{tmp_path}:{project.env['PATH']}"}
    project.arc("pgdb", "backup", "--out", str(tmp_path / "a.dump"), **path)
    project.arc("pgdb", "restore", "--yes", str(tmp_path / "a.dump"), **path)


def test_a_failed_backup_leaves_no_file(project, tmp_path):
    project.arc("pgdb", "backup", "--table", "nothing", "--out", str(tmp_path / "a.dump"), fails=True)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(("answer", "code"), [("", 1), ("n\n", 1), ("y\n", 0)], ids=["no answer", "no", "yes"])
def test_a_restore_asks_first(project, tmp_path, answer, code):
    dump = str(tmp_path / "a.dump")
    project.sql("UPDATE trialorder SET customer = 'before' WHERE number = 'order4'")
    project.arc("pgdb", "backup", "--out", dump)
    project.sql("UPDATE trialorder SET customer = 'since then' WHERE number = 'order4'")
    asked = subprocess.run(
        [arc_command(), "pgdb", "restore", dump], cwd=project.root, env=project.env, input=answer, capture_output=True, text=True
    )
    assert asked.returncode == code and "EVERY table" in asked.stdout, asked.stdout + asked.stderr
    kept = project.sql("SELECT customer FROM trialorder WHERE number = 'order4'") == [("since then",)]
    assert kept == (code == 1)
