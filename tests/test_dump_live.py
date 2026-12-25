"""`arc pgdb backup` and `arc pgdb restore` with the real pg_dump and pg_restore, in a throw-away project (see arc.testing;
needs ARC_TEST_PG_DSN). The full backup, `arc backup`, is tested in the kernel's tests/test_backup_live.py."""

from pathlib import Path

import pytest
from arc.testing import live_project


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
    project.arc("pgdb", "restore", dump)
    assert sorted(set(before) ^ set(project.database_content())) == []


def test_a_dump_is_only_for_its_owner_to_read(project, tmp_path):
    project.arc("pgdb", "backup", "--out", str(tmp_path / "a.dump"))
    assert (tmp_path / "a.dump").stat().st_mode & 0o777 == 0o600


def test_a_file_that_is_not_a_dump_changes_nothing(project, tmp_path):
    (tmp_path / "a.dump").write_bytes(b"not a dump")
    before = project.database_content()
    project.arc("pgdb", "restore", str(tmp_path / "a.dump"), fails=True)
    assert project.database_content() == before


@pytest.mark.xfail(strict=True, reason="known bug: pg_restore -t leaves out the table's keys, indexes and triggers")
@pytest.mark.parametrize("scope", [["--table", "trialorder"], ["--plugin", "trial"]], ids=["one table", "one plugin"])
def test_part_of_a_whole_dump_comes_back_complete(project, tmp_path, scope):
    dump = str(tmp_path / "a.dump")
    before = project.database_content()
    project.arc("pgdb", "backup", "--out", dump)
    try:
        project.arc("pgdb", "restore", dump, *scope)
        assert sorted(set(before) ^ set(project.database_content())) == []
    finally:
        project.arc("pgdb", "restore", dump)
