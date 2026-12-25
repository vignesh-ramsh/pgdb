"""Which pg_dump / pg_restore is used when several versions are installed."""

import pytest
from pgdb import dump


@pytest.fixture
def installed(tmp_path, monkeypatch):
    def install(on_path=(), beside=()):
        for place, versions in (("path", on_path), ("beside", beside)):
            for version in versions:
                tool = tmp_path / place / str(version) / "bin" / "pg_dump"
                tool.parent.mkdir(parents=True)
                tool.write_text(f"#!/bin/sh\necho 'pg_dump (PostgreSQL) {version}.4 (Somebody)'\n")
                tool.chmod(0o755)
        monkeypatch.setenv("PATH", ":".join(f"{tmp_path}/path/{version}/bin" for version in on_path) + ":/bin")
        monkeypatch.setattr(dump, "_TOOL_FOLDERS", (f"{tmp_path}/beside/*/bin",))

    return install


@pytest.mark.parametrize(
    ("on_path", "beside", "server", "chosen"),
    [
        ([16], [16, 18], 18, "beside/18"),  # the first on PATH refuses a newer server
        ([18], [18], 18, "path/18"),
        ([18], [16, 17], 17, "beside/17"),  # a newer tool may write what an older server cannot read
        ([16], [18, 19], 17, "beside/18"),
        ([15], [16], 18, "beside/16"),  # it says itself that it is too old
        ([16], [18], None, "beside/18"),
    ],
)
def test_the_tool_that_fits_the_server(installed, on_path, beside, server, chosen):
    installed(on_path, beside)
    assert f"/{chosen}/bin/pg_dump" in dump.client_tool("pg_dump", server)


def test_no_tool_at_all(installed):
    installed()
    with pytest.raises(dump.DumpError, match="`pg_dump` not found - install"):
        dump.client_tool("pg_dump", 18)
    with pytest.raises(dump.DumpError, match="`pg_dump` not found - install"):
        dump.require_tools("pg_dump")
