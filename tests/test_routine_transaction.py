"""A routine and the record that it ran are saved by one transaction when relay is there; without relay, as before."""

import types

import pytest

import arc
from pgdb import routines


class Conn:
    def __init__(self):
        self.recorded = []

    async def execute(self, sql, *args):
        self.recorded.append(args[1])


class Relay:
    def __init__(self):
        self.log = []

    async def run_in_transaction(self, call):
        try:
            result = await call()
        except BaseException:
            self.log.append("undone")
            raise
        self.log.append("saved")
        return result

    async def sql(self, statement, *args):
        assert statement.startswith("INSERT INTO _routines_history")
        self.log.append(f"recorded {args[1]}")


def _routine(name):
    return types.SimpleNamespace(plugin="p", name=name, checksum="c")


@pytest.fixture
def body(monkeypatch):
    async def run():
        if body.fails:
            raise ValueError("half-way")

    body = types.SimpleNamespace(fails=False)
    monkeypatch.setattr(routines, "_load_run", lambda routine: run)
    return body


async def test_with_relay(monkeypatch, body):
    relay, conn = Relay(), Conn()
    monkeypatch.setattr(arc, "relay", relay, raising=False)
    assert len(await routines.run_pending(conn, [_routine("one")])) == 1
    body.fails = True
    with pytest.raises(routines.RoutineFailed):
        await routines.run_pending(conn, [_routine("two"), _routine("three")])
    assert relay.log == ["recorded one", "saved", "undone"]
    assert conn.recorded == []


async def test_without_relay(monkeypatch, body):
    conn = Conn()
    monkeypatch.setattr(arc, "relay", None, raising=False)
    await routines.run_pending(conn, [_routine("one")])
    assert conn.recorded == ["one"]
