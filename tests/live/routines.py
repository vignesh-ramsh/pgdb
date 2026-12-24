"""`arc pgdb routines`: a routine is saved whole, with the record that it ran, or it is still to be run."""

import os
from pathlib import Path

import arc
from arc.testing import orders, run_arc, run_checks

ROUTINE = """from trial.jobs import add, refused


async def run():
    await add("R-a")
    {middle}
    await add("R-b")
"""


async def main(check):
    file = Path(os.environ["ARC_PROJECT_ROOT"]) / "plugins" / "trial" / "routines" / "live_routine.py"

    async def state():
        recorded = await arc.pgdb.fetch_val("SELECT count(*) FROM _routines_history WHERE name LIKE 'live_routine%'")
        return await orders("R"), recorded

    file.write_text(ROUTINE.format(middle="await refused()"))
    code, out = await run_arc("pgdb", "routines", "--yes")
    got = await state()
    check("fails half-way: nothing saved, still to be run", got == ([], 0) and code != 0, (got, code, out))

    file.write_text(ROUTINE.format(middle="pass"))
    code, out = await run_arc("pgdb", "routines", "--yes")
    got = await state()
    check("corrected: runs, and is recorded", got == (["a", "b"], 1) and code == 0, (got, code, out))


run_checks(main)
