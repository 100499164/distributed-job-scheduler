from pathlib import Path

import pytest

from tests.chaos.mutants import MUTANTS
from tests.chaos.plan import FAULTS, generate
from tests.chaos.runner import run

OUTPUT = Path("verification/chaos")

# What must give each mutant away. Any other complaint, such as too little activity, does not count.
EVIDENCE = {
    "accept_expired_results": ("active_pair", "internal error"),
    "ignore_cancellation": ("no_success_after_cancellation",),
    "count_results_twice": ("job_counters",),
    "forget_lost_workers": ("never finished",),
}


def test_plan_depends_only_on_its_seed():
    plan = generate(7)
    assert plan == generate(7)
    assert plan != generate(8)
    assert {fault["kind"] for fault in plan["faults"]} == set(FAULTS)


@pytest.mark.integration
@pytest.mark.e2e
@pytest.mark.fault
def test_guarantees_hold_under_random_faults():
    report = run(generate(42), OUTPUT / "42")
    assert report["ok"], report


@pytest.mark.mutants
@pytest.mark.parametrize("mutant", [mutant.__name__ for mutant in MUTANTS])
def test_broken_scheduler_is_detected(mutant):
    # The bug only shows when faults coincide with the right work, so one seed can miss it.
    problems = []
    for seed in range(1, 9):
        problems += run(generate(seed), OUTPUT / f"{mutant}-{seed}", mutant)["problems"]
        if any(evidence in problem for problem in problems for evidence in EVIDENCE[mutant]):
            return
    pytest.fail(f"{mutant} was not detected: {problems}")
