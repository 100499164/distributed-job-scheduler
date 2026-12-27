import json

import pytest

from tests.chaos import runner
from tests.chaos.plan import generate
from tests.chaos.runner import Run

DONE = {"jobs": {}, "tasks": {}, "attempts": {}, "workers": [], "schedulers_ready": [True]}


@pytest.fixture
def chaos_run(tmp_path, monkeypatch):
    monkeypatch.setattr(runner, "SETTLE_SECONDS", 1.5)
    run = Run(generate(1), tmp_path)
    run.started = 0
    return run


def failing(times):
    answers = iter([ConnectionError("503")] * times)

    def collect():
        for error in answers:
            raise error
        return dict(DONE)

    return collect


def test_settling_survives_transient_errors(chaos_run):
    chaos_run.collect = failing(2)
    assert chaos_run.settle()["jobs"] == {}
    assert chaos_run.problems == []


def test_an_api_that_never_recovers_is_a_violation(chaos_run):
    chaos_run.collect = failing(1000)
    assert chaos_run.settle() is None
    assert "final state could not be read" in chaos_run.problems[0]


def test_a_crashed_run_leaves_its_history_and_a_failed_report(chaos_run, tmp_path):
    def crash():
        chaos_run.history.append({"op": "read"})
        raise RuntimeError("boom")

    chaos_run.run_cluster = crash
    with pytest.raises(RuntimeError):
        chaos_run.execute()

    assert json.loads((tmp_path / "history.jsonl").read_text()) == {"op": "read"}
    report = json.loads((tmp_path / "report.json").read_text())
    assert not report["ok"]
    assert "boom" in report["problems"][0]
