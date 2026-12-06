"""Isolated sweep tests: a fake runner writes the REAL event schema, no SimPy required.

Run explicitly: uv run pytest -q experiments/test_attack_sweep.py
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

import pytest
from attack_sweep import (
    SweepConfig,
    _configuration,
    _load_templates,
    percentages,
    run_sweep,
    summarize,
)

from orchflow.core.events import (
    AttackerAssigned,
    AttackPerformed,
    RebindEnded,
    RebindStarted,
    RunEnded,
    RunStarted,
    TaskInstanceEnded,
    TaskInstanceStarted,
    write_events,
)
from orchflow.core.spec import ExperimentSpec, load_yaml


def _config(tmp_path: Path, **overrides) -> SweepConfig:
    default = dict(attacks=("consistent", "intermittent"), workflows=("plume",),
                   fractions_pct=(0.0, 20.0), seeds=(0, 1), duration_s=120.0,
                   output=tmp_path / "sweep", attacker_params={}, make_plots=False)
    return SweepConfig(**{**default, **overrides})


def _fake_runner(experiment: ExperimentSpec, seed: int, run_dir: Path) -> Path:
    """Change miss/delay/rebind by fraction; validate normal event-based metrics."""
    adversary = experiment.adversary
    fraction = adversary.params["fraction"] if adversary is not None else 0.0
    late = float(1 + fraction * 20 + seed)
    path = run_dir / "events.jsonl"
    events = [RunStarted(t=0, node="coord", run_id=f"r-{seed}",
                         experiment=experiment.name, runtime="sim",
                         orchestration=experiment.orchestration.name,
                         seed=seed, duration_s=experiment.duration_s)]
    if adversary is not None:
        events += [AttackerAssigned(t=0, node="dev-1", device_id="dev-1",
                                    attacker="dev-1", attack=adversary.name),
                   AttackPerformed(t=2, node="dev-1", device_id="dev-1",
                                   action="drop", task_id="1", instance=1)]
    events += [
        TaskInstanceStarted(t=1, node="coord", task_id="1", instance=1, deadline_at=10),
        TaskInstanceEnded(t=10 + late, node="coord", task_id="1", instance=1, ok=True),
        RebindStarted(t=4, node="coord", rebind_id="re-1", task_id="1",
                      service_name="plume_service", failed_device_id="dev-1"),
        RebindEnded(t=7, node="coord", rebind_id="re-1", new_device_id="dev-2", ok=True),
        RunEnded(t=experiment.duration_s, node="coord", run_id=f"r-{seed}"),
    ]
    write_events(path, events)
    return path


def test_percentages_are_percent_not_fractions():
    assert percentages("50,0,20") == (0.0, 20.0, 50.0)
    with pytest.raises(argparse.ArgumentTypeError):
        percentages("-1,10")
    with pytest.raises(argparse.ArgumentTypeError):
        percentages("0,0")


def test_zero_percent_has_no_adversary_and_twenty_percent_is_validated(tmp_path):
    config = _config(tmp_path)
    template = _load_templates(config)["plume", "gom"]
    baseline = _configuration(template, workflow="plume", attack="consistent",
                              mode="gom", percent=0, config=config)
    attacked = _configuration(template, workflow="plume", attack="consistent",
                              mode="gom", percent=20, config=config)
    assert baseline.adversary is None
    assert attacked.adversary is not None
    assert attacked.adversary.params["fraction"] == pytest.approx(0.2)
    assert attacked.adversary.params["services"] == ["plume_service"]
    shorthand = _configuration(template, workflow="plume", attack="drop", mode="gom",
                               percent=20, config=config)
    assert shorthand.adversary.name == "consistent"
    assert shorthand.adversary.params["actions"] == ["drop"]
    falsification = _configuration(template, workflow="plume", attack="falsify", mode="gom",
                                   percent=20, config=config)
    assert falsification.adversary.name == "consistent"
    assert falsification.adversary.params["actions"] == ["falsify"]


def test_full_sweep_with_fake_runner_and_resume(tmp_path):
    config = _config(tmp_path)
    called = []

    def fake(exp, seed, run_dir):
        called.append((exp.name, seed))
        return _fake_runner(exp, seed, run_dir)

    output = run_sweep(config, simulate=fake)
    assert len(called) == 12  # 2 modes x 2 seeds x (1 shared zero + 2 attacks at 20%)
    with (output / "per_seed.csv").open(newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 16  # 2 modes x 2 attacks x 2 percentages x 2 seeds
    zero_rows = [r for r in rows if float(r["fraction_pct"]) == 0]
    assert len(zero_rows) == 8
    assert all(int(r["physical_attackers"]) == 0 for r in zero_rows)
    attacked = [r for r in rows if float(r["fraction_pct"]) == 20]
    assert all(int(r["physical_attackers"]) == 1 for r in attacked)
    assert all(int(r["malicious_actions"]) == 1 for r in attacked)
    assert not list((output / "runs").rglob("events.jsonl"))
    assert (output / "summary.csv").exists()
    config_yaml = output / "configs" / "plume" / "gom" / "consistent" / "20pct.yaml"
    assert load_yaml(config_yaml, ExperimentSpec).adversary.params["fraction"] == 0.2
    base_yaml = output / "configs" / "plume" / "gom" / "consistent" / "0pct.yaml"
    assert load_yaml(base_yaml, ExperimentSpec).adversary is None

    again = _config(tmp_path, resume=True)
    run_sweep(again, simulate=fake)
    assert len(called) == 12  # no reruns on resume
    with pytest.raises(FileExistsError):
        run_sweep(config, simulate=fake)
    with pytest.raises(ValueError):
        run_sweep(_config(tmp_path, resume=True, duration_s=60), simulate=fake)


def test_summarize_confidence_intervals_are_across_seeds():
    rows = []
    for seed, pct in enumerate((10, 20, 30)):
        rows.append({"workflow": "plume", "attack": "consistent", "orchestration": "gom",
                     "fraction_pct": 10, "seed": seed,
                     "missed_deadline_pct": pct, "physical_attackers": 5,
                     "attacking_identities": 5, "malicious_actions": seed + 1})
    result = summarize(rows)
    missed = next(r for r in result if r["metric"] == "missed_deadline_pct")
    assert missed["mean"] == 20
    assert missed["n"] == 3
    assert missed["lower_95"] < 20 < missed["upper_95"]


def test_plot_from_fake_data(tmp_path):
    pytest.importorskip("matplotlib")
    config = _config(tmp_path, make_plots=True)
    out = run_sweep(config, simulate=_fake_runner)
    pngs = list((out / "plots").rglob("*.png"))
    assert len(pngs) == 8
    assert all(p.stat().st_size > 1000 for p in pngs)
