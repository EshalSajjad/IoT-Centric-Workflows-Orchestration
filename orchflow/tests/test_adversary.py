"""Attackers (adversary/): selection, lies in the registry, behaviours, and both runtimes."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from orchflow.adversary import attach
from orchflow.adversary.base import Always, Sometimes, UnderThreshold, _TruthRegistry
from orchflow.core.events import (
    AttackerAssigned,
    AttackPerformed,
    DeviceJoined,
    DeviceLeft,
    RebindStarted,
    read_events,
)
from orchflow.core.plugins import available, create
from orchflow.core.registry import build_registry
from orchflow.core.spec import ExperimentSpec, PluginRef, TestbedSpec, WorkflowSpec, load_yaml
from orchflow.core.testing import tiny_experiment, tiny_registry, tiny_workflow
from orchflow.metrics.compute import compute_metrics
from orchflow.runtime.live import LiveAgent, LocalBroker, merge_events
from orchflow.runtime.live.agent import select_nodes
from orchflow.runtime.sim.env import run_simulation

ROOT = Path(__file__).resolve().parents[1]
BASE = load_yaml(ROOT / "experiments" / "table1" / "plume_gom_exponential.yaml", ExperimentSpec)
WF = load_yaml(BASE.workflow, WorkflowSpec)
TB = load_yaml(BASE.testbed, TestbedSpec)


def exp(adversary: dict[str, Any] | None, duration_s: float = 1800) -> ExperimentSpec:
    return BASE.model_copy(update={"duration_s": duration_s,
                                   "adversary": PluginRef(**adversary) if adversary else None})


def run(adversary: dict[str, Any] | None, seed: int = 0, duration_s: float = 1800):  # type: ignore[no-untyped-def]
    e = exp(adversary, duration_s)
    events = run_simulation(e, WF, build_registry(TB, WF), seed=seed).events
    return events, compute_metrics(events, e.measured_tasks)


# the device running the deployed service (the nearest devices are fixed sensors)
NEAR = {"count": 1, "placement": "near_task", "services": ["plume_service"]}


# ------------------------------------------------------------------ config and plug-ins


def test_yaml_field_and_plugins() -> None:
    assert set(available("adversary")) == {"consistent", "intermittent", "strategic", "sybil",
                                           "whitewash"}
    data = BASE.model_dump(mode="json")
    data["adversary"] = {"name": "intermittent", "params": {"fraction": 0.2}}
    assert ExperimentSpec.model_validate(data).adversary == PluginRef(
        name="intermittent", params={"fraction": 0.2})
    assert attach(BASE, WF, build_registry(TB, WF), 0) is None  # no adversary: nothing changes
    with pytest.raises(ValueError):
        create("adversary", PluginRef(name="consistent", params={"behaviour": "strategic"}))
    with pytest.raises(ValueError):
        create("adversary", PluginRef(name="consistent", params={"actions": ["lie"]}))
    with pytest.raises(ValueError):
        create("adversary", PluginRef(name="consistent", params={"count": 1, "fraction": 0.1}))


# ------------------------------------------------------------------ strategies


def test_strategies() -> None:
    rng = np.random.default_rng(0)
    assert all(Always().attack_now(rng) for _ in range(5))
    assert not any(Sometimes(0.0).attack_now(rng) for _ in range(50))
    s = UnderThreshold(warmup=3, max_rate=0.2, window=10)
    drops = [s.attack_now(rng) for _ in range(103)]
    assert drops[:3] == [False] * 3  # honest warm-up
    for i in range(3, 103 - 10):
        assert sum(drops[i:i + 10]) <= 2  # never above the threshold in any window...
    assert sum(drops[3:]) == 20  # ...but uses all of it


# ------------------------------------------------------------------ who attacks, what they claim


def test_choose_attackers() -> None:
    reg = build_registry(TB, WF)
    near = attach(exp({"name": "consistent", "params": NEAR}), WF, reg, 0)
    assert near is not None
    target = WF.tasks[0].location
    serving = [d for d in reg.devices()
               if any(s.name == "plume_service" for s in reg.services_of(d.id))]
    nearest = min(serving, key=lambda d: (d.location.distance_m(target), d.id))
    assert near.attackers() == [nearest.id]  # nearest among devices offering the service
    a = attach(exp({"name": "consistent", "params": {"fraction": 0.1}}), WF, reg, 0)
    b = attach(exp({"name": "consistent", "params": {"fraction": 0.1}}), WF, reg, 0)
    c = attach(exp({"name": "consistent", "params": {"fraction": 0.1}}), WF, reg, 1)
    assert a is not None and b is not None and c is not None
    assert len(a.attackers()) == round(0.1 * len(reg.devices()))
    assert a.attackers() == b.attackers() != c.attackers()  # seeded per run


def test_falsified_metrics() -> None:
    reg = build_registry(TB, WF)
    attack = attach(exp({"name": "consistent", "params": {**NEAR, "actions": ["falsify"]}}),
                    WF, reg, 0)
    assert attack is not None
    dev = attack.attackers()[0]
    honest = {s.name: s.execution_time_s for s in reg.services_of(dev)}
    claimed = {s.name: s.execution_time_s for s in attack.registry.services_of(dev)}
    truth = _TruthRegistry(attack.registry, dev, attack.roles[dev].true_services or ())
    real = {s.name: s.execution_time_s for s in truth.services_of(dev)}
    for name, t in honest.items():
        assert claimed[name] == pytest.approx(0.1 * t)
        assert real[name] == pytest.approx(3.0 * t)
    assert attack.registry.device(dev).specs.ram_gb == 8.0
    assert reg.device(dev).specs.ram_gb != 8.0  # the original registry is untouched


def test_identities() -> None:
    reg = build_registry(TB, WF)
    sybil = attach(exp({"name": "sybil", "params": {"count": 1, "identities": 3}}), WF, reg, 0)
    assert sybil is not None
    att = sybil.attackers()[0]
    fakes = [f"{att}-s1", f"{att}-s2"]
    target_cell = min(reg.cells(), key=lambda c: c.center.distance_m(WF.tasks[0].location)).id
    for f in fakes:
        assert sybil.registry.device(f).cell_id == target_cell
        assert sybil.registry.is_available(f)
        assert sybil.registry.services_of(f)
    ww = attach(exp({"name": "whitewash", "params": {"count": 1, "identities": 3,
                                                     "lifetime_s": 600}}), WF, reg, 0)
    assert ww is not None
    att = ww.attackers()[0]
    assert ww.presence[att].leave_s == 600
    assert ww.presence[f"{att}-w2"].join_s == 1200 and ww.presence[f"{att}-w2"].leave_s is None
    assert not ww.registry.is_available(f"{att}-w1")  # not there yet: can't be bound at start


# ------------------------------------------------------------------ simulator


def test_silent_drop_is_never_detected() -> None:
    _, honest = run(None)
    events, m = run({"name": "consistent", "params": {**NEAR, "drop_mode": "silent"}})
    drops = [e for e in events if isinstance(e, AttackPerformed)]
    assert drops and all(e.action == "drop" for e in drops)
    assert m.missed_deadlines > honest.missed_deadlines
    assert m.rebinds == honest.rebinds  # Orchflow never notices: no extra redeployment


def test_vanishing_attacker_is_redeployed_like_a_departure() -> None:
    events, _ = run({"name": "consistent", "params": NEAR})
    attacker = next(e.device_id for e in events if isinstance(e, AttackerAssigned))
    assert any(isinstance(e, RebindStarted) and e.failed_device_id == attacker for e in events)
    assert not any(isinstance(e, DeviceLeft) and e.device_id == attacker and e.t < 1
                   for e in events)


def test_whitewash_identities_take_turns() -> None:
    events, _ = run({"name": "whitewash", "params": {**NEAR, "identities": 2,
                                                     "lifetime_s": 600}})
    att = next(e.attacker for e in events if isinstance(e, AttackerAssigned))
    left = [e.t for e in events if isinstance(e, DeviceLeft) and e.device_id == att]
    joined = [e.t for e in events if isinstance(e, DeviceJoined) and e.device_id == f"{att}-w1"]
    assert left == [600.0] and joined == [600.0]
    assert {e.device_id for e in events if isinstance(e, AttackerAssigned)} == {att, f"{att}-w1"}


# ------------------------------------------------------------------ live runtime


def test_live_whitewash_presence(tmp_path: Path) -> None:
    e = tiny_experiment(runtime="live", duration_s=1.0,
                        orchestration=PluginRef(name="echo", params={"period_s": 0.25}),
                        adversary=PluginRef(name="whitewash", params={
                            "count": 1, "identities": 2, "lifetime_s": 0.5}))
    reg = tiny_registry(2, 3)
    attack = attach(e, tiny_workflow(), reg, 0)
    assert attack is not None
    agent = LiveAgent(experiment=e, workflow=tiny_workflow(), registry=attack.registry,
                      nodes=select_nodes("all", attack.registry),
                      transport=LocalBroker().transport(), run_dir=tmp_path, name="all",
                      ready_timeout_s=5, attack=attack)
    asyncio.run(agent.run())
    assert agent.logic_errors == 0
    events = list(read_events(merge_events(tmp_path)))
    att = attack.attackers()[0]
    assert [e.device_id for e in events if isinstance(e, DeviceLeft)] == [att]
    joins = [x for x in events if isinstance(x, DeviceJoined) and x.device_id == f"{att}-w1"]
    assert len(joins) == 1 and joins[0].t >= 0.45


def test_near_task_aims_at_slots() -> None:
    """Traffic binds at each intersection (slot_locations), not at the task's centre."""
    base = load_yaml(ROOT / "experiments" / "table1" / "traffic_gom_exponential.yaml",
                     ExperimentSpec)
    wf = load_yaml(base.workflow, WorkflowSpec)
    tb = load_yaml(base.testbed, TestbedSpec)
    e = base.model_copy(update={"duration_s": 600, "adversary": PluginRef(
        name="consistent", params={**NEAR, "services": ["traffic_flow_service"]})})
    events = run_simulation(e, wf, build_registry(tb, wf), seed=0).events
    assert any(isinstance(x, AttackPerformed) for x in events)
    sybil = attach(e.model_copy(update={"adversary": PluginRef(
        name="sybil", params={"count": 1, "identities": 4})}), wf, build_registry(tb, wf), 0)
    assert sybil is not None
    fakes = [d for d in sybil.registry.devices() if "-s" in d.id]
    assert len({d.cell_id for d in fakes}) == 3  # one per intersection's cell
