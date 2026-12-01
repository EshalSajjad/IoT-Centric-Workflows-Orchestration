"""The paper's device layout: placed sensors / cameras, requirements over several cells and
parallel slots at their own locations (each run by the peer of its own cell)."""

from __future__ import annotations

from collections import Counter
from pathlib import Path

import pytest
from policy_net import Net

from orchflow.core.events import (
    DeviceBound,
    DeviceLeft,
    RebindEnded,
    RebindStarted,
    TaskInstanceEnded,
    TaskInstanceStarted,
)
from orchflow.core.messages import MsgKind
from orchflow.core.models import COORDINATOR_ID, ServiceKind
from orchflow.core.plugins import create
from orchflow.core.registry import build_registry, offset
from orchflow.core.spec import (
    ExperimentSpec,
    Placement,
    PluginRef,
    ServiceRequirement,
    TaskSpec,
    TestbedSpec,
    WorkflowSpec,
    load_yaml,
)
from orchflow.core.testing import CENTER, tiny_experiment
from orchflow.policies.common import bindable, search_cells, slot_peer
from orchflow.runtime.sim.env import run_simulation
from orchflow.services.plume import compute_plume, mean_reading
from orchflow.viz.state import _reading_text

ROOT = Path(__file__).resolve().parents[1]

# 2 x 2 cells around CENTER: cell-01 NW, cell-02 NE, cell-03 SW, cell-04 SE (centres 141 m out)
SITE_NE = offset(CENTER, 110, 90)  # inside cell-02
SITE_SE = offset(CENTER, 90, -110)  # inside cell-04


def make_testbed(**overrides: object) -> TestbedSpec:
    base: dict[str, object] = dict(
        name="layout", n_peers=4, devices_per_peer=5, area_center=CENTER, cell_radius_m=100,
        services_per_device=["plume_service", "traffic_flow_service"],
        placed=[Placement(services=["wind_speed"], sites=[CENTER], count=3, cells=3),
                Placement(services=["camera"], sites=[SITE_NE, SITE_SE], count=2,
                          spread_m=10)])
    base.update(overrides)
    return TestbedSpec(**base)  # type: ignore[arg-type]


def workflow(monitor_cells: int = 3) -> WorkflowSpec:
    return WorkflowSpec(id="w", name="layout", tasks=[
        TaskSpec(id="plume", name="plume", location=CENTER, period_s=60, deadline_s=58,
                 requirements=[
                     ServiceRequirement(service_name="wind_speed", kind=ServiceKind.SENSOR,
                                        count=3, cells=monitor_cells),
                     ServiceRequirement(service_name="plume_service", kind=ServiceKind.FOG,
                                        deployable=True, artifact="p.jar")]),
        TaskSpec(id="traffic", name="traffic", location=CENTER, period_s=60, deadline_s=40,
                 parallel_instances=2, slot_locations=[SITE_NE, SITE_SE],
                 requirements=[
                     ServiceRequirement(service_name="camera", kind=ServiceKind.SENSOR, count=2),
                     ServiceRequirement(service_name="traffic_flow_service",
                                        kind=ServiceKind.FOG, deployable=True,
                                        artifact="t.jar")]),
    ])


def net(mode: str, *, wind: int = 3, outputs: bool = False, **params: object) -> Net:
    """``wind``: wind sensors placed (the workflow binds 3; a 4th is a spare)."""
    wf = workflow()
    ref = PluginRef(name=mode, params=dict(params))
    exp = tiny_experiment(orchestration=ref, binding=PluginRef(name="nearest"))
    tb = make_testbed(placed=[
        Placement(services=["wind_speed"], sites=[CENTER], count=wind, cells=3),
        Placement(services=["camera"], sites=[SITE_NE, SITE_SE], count=2, spread_m=10)])
    return Net(create("orchestration", ref), build_registry(tb, wf), wf, exp, outputs=outputs)


def bound(n: Net, service: str) -> list[str]:
    return [e.device_id for e in n.of_type(DeviceBound)
            if e.service_name == service and e.rebind_id is None]


# =========================================================================== registry


def test_placed_devices_offer_only_their_services_and_do_not_move() -> None:
    reg = build_registry(make_testbed())
    devs = reg.devices()
    # 4 cells x 5 ordinary devices, then the 3 + 4 placed ones as extra ids
    assert [d.id for d in devs] == [f"dev-{k:04d}" for k in range(1, 28)]
    ordinary = devs[:20]
    assert Counter(d.cell_id for d in ordinary) == dict.fromkeys(
        ["cell-01", "cell-02", "cell-03", "cell-04"], 5)  # placing devices takes none away
    plain = build_registry(make_testbed(placed=[]))
    assert [(d.id, d.location) for d in ordinary] == [(d.id, d.location) for d in plain.devices()]

    def offering(name: str) -> list[str]:
        return [d.id for d in devs if [s.name for s in reg.services_of(d.id)] == [name]]

    wind, cams = offering("wind_speed"), offering("camera")
    # 3 sensors round-robin over the 3 cells nearest the site (a 4-way tie: by cell id)
    assert sorted(reg.device(d).cell_id for d in wind) == ["cell-01", "cell-02", "cell-03"]
    assert len(cams) == 4
    for site, cell in ((SITE_NE, "cell-02"), (SITE_SE, "cell-04")):
        here = [reg.device(d) for d in cams if reg.device(d).cell_id == cell]
        assert len(here) == 2 and all(d.location.distance_m(site) <= 10 for d in here)
    placed = set(wind) | set(cams)
    assert not any(reg.device(d).mobile for d in placed)
    for d in devs:
        if d.id not in placed:  # everyone else: the fog services, mobile
            assert d.mobile
            assert {s.name for s in reg.services_of(d.id)} == {"plume_service",
                                                               "traffic_flow_service"}
    assert placed == {d.id for d in devs[20:]}


def test_placement_is_validated() -> None:
    far = Placement(services=["x"], sites=[offset(CENTER, 2000, 0)], spread_m=5)
    with pytest.raises(ValueError, match="no point within"):
        build_registry(make_testbed(placed=[far]))
    with pytest.raises(ValueError, match="wants 9 cells"):
        build_registry(make_testbed(placed=[Placement(services=["x"], sites=[CENTER], cells=9)]))


def test_specs_are_validated() -> None:
    with pytest.raises(ValueError, match="cells: 1"):
        ServiceRequirement(service_name="p", kind=ServiceKind.FOG, deployable=True,
                           artifact="p.jar", cells=2)
    with pytest.raises(ValueError, match="slot_locations"):
        TaskSpec(id="t", name="t", location=CENTER, requirements=[], parallel_instances=3,
                 slot_locations=[SITE_NE])


def test_search_cells_start_with_the_slot_peers_cell() -> None:
    wf, reg = workflow(), build_registry(make_testbed())
    traffic, plume = wf.task("traffic"), wf.task("plume")
    for slot, cell in ((0, "cell-02"), (1, "cell-04")):
        assert slot_peer(reg, traffic, slot).cell_id == cell
        assert search_cells(reg, traffic, slot, traffic.requirements[0]) == [cell]
    wind = plume.requirements[0]
    cells = search_cells(reg, plume, 0, wind)
    assert len(cells) == 3 and cells[0] == slot_peer(reg, plume).cell_id


# =========================================================================== protocols


@pytest.mark.parametrize("mode", ["gom", "lom"])
def test_sensors_are_bound_across_cells(mode: str) -> None:
    n = net(mode)
    n.run(600)
    wind = bound(n, "wind_speed")
    assert len({n.registry.device(d).cell_id for d in wind}) == 3
    ended = n.of_type(TaskInstanceEnded)
    assert ended and all(e.ok for e in ended)


@pytest.mark.parametrize("mode", ["gom", "lom"])
def test_each_slot_runs_on_the_peer_of_its_own_cell(mode: str) -> None:
    n = net(mode)
    n.run(600)
    reg = n.registry
    assigned = Counter(m.dst for m in n.sent if m.kind == MsgKind.TASK_ASSIGN
                       and m.src == COORDINATOR_ID and m.task_id == "traffic"
                       and m.instance is not None)
    assert set(assigned) == {"peer-02", "peer-04"} and len(set(assigned.values())) == 1
    for site, cell in ((SITE_NE, "cell-02"), (SITE_SE, "cell-04")):
        cams = [d for d in bound(n, "camera") if reg.device(d).cell_id == cell]
        assert len(cams) == 2 and all(reg.device(d).location.distance_m(site) <= 10
                                      for d in cams)
    flows = bound(n, "traffic_flow_service")
    assert sorted(reg.device(d).cell_id for d in flows) == ["cell-02", "cell-04"]
    ended = [e for e in n.of_type(TaskInstanceEnded) if e.task_id == "traffic"]
    assert ended and all(e.ok for e in ended)


def test_lom_starts_a_task_only_when_every_slot_peer_has_bound() -> None:
    n = net("lom")
    n.run(600)
    delegated = [m.dst for m in n.sent if m.kind == MsgKind.TASK_DELEGATE
                 and m.task_id == "traffic"]
    assert sorted(delegated) == ["peer-02", "peer-04"]
    acks = [m for m in n.sent if m.kind == MsgKind.BIND_ACK and m.task_id == "traffic"]
    first = min(e.t for e in n.of_type(TaskInstanceStarted) if e.task_id == "traffic")
    assert len(acks) == 2
    # each peer acks after its own deployment; the task starts once the LAST ack arrives
    assert first > max(m.sent_at or 0.0 for m in acks)


@pytest.mark.parametrize(("mode", "cost"), [("gom", 8), ("lom", 6)])
def test_a_slot_redeploys_in_its_own_cell(mode: str, cost: int) -> None:
    n = net(mode)
    n.run(30)
    reg = n.registry
    [gone] = [d for d in bound(n, "traffic_flow_service")
              if reg.device(d).cell_id == "cell-04"]
    n.depart(gone, at=100)
    n.run(900)
    [rb] = n.of_type(RebindStarted)
    assert rb.failed_device_id == gone and rb.node == "peer-04"
    [end] = n.of_type(RebindEnded)
    assert end.ok and reg.device(end.new_device_id or "").cell_id == "cell-04"
    assert len(n.rebind_messages(rb.rebind_id)) == cost


@pytest.mark.parametrize("mode", ["gom", "lom"])
def test_sensors_in_other_cells_are_not_mistaken_for_departures(mode: str) -> None:
    """They heartbeat to their own peer, never to the task's; with monitor: all the task's
    peer must not declare them gone."""
    n = net(mode, monitor="all")
    n.run(900)
    assert not n.of_type(RebindStarted)


@pytest.mark.parametrize("mode", ["gom", "lom"])
def test_every_sensor_reading_reaches_the_coordinator(mode: str) -> None:
    """3 wind sensors -> 3 readings (they used to overwrite each other by service name)."""
    n = net(mode, outputs=True)
    n.run(200)
    wind = sorted(int(d[4:]) for d in bound(n, "wind_speed"))
    results = [m for m in n.sent if m.kind == MsgKind.TASK_RESULT
               and m.dst == COORDINATOR_ID and m.task_id == "plume"]
    assert results
    for m in results:
        got = sorted(o["value"] for o in m.payload["outputs"]["wind_speed"])
        assert got == wind


def test_the_plume_and_dashboard_average_several_sensors() -> None:
    def r(v: float) -> dict[str, object]:
        return {"value": v, "unit": "deg", "reading": f"{v} deg"}

    assert mean_reading([r(350), r(10)], "wind_direction") == pytest.approx(0, abs=1e-9)
    assert mean_reading([r(4), r(8), r(12)], "wind_speed") == 8
    assert mean_reading(r(5), "temperature") == 5  # a single output still works
    assert _reading_text("wind_speed", [r(4), r(8), r(12)]) == "8 deg (mean of 3)"
    assert _reading_text("wind_speed", [r(4)]) == "4 deg"
    one = compute_plume({"wind_speed": [r(12)]}, CENTER)
    avg = compute_plume({"wind_speed": [r(4), r(20)]}, CENTER)  # mean 12 knots
    assert one == avg


@pytest.mark.parametrize(("mode", "cost"), [("gom", 8), ("lom", 6)])
def test_a_departed_sensor_in_another_cell_is_replaced(mode: str, cost: int) -> None:
    """monitor: all -- a sensor bound from a neighbouring cell heartbeats to the task's peer
    too, so its departure is noticed and it is replaced from the same 3 cells."""
    n = net(mode, wind=4, monitor="all")  # 4 placed, 3 bound: one spare
    n.run(200)
    reg = n.registry
    home = slot_peer(reg, n.workflow.task("plume")).id
    [gone, *_] = [d for d in bound(n, "wind_speed") if reg.device(d).peer_id != home]
    n.depart(gone, at=200)
    n.run(1200)
    [rb] = [e for e in n.of_type(RebindStarted) if e.service_name == "wind_speed"]
    assert rb.failed_device_id == gone and rb.node == home
    [end] = [e for e in n.of_type(RebindEnded) if e.rebind_id == rb.rebind_id]
    assert end.ok and end.new_device_id not in (None, gone)
    assert len(n.rebind_messages(rb.rebind_id)) == cost
    later = [e for e in n.of_type(TaskInstanceEnded) if e.task_id == "plume" and e.t > end.t]
    assert later and all(e.ok for e in later)  # plume keeps producing results


@pytest.mark.parametrize(("mode", "cost"), [("gom", 8), ("lom", 6)])
def test_without_a_spare_the_sensor_is_taken_back_when_it_returns(mode: str, cost: int) -> None:
    """No other wind sensor is free: the redeployment waits, and the next retry after the
    sensor is back picks it again; plume then carries on."""
    n = net(mode, monitor="all")  # exactly 3 wind sensors, all bound
    n.run(200)
    reg = n.registry
    home = slot_peer(reg, n.workflow.task("plume")).id
    [gone, *_] = [d for d in bound(n, "wind_speed") if reg.device(d).peer_id != home]
    n.depart(gone, at=200, unavailable=True)
    n.rejoin(gone, at=700)
    n.run(2400)
    [rb] = n.of_type(RebindStarted)
    [end] = n.of_type(RebindEnded)
    assert end.ok and end.new_device_id == gone and end.t > 700
    assert len(n.rebind_messages(rb.rebind_id)) == cost
    later = [e for e in n.of_type(TaskInstanceEnded) if e.task_id == "plume" and e.t > end.t]
    assert len(later) >= 10 and all(e.ok for e in later)
    started = {e.instance for e in n.of_type(TaskInstanceStarted) if e.task_id == "plume"}
    ended = {e.instance for e in n.of_type(TaskInstanceEnded) if e.task_id == "plume"}
    assert len(started - ended) <= 1  # every waiting instance finished (last tick may be open)


def test_placed_devices_never_leave() -> None:
    wf = workflow()
    reg = build_registry(make_testbed(), wf)
    exp = tiny_experiment(
        orchestration=PluginRef(name="gom"), binding=PluginRef(name="nearest"),
        duration_s=3600,
        mobility=PluginRef(name="exponential", params={"mean_residence_s": 60,
                                                       "mean_rejoin_s": 60}))
    events = run_simulation(exp, wf, reg, seed=0).events
    left = {e.device_id for e in events if isinstance(e, DeviceLeft)}
    fixed = {d.id for d in reg.devices() if not d.mobile}
    assert fixed and not (left & fixed)
    assert left  # the mobile ones do move


# =========================================================================== committed files


def _experiments() -> list[Path]:
    return sorted(p for p in (ROOT / "experiments").rglob("*.yaml"))


@pytest.mark.parametrize("path", _experiments(), ids=lambda p: p.relative_to(ROOT).as_posix())
def test_every_experiment_can_bind_every_requirement(path: Path) -> None:
    exp = load_yaml(path, ExperimentSpec)
    wf = load_yaml(exp.workflow, WorkflowSpec)
    reg = build_registry(load_yaml(exp.testbed, TestbedSpec), wf)
    for task in wf.tasks:
        for slot in range(task.parallel_instances):
            for req in filter(bindable, task.requirements):
                cells = set(search_cells(reg, task, slot, req))
                found = [d for d in reg.candidates(req, task.slot_location(slot))
                         if d.cell_id in cells]
                assert len(found) >= req.count, (task.id, slot, req.service_name)


def test_paper_testbed_matches_the_paper() -> None:
    """25 plume sensors in 3 cells and 12 cameras at 3 intersections in 3 cells (paper §III)."""
    wf = load_yaml(ROOT / "workflows" / "imw_demo.yaml", WorkflowSpec)
    reg = build_registry(load_yaml(ROOT / "configs" / "testbed_20x20.yaml", TestbedSpec), wf)
    sensors = {"wind_speed", "wind_direction", "temperature", "humidity",
               "aerosol_concentration"}

    def placed(names: set[str]) -> list[str]:
        return [d.id for d in reg.devices()
                if {s.name for s in reg.services_of(d.id)} <= names and not reg.device(d.id).mobile]

    plume, cams = placed(sensors), placed({"camera_feed_intersection_1"})
    assert len(plume) == 25 and len({reg.device(d).cell_id for d in plume}) == 3
    assert len(cams) == 12 and len({reg.device(d).cell_id for d in cams}) == 3
    traffic = wf.task("4")
    assert traffic.slot_locations is not None
    for slot, where in enumerate(traffic.slot_locations):
        near = [d for d in cams if reg.device(d).location.distance_m(where) <= 15]
        assert len(near) == 4, slot  # the workflow's intersections are the testbed's
