"""Track 1: legacy workflow XML importer and the committed workflow YAMLs."""

from __future__ import annotations

from pathlib import Path

import pytest
from policy_net import Net

from orchflow.core.events import DeviceBound, RebindStarted, TaskInstanceEnded, TaskInstanceStarted
from orchflow.core.models import Location, ServiceKind
from orchflow.core.plugins import create
from orchflow.core.registry import build_registry
from orchflow.core.spec import PluginRef, TestbedSpec, WorkflowSpec, load_yaml
from orchflow.core.testing import tiny_experiment
from orchflow.importers.legacy_xml import (
    apply_layout,
    extract,
    main,
    parse_legacy_workflow,
    to_yaml,
)

ROOT = Path(__file__).resolve().parents[1]
XML = ROOT / "tests" / "fixtures" / "legacy_imw.xml"  # copy of the legacy IMW model


def body(text: str) -> str:
    return "".join(line for line in text.splitlines(keepends=True) if not line.startswith("#"))


def test_imports_the_legacy_imw_workflow() -> None:
    wf = parse_legacy_workflow(XML)
    assert [t.id for t in wf.tasks] == ["1", "2", "3", "4", "5"]
    # chain built from cross-task <interaction>s: 7->8, 8->9, 9->11, 11->12
    assert {t.id: t.depends_on for t in wf.tasks} == {
        "1": [], "2": ["1"], "3": ["2"], "4": ["3"], "5": ["4"]}
    plume = wf.task("1")
    assert [r.service_name for r in plume.requirements] == [
        "wind_speed", "wind_direction", "temperature", "humidity", "aerosol_concentration",
        "computation_service_plume", "plume_service"]
    deployable = {r.service_name: r.artifact for t in wf.tasks for r in t.requirements
                  if r.deployable}
    assert deployable == {"plume_service": "data_integration_service.jar",
                          "traffic_flow_service": "Traffic_Flow_Finder.jar"}
    assert wf.task("2").requirements[0].kind == ServiceKind.CLOUD
    # the legacy device query ignores radius and hardware requirements; so do we
    assert all(r.radius_m is None and r.min_ram_gb == 0 for t in wf.tasks for r in t.requirements)


def test_bad_xml_is_rejected() -> None:
    with pytest.raises(ValueError, match="Service_Type"):
        parse_legacy_workflow("<Workflow><Task id='1'><Gamma id='1'><Service_Name>x"
                              "</Service_Name><Service_Type>quantum</Service_Type>"
                              "<Deployable>non_deployable</Deployable><Location><Latitude>1</Latitude>"
                              "<Longitude>1</Longitude></Location></Gamma></Task></Workflow>")
    with pytest.raises(ValueError, match="Location"):
        parse_legacy_workflow("<Workflow><Task id='1'><Gamma id='1'><Service_Name>x"
                              "</Service_Name><Service_Type>sensor</Service_Type>"
                              "<Deployable>non_deployable</Deployable></Gamma></Task></Workflow>")


SENSORS = ["wind_speed", "wind_direction", "temperature", "humidity", "aerosol_concentration"]
# the paper's layout (configs/testbed_20x20.yaml): 5 of each sensor over 3 cells; 4 cameras at
# each of 3 intersections
PLUME = {"counts": dict.fromkeys(SENSORS, 5), "cells": dict.fromkeys(SENSORS, 3)}
INTERSECTIONS = [Location(lat=30.456587, lon=-91.204823), Location(lat=30.455509, lon=-91.205553),
                 Location(lat=30.456587, lon=-91.206907)]
TRAFFIC = {"counts": {"camera_feed_intersection_1": 4}, "slots": {"4": INTERSECTIONS}}


def test_committed_workflow_yamls_match_the_importer() -> None:
    wf = parse_legacy_workflow(XML)
    plume = extract(wf, ["1"], workflow_id="plume", name="Plume modelling (IMW task 1)",
                    period_s=60, deadline_s=58)
    traffic = extract(wf, ["4"], workflow_id="traffic",
                      name="Traffic monitoring (IMW task 4, 3 intersections)",
                      period_s=60, deadline_s=40)
    demo = extract(wf, [t.id for t in wf.tasks], workflow_id="imw_demo",
                   name="Incident management workflow, demo pace (legacy IMW, every 15 s)",
                   period_s=15, deadline_s=15)
    expected = {
        "imw.yaml": wf,  # the legacy IMW as it is in the XML
        "plume.yaml": apply_layout(plume, **PLUME),
        "traffic.yaml": apply_layout(traffic, **TRAFFIC),
        "imw_demo.yaml": apply_layout(demo, counts={**PLUME["counts"], **TRAFFIC["counts"]},
                                      cells=PLUME["cells"], slots=TRAFFIC["slots"]),
    }
    for fname, spec in expected.items():
        committed = (ROOT / "workflows" / fname).read_text(encoding="utf-8")
        assert body(committed) == to_yaml(spec), f"workflows/{fname} is stale; regenerate it"
        assert load_yaml(ROOT / "workflows" / fname, WorkflowSpec) == spec


def test_layout_flags(tmp_path: Path) -> None:
    out = tmp_path / "t.yaml"
    assert main([str(XML), "-o", str(out), "--task", "4", "--count",
                 "camera_feed_intersection_1=4", "--slot", "4=30.1,-91.1",
                 "--slot", "4=30.2,-91.2"]) == 0
    [task] = load_yaml(out, WorkflowSpec).tasks
    assert task.parallel_instances == 2  # one per --slot
    assert task.slot_locations == [Location(lat=30.1, lon=-91.1), Location(lat=30.2, lon=-91.2)]
    assert task.slot_location(1) == Location(lat=30.2, lon=-91.2)
    assert task.requirements[0].count == 4
    assert out.read_bytes().count(b"\r") == 0  # LF even on Windows


def test_layout_is_validated() -> None:
    wf = parse_legacy_workflow(XML)
    with pytest.raises(KeyError, match="no requirement"):
        apply_layout(wf, counts={"no_such_service": 2})
    with pytest.raises(KeyError, match="no task"):
        apply_layout(wf, slots={"99": INTERSECTIONS})
    # a peer only hears its own cell's heartbeats, so a deployed service can't span cells
    with pytest.raises(ValueError, match="cells: 1"):
        apply_layout(wf, cells={"plume_service": 3})
    for bad in (["--count", "wind_speed"], ["--slot", "4=north"], ["--cells", "x=y"]):
        with pytest.raises(SystemExit):
            main([str(XML), *bad])


@pytest.mark.parametrize(("mode", "workload", "cost"),
                         [("gom", "plume", 8), ("lom", "plume", 6),
                          ("gom", "traffic", 8), ("lom", "traffic", 6)])
def test_full_testbed_hour_with_one_departure(mode: str, workload: str, cost: int) -> None:
    """The real workflows on the 20 x 20 testbed for 60 minutes: everything binds, every
    instance finishes, and one departure costs exactly one redeployment."""
    wf = load_yaml(ROOT / "workflows" / f"{workload}.yaml", WorkflowSpec)
    reg = build_registry(load_yaml(ROOT / "configs" / "testbed_20x20.yaml", TestbedSpec), wf)
    exp = tiny_experiment(orchestration=PluginRef(name=mode), binding=PluginRef(name="nearest"))
    net = Net(create("orchestration", mode), reg, wf, exp)
    net.run(60)
    fog = wf.tasks[0].requirements[-1].service_name  # the deployable service
    first = min(e.device_id for e in net.of_type(DeviceBound)
                if e.rebind_id is None and e.service_name == fog)
    net.depart(first, at=600)
    net.run(3600)
    assert len(net.of_type(RebindStarted)) == 1
    assert len([m for m in net.sent if m.is_overhead]) == cost
    started = net.of_type(TaskInstanceStarted)
    ended = net.of_type(TaskInstanceEnded)
    assert all(e.ok for e in ended)
    assert len(started) - len(ended) <= wf.tasks[0].parallel_instances  # only the last tick open
