"""Derive run-level metrics solely from the shared Event log.

No node logic, runtime state, stdout, or database access is required. The same
metrics work on JSONL produced by the SimPy and MQTT runtimes.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from orchflow.core.events import (
    AttackPerformed,
    DeviceLeft,
    Event,
    MessageSent,
    RebindEnded,
    RebindStarted,
    RunEnded,
    RunStarted,
    TaskInstanceEnded,
    TaskInstanceStarted,
    read_events,
)
from orchflow.core.messages import MsgKind


@dataclass(frozen=True)
class RunMetrics:
    run_id: str
    experiment: str
    orchestration: str
    seed: int
    instances: int
    missed_deadlines: int
    missed_deadline_pct: float
    mean_miss_delay_s: float | None
    rebinds: int
    completed_rebinds: int
    mean_redeploy_s: float | None
    overhead_messages: int
    overhead_per_rebind: float | None
    total_messages: int
    # Not in Table I. Same definition for GOM and LOM, unlike mean_redeploy_s, whose end
    # point follows legacy and differs (GOM: replacement's first response, LOM: deployed).
    mean_detection_s: float | None = None  # device gone -> redeployment started
    recovered_rebinds: int = 0
    mean_recovery_s: float | None = None  # redeployment started -> task works again


def compute_metrics(
    events: Iterable[Event], measured_tasks: Iterable[str] | None = None
) -> RunMetrics:
    """Compute one run's summary.

    A failed or overdue task misses its deadline. Missing completions count as
    misses only if a deadline is known to have expired by run end. Delay is the
    lateness beyond the deadline *among misses*, not execution time.
    Redeploy durations are paired by rebind_id AND emitting node (the live clocks
    need not be synchronized). Only successful rebinds contribute time samples.
    Every send with a rebind_id contributes one overhead message.

    When measured_tasks is provided, messages are filtered by task_id or by
    rebind_id associated with a measured task. Other untagged traffic is omitted.
    """
    log = list(events)
    starts = [e for e in log if isinstance(e, RunStarted)]
    if len(starts) != 1:
        raise ValueError("expected exactly one RunStarted event per run")
    run = starts[0]
    ends = [e for e in log if isinstance(e, RunEnded)]
    if len(ends) > 1:
        raise ValueError("expected at most one RunEnded event per run")
    end_time = ends[0].t if ends else run.duration_s
    measured = set(measured_tasks) if measured_tasks is not None else None
    def included(task_id: str) -> bool:
        return measured is None or task_id in measured

    opened: dict[tuple[str, str, int], TaskInstanceStarted] = {}
    finished: dict[tuple[str, str, int], list[TaskInstanceEnded]] = {}
    rebind_starts: dict[str, RebindStarted] = {}
    rebind_ends: dict[str, RebindEnded] = {}
    gone: dict[str, list[float]] = {}  # device -> times it stopped serving
    # Which peer ran each instance: the coordinator starts an instance and then sends its
    # TASK_ASSIGN to the peer of the instance's slot (policies/common.py, CoordinatorBase).
    # Parallel tasks (traffic: one slot per intersection) have a different peer per slot.
    instance_peer: dict[tuple[str, str, int], str] = {}
    unassigned: dict[tuple[str, str], list[tuple[str, str, int]]] = {}  # (coord, task) -> keys

    for event in log:
        if isinstance(event, TaskInstanceStarted) and included(event.task_id):
            key = event.node, event.task_id, event.instance
            if key in opened:
                raise ValueError(f"duplicate task instance start: {key}")
            opened[key] = event
            unassigned.setdefault((event.node, event.task_id), []).append(key)
        elif (isinstance(event, MessageSent) and event.kind == MsgKind.TASK_ASSIGN
              and event.rebind_id is None and event.task_id is not None
              and unassigned.get((event.src, event.task_id))):
            instance_peer[unassigned[(event.src, event.task_id)].pop(0)] = event.dst
        elif isinstance(event, TaskInstanceEnded) and included(event.task_id):
            key = event.node, event.task_id, event.instance
            # A fan-out protocol may issue several results for one task instance.
            # Count it once, finish at the latest result, and require all to succeed.
            finished.setdefault(key, []).append(event)
        elif isinstance(event, RebindStarted) and included(event.task_id):
            if event.rebind_id in rebind_starts:
                raise ValueError(f"duplicate rebind_id: {event.rebind_id}")
            rebind_starts[event.rebind_id] = event
        elif isinstance(event, RebindEnded):
            rebind_ends[event.rebind_id] = event
        elif isinstance(event, DeviceLeft) or (
                isinstance(event, AttackPerformed) and event.action == "drop"):
            gone.setdefault(event.device_id, []).append(event.t)

    missed, miss_delays = 0, []
    ok_ends: dict[str, list[float]] = {}  # task -> end times of fully successful instances
    ok_ends_at: dict[tuple[str, str], list[float]] = {}  # (task, peer) -> the same, per peer
    for key, start in opened.items():
        results = finished.get(key)
        if not results:
            if start.deadline_at is not None and start.deadline_at <= end_time:
                missed += 1
                miss_delays.append(max(0.0, end_time - start.deadline_at))
            continue
        if any(item.t < start.t for item in results):
            raise ValueError(f"task {key} ended before it started")
        last_end = max(item.t for item in results)
        if all(item.ok for item in results):
            ok_ends.setdefault(start.task_id, []).append(last_end)
            if key in instance_peer:
                ok_ends_at.setdefault((start.task_id, instance_peer[key]), []).append(last_end)
        late_s = max(0.0, last_end - start.deadline_at) if start.deadline_at is not None else 0.0
        if not all(item.ok for item in results) or late_s > 0:
            missed += 1
            miss_delays.append(late_s)

    redeploy_durations = []
    for rebind_id, start in rebind_starts.items():
        finish = rebind_ends.get(rebind_id)
        if finish is None or not finish.ok:
            continue
        if finish.node != start.node:
            raise ValueError(f"rebind {rebind_id} spans different nodes/clocks")
        duration = finish.t - start.t
        if duration < 0:
            raise ValueError(f"rebind {rebind_id} ended before it started")
        redeploy_durations.append(duration)

    # Detection: from the failed device's last departure (or attacker drop) up to the start
    # of the redeployment. Recovery: from that start to the first instance of the task that
    # fully succeeds after the redeployment ended, among the instances run by the peer that
    # redeployed (its slot: the other slots of a parallel task may never have broken). If no
    # instance is known to have run at that peer, any instance of the task counts. Live: these
    # compare clocks of different processes, which start together to within the broker's
    # latency.
    ran_at = {(key[1], peer) for key, peer in instance_peer.items()}  # (task, peer)
    detections, recoveries = [], []
    for rebind_id, start in rebind_starts.items():
        before = [t for t in gone.get(start.failed_device_id, ()) if t <= start.t]
        if before:
            detections.append(start.t - max(before))
        finish = rebind_ends.get(rebind_id)
        if finish is None or not finish.ok:
            continue
        here = start.task_id, start.node
        ok_here = ok_ends_at.get(here, []) if here in ran_at else ok_ends.get(start.task_id, [])
        after = [t for t in ok_here if t >= finish.t]
        if after:
            recoveries.append(min(after) - start.t)

    messages = [e for e in log if isinstance(e, MessageSent)]
    if measured is not None:
        messages = [
            m for m in messages
            if m.task_id in measured or m.rebind_id in rebind_starts
        ]
    overhead = sum(m.rebind_id is not None for m in messages)
    n_rebinds = len(rebind_starts)
    return RunMetrics(
        run_id=run.run_id,
        experiment=run.experiment,
        orchestration=run.orchestration,
        seed=run.seed,
        instances=len(opened),
        missed_deadlines=missed,
        missed_deadline_pct=100.0 * missed / len(opened) if opened else 0.0,
        mean_miss_delay_s=(sum(miss_delays) / len(miss_delays) if miss_delays else None),
        rebinds=n_rebinds,
        completed_rebinds=len(redeploy_durations),
        mean_redeploy_s=(sum(redeploy_durations) / len(redeploy_durations)
                         if redeploy_durations else None),
        overhead_messages=overhead,
        overhead_per_rebind=overhead / n_rebinds if n_rebinds else None,
        total_messages=len(messages),
        mean_detection_s=sum(detections) / len(detections) if detections else None,
        recovered_rebinds=len(recoveries),
        mean_recovery_s=sum(recoveries) / len(recoveries) if recoveries else None,
    )


def compute_from_file(
    path: str | Path, measured_tasks: Iterable[str] | None = None
) -> RunMetrics:
    """Read a JSONL file and compute metrics with no in-memory simulation needed."""
    return compute_metrics(read_events(path), measured_tasks=measured_tasks)
