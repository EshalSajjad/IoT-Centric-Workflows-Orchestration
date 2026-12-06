"""Track 2: deterministic SimPy runtime and mobility/network/work plug-ins.

Importing the simulator registers its plug-ins without modifying shared core code.
The live runtime can import ``orchflow.runtime.sim.mobility`` to use the same model.

``run_seed`` is the entry point the CLI (`orchflow run`, Track 3) calls.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterable
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from orchflow.core.spec import ExperimentSpec, TestbedSpec, WorkflowSpec, load_yaml


def run_seed(experiment: ExperimentSpec, seed: int, run_dir: str | Path) -> Path:
    """One seed of an experiment: fresh registry (Track 1) -> SimPy run -> events.jsonl."""
    from orchflow.core.registry import build_registry
    from orchflow.runtime.sim.env import run_simulation

    workflow = load_yaml(experiment.workflow, WorkflowSpec)
    testbed = load_yaml(experiment.testbed, TestbedSpec)
    path = Path(run_dir) / "events.jsonl"
    run_simulation(experiment, workflow, build_registry(testbed, workflow), seed=seed,
                   event_log_path=path)
    return path


def default_workers() -> int:
    """One per CPU core, leaving one free so the machine stays usable."""
    return max(1, (os.cpu_count() or 2) - 1)


def run_seeds(experiment: ExperimentSpec, seeds: Iterable[int],
              run_dir: Callable[[int], str | Path], workers: int = 1) -> list[Path]:
    """``run_seed`` for every seed, ``workers`` at a time in separate processes.

    Every seed is independent and fully determined by (experiment, seed), so the result of
    each seed is identical whatever ``workers`` is; only the wall-clock time changes.
    ``workers=1`` runs them one after another in this process (no pool)."""
    seeds = list(seeds)
    dirs = [Path(run_dir(s)) for s in seeds]
    if workers <= 1 or len(seeds) <= 1:
        return [run_seed(experiment, s, d) for s, d in zip(seeds, dirs, strict=True)]
    with ProcessPoolExecutor(max_workers=min(workers, len(seeds))) as pool:
        return list(pool.map(run_seed, [experiment] * len(seeds), seeds, dirs))


__all__ = ["default_workers", "run_seed", "run_seeds"]
