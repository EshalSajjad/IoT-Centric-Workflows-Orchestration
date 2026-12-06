"""Running seeds in parallel (``--workers``) changes only the wall-clock time."""

from __future__ import annotations

from pathlib import Path

from orchflow.core.spec import ExperimentSpec, load_yaml
from orchflow.runtime.sim import run_seeds

ROOT = Path(__file__).resolve().parents[1]


def test_parallel_seeds_give_identical_event_logs(tmp_path: Path) -> None:
    exp = load_yaml(ROOT / "experiments" / "table1" / "plume_lom_legacy.yaml", ExperimentSpec)
    exp = exp.model_copy(update={"duration_s": 300})
    one = run_seeds(exp, [0, 1, 2], lambda s: tmp_path / "one" / f"seed-{s}", workers=1)
    many = run_seeds(exp, [0, 1, 2], lambda s: tmp_path / "many" / f"seed-{s}", workers=3)
    assert [p.read_bytes() for p in one] == [p.read_bytes() for p in many]
