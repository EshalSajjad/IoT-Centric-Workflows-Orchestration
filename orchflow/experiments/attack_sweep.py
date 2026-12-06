"""Seeded adversarial sweeps for both Orchflow orchestration modes.

From the ``orchflow/`` directory::

    uv run python experiments/attack_sweep.py --attacks consistent --seeds 2 --duration-s 120
    uv run python experiments/attack_sweep.py --seeds 100 --duration-s 3600

Only experiment/ files are created/modified. The simulator, adversary plug-ins,
shared event schema and existing Table I statistics are reused unchanged.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
from collections.abc import Callable, Sequence
from concurrent.futures import Executor, ProcessPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml

from orchflow.core.events import AttackerAssigned, AttackPerformed, read_events
from orchflow.core.spec import ExperimentSpec, PluginRef, load_yaml
from orchflow.metrics.compute import RunMetrics, compute_metrics
from orchflow.metrics.table1 import METRIC_FIELDS, estimate_95

PROJECT_ROOT = Path(__file__).resolve().parent.parent
BASE_DIR = PROJECT_ROOT / "experiments" / "table1"
# falsify is left out by default: under nearest binding it changes nothing, and even with
# --binding qos a 3x slower service still meets the deadline (run it with --attacks falsify).
DEFAULT_ATTACKS = ("consistent", "intermittent", "strategic", "sybil", "whitewash")
# One attacker of these already controls several identities, so a fraction saturates
# (20% sybil = 80 attackers x 4 identities = 100% missed at every level): swept by count.
COUNT_ATTACKS = ("sybil", "whitewash")
# The team's installed plug-in is "consistent" for task dropping; "drop" is the
# shorthand requested in the assignment, and "falsify" is an action, not a plug-in.
# Both aliases yield a valid existing adversary configuration.
ATTACK_ALIASES: dict[str, tuple[str, dict[str, Any]]] = {
    "drop": ("consistent", {"actions": ["drop"]}),
    "falsify": ("consistent", {"actions": ["falsify"]}),
    "combined": ("consistent", {"actions": ["drop", "falsify"]}),
}
DEFAULT_WORKFLOWS = ("plume", "traffic")
DEFAULT_MODES = ("gom", "lom")
DEFAULT_PERCENTAGES = (0, 10, 20, 30, 40, 50)
DEFAULT_COUNTS = (0, 1, 2, 3, 4, 5)
FOG_SERVICES = {"plume": "plume_service", "traffic": "traffic_flow_service"}

# These are deliberately the *existing* metric names from metrics/compute.py.
# A 'deadline delay' is lateness BEYOND the deadline, not execution time.
# file name -> (y label, [(metric, legend suffix)]): several metrics share a chart
PLOTS: dict[str, tuple[str, list[tuple[str, str]]]] = {
    "missed_deadlines": ("Missed deadlines (%)", [("missed_deadline_pct", "")]),
    "deadline_delay": ("Mean delay beyond deadline (s)", [("mean_miss_delay_s", "")]),
    # an attacker picked as the replacement can keep a redeployment from finishing
    "redeployments": ("Redeployments per run",
                      [("rebinds", " started"), ("completed_rebinds", " completed")]),
    # Table I's definition: ends at legacy's "done", which differs between GOM and LOM
    "redeployment_time": ("Mean redeployment time, Table I (s)", [("mean_redeploy_s", "")]),
    # same definition for both: redeployment started -> task works again
    "recovery_time": ("Mean recovery time (s)", [("mean_recovery_s", "")]),
    "detection_time": ("Mean detection time (s)", [("mean_detection_s", "")]),
}
UNIT_LABELS = {"pct": "Malicious eligible devices (%)", "attackers": "Attackers"}
META_FIELDS = (
    "workflow", "attack", "orchestration", "level", "level_unit", "seed",
    "physical_attackers", "attacking_identities", "malicious_actions",
)
SEED_FIELDS = (*META_FIELDS, *METRIC_FIELDS)
SUMMARY_FIELDS = (
    "workflow", "attack", "orchestration", "level", "level_unit", "metric",
    "n", "mean", "lower_95", "upper_95",
)


@dataclass(frozen=True)
class SweepConfig:
    attacks: tuple[str, ...]
    workflows: tuple[str, ...]
    fractions_pct: tuple[float, ...]
    seeds: tuple[int, ...]
    duration_s: float
    output: Path
    attacker_params: dict[str, dict[str, Any]]
    placement: str = "random"
    binding: str | None = None
    keep_events: bool = False
    make_plots: bool = True
    resume: bool = False
    dry_run: bool = False
    counts: tuple[int, ...] = DEFAULT_COUNTS
    workers: int = 1  # seeds of a scenario run in parallel; results are the same either way


def unit(attack: str) -> str:
    """How an attack's concentration is swept: % of eligible devices, or attackers."""
    return "attackers" if attack in COUNT_ATTACKS else "pct"


def levels(attack: str, config: SweepConfig) -> tuple[float, ...]:
    return (tuple(float(c) for c in config.counts) if unit(attack) == "attackers"
            else config.fractions_pct)


def counts(value: str) -> tuple[int, ...]:
    """Parse attacker counts: 0,1,2,3,4,5."""
    try:
        numbers = tuple(int(s.strip()) for s in value.split(","))
    except ValueError as exc:
        raise argparse.ArgumentTypeError("counts must be comma-separated integers") from exc
    if not numbers or any(n < 0 for n in numbers) or len(set(numbers)) != len(numbers):
        raise argparse.ArgumentTypeError("counts must be unique and nonnegative")
    return tuple(sorted(numbers))


def percentages(value: str) -> tuple[float, ...]:
    """Parse percentages (NOT decimal fractions): 0,10,20,30,40,50."""
    try:
        numbers = tuple(float(s.strip()) for s in value.split(","))
    except ValueError as exc:
        raise argparse.ArgumentTypeError("percentages must be comma-separated numbers") from exc
    if not numbers or any(not math.isfinite(p) or p < 0 or p > 100 for p in numbers):
        raise argparse.ArgumentTypeError("each percentage must be between 0 and 100")
    if len(set(numbers)) != len(numbers):
        raise argparse.ArgumentTypeError("duplicate attack percentages")
    return tuple(sorted(numbers))


def load_attack_params(path: Path | None) -> dict[str, dict[str, Any]]:
    """Optional YAML mappings: common: {...}, consistent: {...}, sybil: {...}."""
    if path is None:
        return {}
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict) or any(
        not isinstance(k, str) or not isinstance(v, dict) for k, v in raw.items()
    ):
        raise ValueError("--attack-params must be a YAML map of attack names to param maps")
    for label, values in raw.items():
        if "fraction" in values or "count" in values:  # the sweep owns these
            raise ValueError(f"{label}: do not override fraction/count in attack params")
    return raw


def _label(level: float, attack: str | None = None) -> str:
    text = format(level, "g")
    return text if attack is None else text + ("pct" if unit(attack) == "pct" else "att")


def _configuration(
    template: ExperimentSpec,
    *,
    workflow: str,
    attack: str,
    mode: str,
    level: float,
    config: SweepConfig,
) -> ExperimentSpec:
    """Derive one *validated* experiment from the team's official Table I YAML.
    ``level`` is a percentage, or a number of attackers for COUNT_ATTACKS."""
    attacker = None
    if level > 0:
        # Restrict the denominator to deployed fog-service candidates. Fixed sensors
        # are never watched in this testbed, so attacking them gives misleading results.
        params: dict[str, Any] = {
            "placement": config.placement,
            "services": [FOG_SERVICES[workflow]],
            "actions": ["drop"],
            "drop_mode": "vanish",
        }
        plugin_name, preset = ATTACK_ALIASES.get(attack, (attack, {}))
        params.update(config.attacker_params.get("common", {}))
        params.update(preset)
        params.update(config.attacker_params.get(attack, {}))
        # the sweep always owns the concentration
        if unit(attack) == "attackers":
            params["count"] = int(level)
        else:
            params["fraction"] = level / 100.0
        attacker = PluginRef(name=plugin_name, params=params)
    return template.model_copy(
        update={
            "name": f"attack-sweep-{workflow}-{mode}-{attack}-{_label(level, attack)}",
            "runtime": "sim",
            "orchestration": PluginRef(name=mode),
            "binding": PluginRef(name=config.binding) if config.binding else template.binding,
            "adversary": attacker,
            "duration_s": config.duration_s,
            "seeds": list(config.seeds),
            "output_dir": config.output.resolve(),
        }
    )


def _write_yaml(exp: ExperimentSpec, file: Path) -> None:
    file.parent.mkdir(parents=True, exist_ok=True)
    raw = exp.model_dump(mode="json")
    if exp.adversary is None:
        raw.pop("adversary", None)  # 0% really runs without an attack plug-in
    file.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    # Verify the generated experiment is consumable by the normal Orchflow loader.
    load_yaml(file, ExperimentSpec)


def _load_templates(config: SweepConfig) -> dict[tuple[str, str], ExperimentSpec]:
    result = {}
    for workflow in config.workflows:
        if workflow not in FOG_SERVICES:
            raise ValueError(f"unsupported workflow {workflow!r}; choose plume or traffic")
        for mode in DEFAULT_MODES:
            source = BASE_DIR / f"{workflow}_{mode}_exponential.yaml"
            result[workflow, mode] = load_yaml(source, ExperimentSpec)
    return result


def _manifest(config: SweepConfig, templates: dict[tuple[str, str], ExperimentSpec]) -> dict:
    return {
        "attacks": list(config.attacks),
        "workflows": list(config.workflows),
        "fractions_pct": list(config.fractions_pct),
        "counts": list(config.counts),
        "seeds": list(config.seeds),
        "duration_s": config.duration_s,
        "placement": config.placement,
        "binding": config.binding,
        "attacker_params": config.attacker_params,
        "templates": {
            f"{wf}/{mode}": spec.model_dump(mode="json")
            for (wf, mode), spec in sorted(templates.items())
        },
    }


def _write_rows(file: Path, rows: Sequence[dict[str, Any]], fields: Sequence[str]) -> None:
    file.parent.mkdir(parents=True, exist_ok=True)
    with file.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def _append_row(file: Path, row: dict[str, Any]) -> None:
    with file.open("a", encoding="utf-8", newline="") as handle:
        writer: csv.DictWriter[str] = csv.DictWriter(handle, fieldnames=SEED_FIELDS)
        writer.writerow(row)


def _read_previous(file: Path) -> list[dict[str, Any]]:
    if not file.exists():
        return []
    with file.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    for row in rows:
        row["level"] = float(row["level"])
        row["seed"] = int(row["seed"])
        for field in ("physical_attackers", "attacking_identities", "malicious_actions"):
            row[field] = int(row[field])
        for field in METRIC_FIELDS:
            row[field] = float(row[field]) if row[field] else None
    return rows


def _key(row: dict[str, Any]) -> tuple[str, str, str, float, int]:
    return (str(row["workflow"]), str(row["attack"]),
            str(row["orchestration"]), float(row["level"]), int(row["seed"]))


def _measure(path: Path) -> tuple[RunMetrics, int, int, int]:
    events = list(read_events(path))
    metrics = compute_metrics(events)
    attackers = {e.attacker for e in events if isinstance(e, AttackerAssigned)}
    identities = {e.device_id for e in events if isinstance(e, AttackerAssigned)}
    acts = sum(isinstance(e, AttackPerformed) for e in events)
    return metrics, len(attackers), len(identities), acts


def _run_and_measure(
    simulate: Callable[[ExperimentSpec, int, Path], Path], exp: ExperimentSpec, seed: int,
    run_path: Path, keep_events: bool,
) -> tuple[Path, RunMetrics, int, int, int]:
    """One seed: simulate, read its metrics, then (by default) delete the big event log.
    Top-level so a process pool can run it."""
    event_file = Path(simulate(exp, seed, run_path))
    metrics, attackers, identities, acts = _measure(event_file)
    if not keep_events:
        event_file.unlink()  # keep compact CSV, not huge JSONL logs
    return event_file, metrics, attackers, identities, acts


def _seed_row(
    metrics: RunMetrics, workflow: str, attack: str, mode: str,
    level: float, seed: int, n_attackers: int, n_identities: int, n_acts: int,
) -> dict[str, Any]:
    return {
        "workflow": workflow,
        "attack": attack,
        "orchestration": mode,
        "level": level,
        "level_unit": unit(attack),
        "seed": seed,
        "physical_attackers": n_attackers,
        "attacking_identities": n_identities,
        "malicious_actions": n_acts,
        **{key: getattr(metrics, key) for key in METRIC_FIELDS},
    }


def summarize(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Independent SEEDS form the sample; no pooled messages or task instances."""
    groups: dict[tuple[str, str, str, float], list[dict[str, Any]]] = {}
    for row in rows:
        key = (str(row["workflow"]), str(row["attack"]),
               str(row["orchestration"]), float(row["level"]))
        groups.setdefault(key, []).append(row)
    result: list[dict[str, Any]] = []
    for (workflow, attack, mode, level), entries in sorted(groups.items()):
        if len({int(e["seed"]) for e in entries}) != len(entries):
            raise ValueError(f"duplicate seed in {workflow}/{attack}/{mode}/{level}")
        for metric in (*METRIC_FIELDS, "physical_attackers", "attacking_identities",
                       "malicious_actions"):
            estimate = estimate_95(e.get(metric) for e in entries)
            result.append({
                "workflow": workflow, "attack": attack, "orchestration": mode,
                "level": level, "level_unit": unit(attack), "metric": metric,
                **asdict(estimate),
            })
    return result


def plot_results(summary: Sequence[dict[str, Any]], output: Path) -> int:
    """GOM vs LOM with 95% confidence bars; one chart per attack/workflow/entry of PLOTS."""
    import matplotlib

    matplotlib.use("Agg")  # works on a headless CI runner or a Windows laptop
    import matplotlib.pyplot as plt

    n_plots = 0
    pairs = sorted({(str(row["workflow"]), str(row["attack"])) for row in summary})
    for workflow, attack in pairs:
        for filename, (label, series) in PLOTS.items():
            fig, ax = plt.subplots(figsize=(8, 5))
            has_points = False
            for (mode, color), (metric, suffix) in (
                    (m, s) for m in zip(DEFAULT_MODES, ("C0", "C1"), strict=True)
                    for s in series):
                selected = sorted(
                    (row for row in summary if row["workflow"] == workflow
                     and row["attack"] == attack and row["orchestration"] == mode
                     and row["metric"] == metric and row["mean"] is not None),
                    key=lambda row: float(row["level"]),
                )
                if not selected:
                    continue
                has_points = True
                xs = [float(row["level"]) for row in selected]
                ys = [float(row["mean"]) for row in selected]
                low = [max(0.0, y - float(row["lower_95"]))
                       if row["lower_95"] is not None else 0.0
                       for row, y in zip(selected, ys, strict=True)]
                high = [max(0.0, float(row["upper_95"]) - y)
                        if row["upper_95"] is not None else 0.0
                        for row, y in zip(selected, ys, strict=True)]
                dashed = suffix != series[0][1]  # second series of a chart: dashed
                ax.errorbar(xs, ys, yerr=[low, high], marker="o", capsize=3,
                            linewidth=1.8, color=color, linestyle="--" if dashed else "-",
                            label=mode.upper() + suffix)
            ax.set_title(f"{workflow.title()} / {attack}: {label}")
            ax.set_xlabel(UNIT_LABELS[unit(attack)])
            ax.set_ylabel(label)
            ax.set_xticks(sorted({float(row["level"]) for row in summary
                                  if row["workflow"] == workflow
                                  and row["attack"] == attack}))
            if filename == "missed_deadlines":
                ax.set_ylim(0, 100)
            ax.grid(alpha=0.25)
            if has_points:
                ax.legend()
            else:
                # Keep the promised graph even if a metric is undefined for every
                # run (e.g. zero completed rebinds, thus no mean redeploy time).
                ax.text(0.5, 0.5, "No defined observations for this metric",
                        ha="center", va="center", transform=ax.transAxes)
            fig.tight_layout()
            folder = output / "plots" / workflow
            folder.mkdir(parents=True, exist_ok=True)
            fig.savefig(folder / f"{attack}_{filename}.png", dpi=180)
            fig.savefig(folder / f"{attack}_{filename}.svg")
            n_plots += 1
            plt.close(fig)
    return n_plots


def run_sweep(
    config: SweepConfig,
    *,
    simulate: Callable[[ExperimentSpec, int, Path], Path] | None = None,
) -> Path:
    """Run/resume a sweep. A fake ``simulate`` callback is used by isolated tests."""
    if not config.seeds or len(set(config.seeds)) != len(config.seeds):
        raise ValueError("seeds must be a nonempty list of unique integers")
    if not config.attacks or len(set(config.attacks)) != len(config.attacks):
        raise ValueError("at least one unique attacker plug-in is required")
    if not config.workflows or len(set(config.workflows)) != len(config.workflows):
        raise ValueError("at least one unique workflow is required")
    if config.duration_s <= 0 or not math.isfinite(config.duration_s):
        raise ValueError("duration_s must be a positive, finite number")
    if any(seed < 0 for seed in config.seeds):
        raise ValueError("seeds must be nonnegative")
    templates = _load_templates(config)
    manifest = _manifest(config, templates)
    manifest_path = config.output / "manifest.json"
    if manifest_path.exists():
        if not config.resume:
            raise FileExistsError(f"{config.output} exists; use --resume to continue")
        if json.loads(manifest_path.read_text(encoding="utf-8")) != manifest:
            raise ValueError("existing sweep differs; use a new --out folder")
    elif config.resume and config.output.exists() and any(config.output.iterdir()):
        raise ValueError("cannot resume an output directory without its manifest.json")
    else:
        config.output.mkdir(parents=True, exist_ok=True)
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    # Save fully specified YAML scenarios for reproducibility and manual `orchflow run`.
    specifications: dict[tuple[str, str, str, float], ExperimentSpec] = {}
    for workflow in config.workflows:
        for mode in DEFAULT_MODES:
            for attack in config.attacks:
                for level in levels(attack, config):
                    key = (workflow, attack, mode, level)
                    exp = _configuration(templates[workflow, mode], workflow=workflow,
                                         attack=attack, mode=mode, level=level,
                                         config=config)
                    specifications[key] = exp
                    conf = config.output / "configs" / workflow / mode / attack / (
                        f"{_label(level, attack)}.yaml"
                    )
                    _write_yaml(exp, conf)
    if config.dry_run:
        print(f"Wrote {len(specifications)} configurations to {config.output / 'configs'}")
        return config.output

    pool: Executor | None = None
    if simulate is None:
        from orchflow.runtime.sim import run_seed

        simulate = run_seed
        if config.workers > 1:  # only the real runner: a test's fake can't be pickled
            pool = ProcessPoolExecutor(max_workers=config.workers)
    seed_csv = config.output / "per_seed.csv"
    rows = _read_previous(seed_csv) if config.resume else []
    completed = {_key(row) for row in rows}
    if not seed_csv.exists():
        _write_rows(seed_csv, [], SEED_FIELDS)

    # Every attack shares the SAME clean baseline for a workflow/mode/seed.
    baseline_cache: dict[tuple[str, str, int], dict[str, Any]] = {}
    for row in rows:
        if float(row["level"]) == 0.0:
            baseline_cache[row["workflow"], row["orchestration"], int(row["seed"])] = row

    jobs = len(specifications) * len(config.seeds)
    done = len(completed)
    for workflow in config.workflows:
        for mode in DEFAULT_MODES:
            for attack in config.attacks:
                for level in levels(attack, config):
                    exp = specifications[workflow, attack, mode, level]
                    # simulate this scenario's missing seeds (in parallel with a pool)
                    todo = [seed for seed in config.seeds
                            if (workflow, attack, mode, level, seed) not in completed
                            and not (level == 0 and (workflow, mode, seed) in baseline_cache)]
                    paths = [config.output / "runs" / workflow / mode /
                             ("baseline" if level == 0 else attack) /
                             (_label(level) if level == 0 else _label(level, attack)) /
                             f"seed-{seed:03d}" for seed in todo]
                    args = ([simulate] * len(todo), [exp] * len(todo), todo, paths,
                            [config.keep_events] * len(todo))
                    measured = dict(zip(todo, pool.map(_run_and_measure, *args) if pool
                                        else map(_run_and_measure, *args), strict=True))
                    for seed in config.seeds:
                        key = (workflow, attack, mode, level, seed)
                        if key in completed:
                            continue
                        if level == 0 and (workflow, mode, seed) in baseline_cache:
                            previous = baseline_cache[workflow, mode, seed]
                            row = {**previous, "attack": attack, "level_unit": unit(attack)}
                        else:
                            event_file, metrics, attackers, identities, acts = measured[seed]
                            if metrics.seed != seed or metrics.orchestration != mode:
                                raise ValueError(
                                    f"event log does not match seed/mode: {event_file}"
                                )
                            row = _seed_row(metrics, workflow, attack, mode, level,
                                            seed, attackers, identities, acts)
                            if level == 0:
                                baseline_cache[workflow, mode, seed] = row
                        _append_row(seed_csv, row)
                        rows.append(row)
                        completed.add(key)
                        done += 1
                    print(f"[{done}/{jobs}] {workflow} {mode.upper()} "
                          f"{attack} {_label(level, attack)}: "
                          f"{len(config.seeds)} seeds", flush=True)
    if pool is not None:
        pool.shutdown()
    summary = summarize(rows)
    _write_rows(config.output / "summary.csv", summary, SUMMARY_FIELDS)
    if config.make_plots:
        count = plot_results(summary, config.output)
        print(f"Generated {count} graphs (PNG + SVG).")
    print(f"Done: {config.output}\n  per_seed.csv\n  summary.csv\n  configs/" +
          ("\n  plots/" if config.make_plots else ""))
    return config.output


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Sweep attacker fractions against GOM and LOM")
    p.add_argument("--attacks", nargs="+", default=list(DEFAULT_ATTACKS),
                   help="attacker types; plus aliases: drop falsify combined")
    p.add_argument("--workflows", nargs="+", default=list(DEFAULT_WORKFLOWS),
                   choices=DEFAULT_WORKFLOWS)
    p.add_argument("--fractions", type=percentages, default=DEFAULT_PERCENTAGES,
                   help="comma-separated PERCENTAGES, e.g. 0,10,20,30,40,50")
    p.add_argument("--counts", type=counts, default=DEFAULT_COUNTS,
                   help="attacker counts for " + " and ".join(COUNT_ATTACKS) +
                        ", e.g. 0,1,2,3,4,5")
    p.add_argument("--seeds", type=int, default=100, help="number of independent seeds")
    p.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) - 1),
                   help="seeds run in parallel (default: CPU cores - 1; 1 = one after "
                        "another). Results are the same either way")
    p.add_argument("--seed-start", type=int, default=0, help="first seed; default 0")
    p.add_argument("--duration-s", type=float, default=3600,
                   help="simulated duration of each seed in seconds")
    p.add_argument("--attack-params", type=Path,
                   help="optional YAML mapping common/attacker names to plugin parameters")
    p.add_argument("--placement", choices=("random", "near_task"), default="random")
    p.add_argument("--binding", help="override baseline binding plugin (default nearest)")
    p.add_argument("--out", type=Path,
                   help="output folder; default results/attack-sweep-<timestamp>")
    p.add_argument("--keep-events", action="store_true",
                   help="retain large events.jsonl files for each seed "
                        "(default: delete after metrics)")
    p.add_argument("--no-plots", action="store_true", help="skip plotting")
    p.add_argument("--resume", action="store_true", help="resume an identical run in --out")
    p.add_argument("--dry-run", action="store_true", help="generate YAML only")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.seeds <= 0:
        raise SystemExit("--seeds must be positive")
    timestamp = datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    output = args.out or (PROJECT_ROOT / "results" / f"attack-sweep-{timestamp}")
    settings = SweepConfig(
        attacks=tuple(args.attacks),
        workflows=tuple(args.workflows),
        fractions_pct=tuple(args.fractions),
        seeds=tuple(range(args.seed_start, args.seed_start + args.seeds)),
        duration_s=args.duration_s,
        output=output.resolve(),
        attacker_params=load_attack_params(args.attack_params),
        placement=args.placement,
        binding=args.binding,
        keep_events=args.keep_events,
        make_plots=not args.no_plots,
        resume=args.resume,
        dry_run=args.dry_run,
        counts=tuple(args.counts),
        workers=args.workers,
    )
    run_sweep(settings)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
