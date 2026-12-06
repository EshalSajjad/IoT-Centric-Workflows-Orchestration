# Automated attack-concentration sweep (Task 2 extension)

This script evaluates how each adversary changes **GOM vs LOM** performance as the
percentage of malicious eligible compute devices increases from **0% to 50%**. It uses
only the already-integrated Orchflow APIs: `ExperimentSpec`, `orchflow.runtime.sim.run_seed`,
existing adversary plug-ins, shared `events.jsonl` and Table I metrics. No changes to
`core/`, `policies/`, `adversary/`, the MQTT runtime, or the CLI are needed.

## Setup and quick check

From the **inner `orchflow/` folder** on Windows PowerShell:

```powershell
uv sync --all-extras --python 3.12
uv run pytest -q experiments/test_attack_sweep.py
uv run python experiments/attack_sweep.py --attacks consistent --workflows plume --seeds 2 --duration-s 120
```

That last command runs a small *real SimPy* experiment: plume/GOM+LOM, levels
0/10/20/30/40/50%, 2 seeds. It prints the output folder when finished.

To test config generation without running simulations:

```powershell
uv run python experiments/attack_sweep.py --attacks consistent --seeds 2 --dry-run
```

To run the entire requested 100-seed, one-hour experiment **after** everyone agrees on
calibration and attack configuration:

```powershell
uv run python experiments/attack_sweep.py --seeds 100 --duration-s 3600
```

By default this evaluates plume and traffic, both modes, and six named attack
variants: `consistent`, `intermittent`, `strategic`, `sybil`, `whitewash`, and
`falsify` (metric falsification). This is potentially **12,400 full simulation
executions** (the shared 0% baseline is run only once per workflow and mode, not once
per attack). Perform short tests or select a subset first:

```powershell
uv run python experiments/attack_sweep.py --attacks consistent intermittent --workflows traffic --seeds 3 --duration-s 300
```

The assignment's shorthand `drop` is also accepted as an attack **label**:

```powershell
uv run python experiments/attack_sweep.py --attacks drop --workflows plume --seeds 3 --duration-s 300
```

That creates `adversary: {name: consistent, params: {actions: [drop], fraction: ...}}`,
because the integrated code registers `consistent`, not an adversary named `drop`.
`falsify` is also an alias for `consistent` with `actions: [falsify]`. `combined`
uses `actions: [drop, falsify]`. Newly added attacker *plug-in names* may be passed
via `--attacks NAME` without changing this script.

## Attack selection and reproducibility

- `--fractions 0,10,20,30,40,50` takes **percentages**, not decimal fractions.
- Fraction denominators are the eligible devices offering the deployed workload's
  fog service (`plume_service` or `traffic_flow_service`), *not* the fixed sensors
  or cameras. E.g., 20% of 400 eligible devices is 80 physical attackers.
- The same seeds are used for GOM, LOM, and all concentration levels. Seed 0 has
  the same deterministic testbed and mobility RNG across scenarios; attack
  assignment depends on the seed.
- `0%` has **no** `adversary:` block. It uses exactly one shared clean baseline
  for each workflow/mode/seed, copied into each attack series for plotting. Do
  not treat those repeated zero rows as separate experimental observations.
- `--placement random` is the default. Use `--placement near_task` to intentionally
  select devices nearest a task (a *different* experimental design).
- Defaults: nearest binding, `[drop]`, `drop_mode: vanish`. Use `--binding qos`
  to test falsified QoS affecting *selection*; under nearest, QoS lies do not
  affect binding preference, though slower *actual* execution can affect outcomes.
- `--attack-params experiments/attack_sweep_params.example.yaml` allows
  attack-specific settings (e.g., drop probability and number of Sybil identities).
  Do not provide `fraction` or `count` in this file; the sweep controls those.
- Each generated YAML uses **absolute paths** to the workflow/testbed for local
  reproducibility. Results/manifest also records experiment parameters. Recreate
  configs after transferring to a different computer.

## Output

An automatically timestamped `orchflow/results/attack-sweep-.../` folder contains:

```text
manifest.json             # precise settings and source experiment specs
configs/.../*.yaml        # normal Orchflow experiment YAML per scenario
per_seed.csv              # one row per run (attack/mode/workflow/percentage/seed)
summary.csv               # mean and Student-t 95% CI across independent seeds
plots/plume/*.png         # GOM vs LOM, error bars for each metric
plots/plume/*.svg         # vector equivalents, for research reports
plots/traffic/*           # matching traffic figures
```

Each attack/workflow gets **four graphs**: missed-deadline percentage, mean
lateness beyond deadline (seconds), *number of rebinds started*, and mean
successful redeployment duration (seconds). The first three are directly
assigned; the fourth disambiguates the paper's *redeployment time* from the
count of redeployments. CSV also contains communication overhead and other
existing Table I metrics.

Raw event logs can become enormous for 100 seeds. By default `events.jsonl` is
**deleted only after its metrics have been successfully extracted**. Use
`--keep-events` for debugging or audit. CSV and graphs remain after completion.

To resume an interrupted run, supply the **same exact settings** with:

```powershell
uv run python experiments/attack_sweep.py --attacks consistent --workflows plume --seeds 100 --out results/my-sweep --resume
```

For resume to work, the original run must also have used `--out results/my-sweep`.
Completed per-seed rows are not rerun. A changed experiment configuration is
rejected to avoid accidentally combining incomparable runs.

## Interpretation and limitations

The runner is an **experimental harness**, not a trust-defense implementation.
It benchmarks **under attack with no defense**. Final defense comparisons must
rerun the same matrix with the future trust-aware binding plug-in enabled.

The 95% CI uses **one run-level value per seed**, not task instances or messages
as if they were independent observations. A missing mean-redeployment time
(no completed rebinds) is undefined, not zero. It may be absent from that graph.
`physical_attackers`, `attacking_identities`, and `malicious_actions` help verify
what actually happened; Sybil identities are not the same as physical attackers.

The experiment's full-duration result depends on current policy, timing and
attacker implementations. It is **not** guaranteed to reproduce the published
paper exactly; see `docs/deviations.md`. Smoke-test before expensive sweeps.
