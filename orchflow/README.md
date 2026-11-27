# Orchflow (rewrite)

Orchestration and management of IoT-centric distributed workflows: the GOM and LOM
protocols from *Demo: Orchflow* (ICDCS 2024), rebuilt in Python so the same logic runs in a
fast reproducible **simulation** and in a **live** MQTT deployment, with every event logged
so Table I can be regenerated with one command.

> Status: GOM/LOM, the simulator, the live MQTT runtime, Table I metrics and the live
> dashboard are in. Next: paper-shaped testbed, attackers, trust engine.
> Plan: `PLAN_v2.pdf`. Contracts explained: [`docs/contracts.md`](docs/contracts.md).
> Differences from the legacy code and the paper: [`docs/deviations.md`](docs/deviations.md).

## Layout
```
src/orchflow/core/          shared building blocks (contract): models, specs, messages, events, interfaces, fakes
src/orchflow/policies/      Track 1: GOM / LOM logic, binding policies
src/orchflow/runtime/sim/   Track 2: SimPy runtime
src/orchflow/metrics/       Track 2: event log -> Table I
src/orchflow/runtime/live/  Track 3: MQTT runtime
src/orchflow/cli.py         Track 3: `orchflow` command
src/orchflow/viz/           live dashboard: workflow monitor, incident map, ALOHA plume
src/orchflow/adversary/     attackers among the devices (docs/adversary.md)
workflows/ configs/ experiments/   YAML inputs (examples included)
deploy/local  deploy/oracle        Docker Compose / Oracle VM setup
docs/                       contracts, protocol, deviations, decisions
tests/                      contract tests (+ each track's tests)
```

## Quickstart
```
uv sync --all-extras
uv run pytest -q
uv run orchflow plugins
```
(Python 3.11+; 3.12 recommended. Without uv: `python -m venv .venv`, then
`pip install -e ".[sim,live,analysis,dev]"`.)

## Common commands
```
orchflow run experiments/table1/plume_gom_exponential.yaml   # sim, seeds from the YAML
orchflow table1 results/<run folder printed by run>          # Table I with 95% CIs -> table1.csv
orchflow dashboard experiments/demo_dashboard.yaml           # live demo, http://localhost:8050
orchflow dashboard experiments/demo_dashboard.yaml --broker HOST:1883   # watch a distributed run
orchflow agent EXPERIMENT.yaml --nodes coord|peers|devices --broker HOST:1883   # one live process
```

Agents and contributors: read [`AGENTS.md`](AGENTS.md).
