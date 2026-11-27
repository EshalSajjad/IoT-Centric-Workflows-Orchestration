# Orchflow (rewrite)

Orchestration and management of IoT-centric distributed workflows: the GOM and LOM
protocols from *Demo: Orchflow* (ICDCS 2024), rebuilt in Python so the same logic runs in a
fast reproducible **simulation** and in a **live** MQTT deployment, with every event logged
so Table I can be regenerated with one command.

> Setup, Table I reproduction and status: see the [repository README](../README.md).
> Contracts explained: [`docs/contracts.md`](docs/contracts.md).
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
workflows/ configs/               YAML inputs: workflows and testbeds
experiments/                       one YAML per run; table1/ = Table I, attacks/ = attack examples
deploy/local                       Docker Compose on one machine
deploy/vm                          multi-VM setup (bootstrap.sh, orchflow_vm.py); Oracle too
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
