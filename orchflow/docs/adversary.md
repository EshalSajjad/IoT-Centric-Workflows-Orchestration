# Attackers (`adversary:`)

Add an `adversary:` block to any experiment YAML to make some end devices malicious. Without
it, every device is honest and nothing changes. Example: `experiments/attacks/plume_gom_consistent.yaml`.

```yaml
adversary:
  name: consistent        # which attacker type
  params:
    count: 1              # how many attackers (or fraction: 0.1)
    placement: near_task  # where they are
    actions: [drop]       # what they do
    drop_mode: vanish     # how they drop
```

Code: `src/orchflow/adversary/` (`base.py` = framework, `attacks.py` = the types).
Tests: `tests/test_adversary.py`.

## How it works, in short

- The attack is applied once per run, before any node starts. It is a pure function of the
  experiment, the workflow, the testbed and the **run seed**: each seed can pick different
  attackers, and every live process builds the same attack.
- Attacking devices run the honest device code wrapped in `AttackerLogic`. Coordinator, peers,
  GOM and LOM are **unchanged**: they can't tell attackers apart, exactly as in the paper.
- The lies go into the registry, which is what honest nodes believe. In legacy that was the
  `devices` table, and nothing in it is verified.
- Works in both the simulator and the live runtime (`orchflow run`, `orchflow agent`, the dashboard).

## Attacker types (`name`)

| name | when it drops a request |
|---|---|
| `consistent` | always |
| `intermittent` | each request with probability `drop_probability` (default 0.3) |
| `strategic` | honest for the first `warmup` requests (10), then as often as possible while never exceeding `max_rate` (0.2) drops in any `window` (10) of its requests, i.e. just under a failure-rate detector |
| `sybil` | one attacker, `identities` (4) devices at once. The fake ones report a location next to the target task, spread over its slots (traffic's intersections) (`identity_location: target`, the default) or next to the attacker (`attacker`). Registration is unauthenticated, so nearest binding prefers them. They don't move. |
| `whitewash` | one attacker, `identities` (4) devices one after another: each lives `lifetime_s` (900 s), then vanishes for good, and a "new" device joins at the same place with a clean record |

`sybil` and `whitewash` drop according to `behaviour: consistent | intermittent | strategic`
(default consistent), with the same parameters as above.

## Shared parameters

| param | default | meaning |
|---|---|---|
| `count` / `fraction` | 10 % | number of attackers (fraction of eligible devices, at least 1) |
| `cells` | all | only devices in these cells can be attackers |
| `services` | all | only devices offering one of these services can be attackers. In the paper testbed the devices nearest a task are fixed sensors that nobody watches, so a vanishing sensor is never redeployed; use `[plume_service]` / `[traffic_flow_service]` to attack the deployed service |
| `placement` | `random` | `random` (seeded per run) or `near_task`: the devices nearest `target_task` (or any of its slots), i.e. the ones nearest binding actually picks |
| `target_task` | first task | the task `near_task` and Sybil placement aim at |
| `actions` | `[drop]` | `drop` (task dropping) and/or `falsify` (metric falsification) |
| `drop_mode` | `vanish` | see below |
| `vanish_s` | 180 | how long a vanishing attacker stays dark (longer than the 120 s heartbeat timeout) |
| `reported` | fast device | specs a falsifier claims: cpu 3 GHz, 8 GB RAM, 64 GB storage, 100 % battery, 0.01 s response |
| `reported_exec_factor` | 0.1 | claimed service time = honest × this |
| `true_exec_factor` | 3.0 | real service time = honest × this |

### Drop modes

- `silent`: ignore the request and keep sending heartbeats. Orchflow has no per-request
  timeout, so the instance never finishes and the attacker is **never detected or replaced**.
- `fail`: answer "failed". The instance fails, and again nobody is replaced.
- `vanish`: go completely dark for `vanish_s`, then rejoin like a device entering the cell.
  This is the proposal's scenario. If the device served a watched (deployable) service, the
  peer's heartbeat timeout fires and Orchflow **redeploys, treating the attack as a normal
  departure**. Once the attacker is back, nearest binding can pick it again, so the loop repeats.

### Falsification

The registry shows the `reported` specs and the faster service times. The device really runs
`true_exec_factor` times slower than an honest one. This only changes who gets picked under
`binding: qos` (or tasks with hardware minimums). Nearest binding ignores specs, so with
`binding: nearest` a falsifier is just a slower device.

## What gets logged

Two new event types, written only by attackers. They are ground truth for evaluation and
are never seen by honest nodes:

- `attacker_assigned`: once per attacking identity (`device_id`, the physical `attacker`, `attack`)
- `attack_performed`: each malicious act (`action`: `drop` or `underperform`, plus `task_id`, `instance`)

Table I metrics (`orchflow table1`) work unchanged on attack runs. Three extra columns
compare GOM and LOM fairly (Table I's redeployment time ends where legacy said "done": GOM at
the replacement's first response, LOM once it is deployed, before it is started):

- `mean_detection_s`: the device stopped serving (left, or an attacker dropped) until its
  redeployment started
- `mean_recovery_s`: redeployment started until the task's next fully successful instance
- `recovered_rebinds`: redeployments followed by one. Compare with `rebinds` and
  `completed_rebinds`: an attacker picked as the replacement can make a "done" redeployment
  that never recovers the task.

## Smoke numbers (plume, GOM, nearest, 3 seeds × 60 min, not final results)

| setup | missed deadlines | redeployments / run |
|---|---|---|
| no attackers | 28.9 % | 6.0 |
| consistent, 10 % random | 37.2 % | 6.7 |
| consistent, 1 near the task, vanish | 50.6 % | 8.3 |
| consistent, 1 near the task, silent | 67.2 % | 6.0 (never detected) |
| intermittent / strategic, 1 near the task | 43.9 % / 45.0 % | 8.3 |
| sybil, 1 attacker × 4 identities | 100 % | 9.0 |
| whitewash, 1 attacker × 4 identities | 66.7 % | 8.3 |
| falsify only, 1 near the task | 28.9 % | 6.0 (no effect under nearest binding) |
