"""The adversary framework: who attacks, what they lie about, and how they misbehave.

An adversary plug-in (``adversary: {name: ..., params: {...}}`` in the experiment YAML) is
applied ONCE per run, before any node starts, by ``attach``. It returns an ``Attack``:

* ``registry`` -- a copy of the testbed registry with the attackers' lies in it (falsified
  specs / service times, extra Sybil identities). The registry is what honest nodes believe,
  exactly like legacy's ``devices`` table: nothing in it is verified.
* ``roles``    -- per attacking identity, how it behaves (``Role``).
* ``presence`` -- identities whose presence the attacker controls instead of the mobility
  model (whitewashing: identity k exists from k*L to (k+1)*L, then vanishes for good).
* ``wrap``     -- wraps the orchestration protocol so attacking devices run ``AttackerLogic``
  around the honest ``DeviceLogic``. GOM / LOM / peers / the coordinator are untouched.

Everything is a pure function of (experiment, workflow, registry, run seed), so every live
process builds the same attack, the same way they build the same registry.

Malicious acts (``Role.actions``)
---------------------------------
* ``drop``     -- task dropping: a request (sensor read / service run) is not served.
  ``drop_mode`` says how:
    - ``silent``: ignore it, keep heartbeating. Orchflow has no per-request timeout, so the
      instance never completes and nobody notices the device.
    - ``fail``:   answer "failed". The instance fails; still no redeployment.
    - ``vanish``: go dark (no answers, no heartbeats) for ``vanish_s``, then come back with a
      normal DEVICE_JOIN. If the device served a watched (deployable) service, the peer's
      heartbeat timeout fires and Orchflow redeploys -- treating the attack as an ordinary
      departure, which is the repeatable "drop, get redeployed, come back" loop.
  WHEN a request is dropped is the attacker's ``Strategy`` (consistent / intermittent /
  strategic).
* ``falsify``  -- metric falsification: the registry shows better specs and faster service
  times than the device has (``reported``, ``reported_exec_factor``); the device really
  executes ``true_exec_factor`` times slower than an honest one. Matters for QoS-based
  binding (``binding: qos``) and hardware minimums; nearest binding ignores specs.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

import numpy as np

from orchflow.core import plugins
from orchflow.core.events import AttackerAssigned, AttackPerformed
from orchflow.core.interfaces import NodeContext, NodeLogic, OrchestrationProtocol, Registry
from orchflow.core.messages import Message, MsgKind
from orchflow.core.models import Device, DeviceSpecs, Location, PeerNode, Service
from orchflow.core.registry import InMemoryRegistry, offset
from orchflow.core.spec import ExperimentSpec, TaskSpec, WorkflowSpec

Action = Literal["drop", "falsify"]
DropMode = Literal["silent", "fail", "vanish"]
ACTIONS: tuple[Action, ...] = ("drop", "falsify")
DROP_MODES: tuple[DropMode, ...] = ("silent", "fail", "vanish")

# what a falsifying device claims by default: a fast, well-provisioned, fully charged device
DEFAULT_REPORTED = {"cpu_ghz": 3.0, "ram_gb": 8.0, "storage_gb": 64.0, "battery_pct": 100.0,
                    "response_time_s": 0.01}


# =========================================================================== strategies
# WHEN to drop. One object per identity (a fresh identity starts with a fresh history).


class Strategy(Protocol):
    def attack_now(self, rng: np.random.Generator) -> bool: ...


class Always:
    """Consistent attacker: drops every request."""

    def attack_now(self, rng: np.random.Generator) -> bool:
        return True


class Sometimes:
    """Intermittent attacker: drops each request with probability ``p``."""

    def __init__(self, p: float) -> None:
        self.p = p

    def attack_now(self, rng: np.random.Generator) -> bool:
        return bool(rng.random() < self.p)


class UnderThreshold:
    """Strategic attacker: serves the first ``warmup`` requests honestly (to build a good
    record), then drops as often as it can while keeping its drop rate over the last
    ``window`` requests at or below ``max_rate`` -- staying under a detector that flags
    devices whose recent failure rate exceeds ``max_rate``. Deterministic, uses no rng."""

    def __init__(self, warmup: int, max_rate: float, window: int) -> None:
        self.warmup, self.max_rate, self.window = warmup, max_rate, window
        self.seen = 0
        # the previous window-1 decisions: with the current one they make the window
        self.recent: deque[bool] = deque(maxlen=window - 1)

    def attack_now(self, rng: np.random.Generator) -> bool:
        self.seen += 1
        drop = (self.seen > self.warmup
                and sum(self.recent) + 1 <= self.max_rate * self.window)
        self.recent.append(drop)
        return drop


def make_strategy(behaviour: str, *, drop_probability: float, warmup: int, max_rate: float,
                  window: int) -> Callable[[], Strategy]:
    if behaviour == "consistent":
        return Always
    if behaviour == "intermittent":
        if not 0 <= drop_probability <= 1:
            raise ValueError("drop_probability must be between 0 and 1")
        return lambda: Sometimes(drop_probability)
    if behaviour == "strategic":
        if warmup < 0 or window < 1 or not 0 <= max_rate <= 1:
            raise ValueError("need warmup >= 0, window >= 1, 0 <= max_rate <= 1")
        return lambda: UnderThreshold(warmup, max_rate, window)
    raise ValueError(f"behaviour must be consistent | intermittent | strategic, not {behaviour!r}")


# =========================================================================== the attack


@dataclass(frozen=True)
class Presence:
    """The attacker, not the mobility model, decides when this identity exists."""

    join_s: float
    leave_s: float | None = None  # None = stays until the run ends


@dataclass(frozen=True)
class Role:
    attacker: str  # physical attacker (device id) behind this identity
    attack: str  # plug-in name
    actions: frozenset[str]
    drop_mode: DropMode
    vanish_s: float
    strategy: Callable[[], Strategy]
    true_services: tuple[Service, ...] | None = None  # set iff the identity falsifies


@dataclass
class Attack:
    name: str
    registry: InMemoryRegistry
    roles: dict[str, Role] = field(default_factory=dict)
    presence: dict[str, Presence] = field(default_factory=dict)

    def attackers(self) -> list[str]:
        return sorted({r.attacker for r in self.roles.values()})

    def wrap(self, protocol: OrchestrationProtocol) -> OrchestrationProtocol:
        return _AttackedProtocol(protocol, self.roles)


def attach(experiment: ExperimentSpec, workflow: WorkflowSpec, registry: Registry,
           seed: int) -> Attack | None:
    """Apply the experiment's adversary, or None if it has none. Call before building the
    nodes, and use ``attack.registry`` from then on."""
    if experiment.adversary is None:
        return None
    adversary = plugins.create("adversary", experiment.adversary)
    return adversary.apply(registry, workflow, seed)


# =========================================================================== plug-in base


class AdversaryBase:
    """Shared parameters of every adversary plug-in.

    Who attacks
      count / fraction : number of attackers, or a share of the (eligible) devices
                         (default: 10 %, at least one)
      cells            : only devices in these cells are eligible (default: all)
      services         : only devices offering one of these services are eligible (default:
                         all), e.g. [plume_service] to attack the deployed service rather
                         than a fixed sensor
      placement        : ``random`` (seeded per run) or ``near_task`` (the devices nearest
                         ``target_task``, or any of its slots -- the ones nearest binding
                         will actually pick)
      target_task      : default: the first task in the workflow
    What they do
      actions          : any of ``drop``, ``falsify`` (default: [drop])
      drop_mode        : ``silent`` | ``fail`` | ``vanish`` (default: vanish)
      vanish_s         : how long a vanishing attacker stays dark (default 180 s, longer than
                         the 120 s heartbeat timeout so the peer notices)
      reported, reported_exec_factor, true_exec_factor : the falsified figures
    When they drop (sybil / whitewash; the other plug-ins fix it)
      behaviour        : consistent | intermittent | strategic
      drop_probability : intermittent (default 0.3)
      warmup, max_rate, window : strategic (defaults 10, 0.2, 10)
    """

    name = "base"
    default_behaviour = "consistent"

    def __init__(
        self,
        count: int | None = None,
        fraction: float | None = None,
        cells: Sequence[str] | None = None,
        services: Sequence[str] | None = None,
        placement: Literal["random", "near_task"] = "random",
        target_task: str | None = None,
        actions: Sequence[str] = ("drop",),
        drop_mode: DropMode = "vanish",
        vanish_s: float = 180.0,
        reported: dict[str, float] | None = None,
        reported_exec_factor: float = 0.1,
        true_exec_factor: float = 3.0,
        behaviour: str | None = None,
        drop_probability: float = 0.3,
        warmup: int = 10,
        max_rate: float = 0.2,
        window: int = 10,
    ) -> None:
        if count is not None and fraction is not None:
            raise ValueError("give count or fraction, not both")
        if count is not None and count < 0:
            raise ValueError("count must be >= 0")
        if fraction is not None and not 0 <= fraction <= 1:
            raise ValueError("fraction must be between 0 and 1")
        if placement not in ("random", "near_task"):
            raise ValueError("placement must be random | near_task")
        bad = set(actions) - set(ACTIONS)
        if bad or not actions:
            raise ValueError(f"actions must be a non-empty subset of {list(ACTIONS)}")
        if drop_mode not in DROP_MODES:
            raise ValueError(f"drop_mode must be one of {list(DROP_MODES)}")
        if vanish_s <= 0 or reported_exec_factor <= 0 or true_exec_factor <= 0:
            raise ValueError("vanish_s and the exec factors must be > 0")
        self.reported = {**DEFAULT_REPORTED, **(reported or {})}
        DeviceSpecs(**self.reported)  # validate now, not mid-run
        self.count, self.fraction = count, fraction
        self.cells = set(cells) if cells is not None else None
        self.services = set(services) if services is not None else None
        self.placement, self.target_task = placement, target_task
        self.actions = frozenset(actions)
        self.drop_mode: DropMode = drop_mode
        self.vanish_s = vanish_s
        self.reported_exec_factor, self.true_exec_factor = reported_exec_factor, true_exec_factor
        self.strategy = make_strategy(behaviour or self.default_behaviour,
                                      drop_probability=drop_probability, warmup=warmup,
                                      max_rate=max_rate, window=window)

    # ------------------------------------------------------------------ hooks for subclasses
    def identities(self, attacker: Device, registry: Registry, workflow: WorkflowSpec,
                   ) -> list[tuple[Device, Presence | None]]:
        """The identities one attacker uses. Default: just itself, moving like any device."""
        return [(attacker, None)]

    # ------------------------------------------------------------------ helpers
    def target(self, workflow: WorkflowSpec) -> TaskSpec:
        return workflow.task(self.target_task) if self.target_task else workflow.tasks[0]

    def choose(self, registry: Registry, workflow: WorkflowSpec,
               rng: np.random.Generator) -> list[Device]:
        def offers(d: Device) -> bool:
            return (self.services is None
                    or any(s.name in self.services for s in registry.services_of(d.id)))

        eligible = sorted((d for d in registry.devices()
                           if (self.cells is None or d.cell_id in self.cells) and offers(d)),
                          key=lambda d: d.id)
        if self.count is not None:
            n = self.count
        else:
            n = max(1, round((0.1 if self.fraction is None else self.fraction) * len(eligible)))
            if self.fraction == 0:
                n = 0
        n = min(n, len(eligible))
        if self.placement == "near_task":  # nearest any place the task binds (each slot)
            task = self.target(workflow)
            slots = [task.slot_location(i) for i in range(task.parallel_instances)]
            return sorted(eligible, key=lambda d: (min(d.location.distance_m(w) for w in slots),
                                                   d.id))[:n]
        picks = rng.choice(len(eligible), size=n, replace=False) if n else []
        return sorted((eligible[int(i)] for i in picks), key=lambda d: d.id)

    def apply(self, registry: Registry, workflow: WorkflowSpec, seed: int) -> Attack:
        rng = np.random.default_rng([seed, *b"adversary"])
        devices: dict[str, Device] = {d.id: d for d in registry.devices()}
        services: dict[str, list[Service]] = {i: list(registry.services_of(i)) for i in devices}
        roles: dict[str, Role] = {}
        presence: dict[str, Presence] = {}
        for att in self.choose(registry, workflow, rng):
            honest = services[att.id]
            for ident, pres in self.identities(att, registry, workflow):
                svcs = [s.model_copy(update={"id": f"{ident.id}/{s.name}", "device_id": ident.id})
                        for s in honest]
                true: tuple[Service, ...] | None = None
                if "falsify" in self.actions:
                    true = tuple(_scaled(s, self.true_exec_factor) for s in svcs)
                    svcs = [_scaled(s, self.reported_exec_factor) for s in svcs]
                    ident = ident.model_copy(update={"specs": DeviceSpecs(**self.reported)})
                devices[ident.id], services[ident.id] = ident, svcs
                roles[ident.id] = Role(attacker=att.id, attack=self.name, actions=self.actions,
                                       drop_mode=self.drop_mode, vanish_s=self.vanish_s,
                                       strategy=self.strategy, true_services=true)
                if pres is not None:
                    presence[ident.id] = pres
        out = InMemoryRegistry(devices.values(), registry.peers(), registry.cells(),
                               [s for lst in services.values() for s in lst])
        known = {d.id for d in registry.devices()}
        for dev_id in devices:
            if dev_id in presence:
                out.set_available(dev_id, presence[dev_id].join_s <= 0)
            elif dev_id in known:
                out.set_available(dev_id, registry.is_available(dev_id))
        return Attack(name=self.name, registry=out, roles=roles, presence=presence)


def _scaled(svc: Service, factor: float) -> Service:
    return svc.model_copy(update={"execution_time_s": svc.execution_time_s * factor,
                                  "response_time_s": svc.response_time_s * factor})


def identity(attacker: Device, suffix: str, *, location: Location | None = None,
             peer: PeerNode | None = None) -> Device:
    """A new identity of ``attacker`` (a registry row the attacker made up)."""
    update: dict[str, Any] = {"id": f"{attacker.id}-{suffix}",
                              "name": f"{attacker.name} ({suffix})"}
    if location is not None:
        update["location"] = location
    if peer is not None:
        update.update(peer_id=peer.id, cell_id=peer.cell_id)
    return attacker.model_copy(update=update)


def near(location: Location, k: int) -> Location:
    """k metres east of ``location``: distinct but practically co-located identities."""
    return offset(location, float(k), 0.0)


# =========================================================================== node logic


def _is_request(msg: Message) -> bool:
    return ((msg.kind in (MsgKind.DATA_REQUEST, MsgKind.TASK_ASSIGN) and msg.instance is not None)
            or msg.kind == MsgKind.START_SERVICE)


class _TruthRegistry:
    """The attacker's own view: its real (slower) services instead of the ones it reported."""

    def __init__(self, inner: Registry, device_id: str, services: Iterable[Service]) -> None:
        self._inner, self._id, self._services = inner, device_id, list(services)

    def services_of(self, device_id: str) -> Sequence[Service]:
        return list(self._services) if device_id == self._id else self._inner.services_of(device_id)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _TruthContext:
    def __init__(self, ctx: NodeContext, registry: _TruthRegistry) -> None:
        self._ctx, self.registry = ctx, registry

    def __getattr__(self, name: str) -> Any:
        return getattr(self._ctx, name)


RESUME_TIMER = "adversary:resume"


class AttackerLogic:
    """Wraps an honest device's logic. Requests the strategy picks are dropped; everything
    else (heartbeats, joins, the replies it does send) is the honest code, so the attacker
    looks like any other device on the wire."""

    def __init__(self, inner: NodeLogic, device: Device, role: Role) -> None:
        self.inner, self.device, self.role = inner, device, role
        self.strategy = role.strategy()
        self.dark = False  # vanished: deaf and silent until RESUME_TIMER
        self.announced = False

    def _ctx(self, ctx: NodeContext) -> Any:
        if self.role.true_services is None:
            return ctx
        return _TruthContext(ctx, _TruthRegistry(ctx.registry, self.device.id,
                                                 self.role.true_services))

    def _act(self, ctx: NodeContext, action: Literal["drop", "underperform"],
             msg: Message) -> None:
        ctx.emit(AttackPerformed(t=ctx.now(), node=ctx.node_id, device_id=self.device.id,
                                 action=action, task_id=msg.task_id, instance=msg.instance))

    # ------------------------------------------------------------------ NodeLogic
    def on_start(self, ctx: NodeContext) -> None:
        if not self.announced:
            self.announced = True
            ctx.emit(AttackerAssigned(t=ctx.now(), node=ctx.node_id, device_id=self.device.id,
                                      attacker=self.role.attacker, attack=self.role.attack))
        self.dark = False
        self.inner.on_start(self._ctx(ctx))

    def on_message(self, ctx: NodeContext, msg: Message) -> None:
        if self.dark:
            return
        if _is_request(msg):
            if "drop" in self.role.actions and self.strategy.attack_now(ctx.rng):
                self._act(ctx, "drop", msg)
                self._drop(ctx, msg)
                return
            if self.role.true_services is not None:
                self._act(ctx, "underperform", msg)
        self.inner.on_message(self._ctx(ctx), msg)

    def _drop(self, ctx: NodeContext, msg: Message) -> None:
        mode = self.role.drop_mode
        if mode == "fail":
            reply_to = ((msg.payload.get("peer") or self.device.peer_id)
                        if msg.kind == MsgKind.START_SERVICE else msg.src)
            ctx.send(Message(kind=MsgKind.TASK_RESULT, src=ctx.node_id, dst=reply_to,
                             task_id=msg.task_id, instance=msg.instance,
                             rebind_id=msg.rebind_id,
                             payload={"key": msg.payload.get("key"), "ok": False,
                                      "output": None}))
        elif mode == "vanish":
            self.dark = True  # the honest heartbeat timer fires into on_timer and dies there
            ctx.set_timer(RESUME_TIMER, self.role.vanish_s)
        # silent: nothing at all

    def on_timer(self, ctx: NodeContext, name: str, data: dict[str, Any]) -> None:
        if name == RESUME_TIMER:
            self.on_start(ctx)  # back, announcing itself like a device entering the cell
        elif not self.dark:
            self.inner.on_timer(self._ctx(ctx), name, data)

    def on_work_done(self, ctx: NodeContext, work_id: str, ok: bool,
                     data: dict[str, Any]) -> None:
        if not self.dark:
            self.inner.on_work_done(self._ctx(ctx), work_id, ok, data)

    def on_depart(self, ctx: NodeContext, graceful: bool) -> None:
        self.dark = False
        ctx.cancel_timer(RESUME_TIMER)
        self.inner.on_depart(self._ctx(ctx), graceful)


class _AttackedProtocol:
    def __init__(self, inner: OrchestrationProtocol, roles: dict[str, Role]) -> None:
        self.inner, self.roles = inner, roles
        self.name = inner.name

    def coordinator(self) -> NodeLogic:
        return self.inner.coordinator()

    def peer(self, peer: PeerNode) -> NodeLogic:
        return self.inner.peer(peer)

    def device(self, device: Device) -> NodeLogic:
        logic = self.inner.device(device)
        role = self.roles.get(device.id)
        return logic if role is None else AttackerLogic(logic, device, role)
