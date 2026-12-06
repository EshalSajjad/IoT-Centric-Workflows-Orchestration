"""The attacker types (``adversary: {name: ..., params: {...}}``). Shared parameters (who
attacks, drop / falsify, drop mode) are documented on ``AdversaryBase``.

    consistent    every request dropped
    intermittent  each request dropped with probability drop_probability
    strategic     honest warm-up, then drops kept just under a detection threshold
    sybil         one attacker, many simultaneous identities (by default reporting a location
                  next to the target task, so nearest binding picks them)
    whitewash     one attacker, a fresh identity every lifetime_s: the old one vanishes, a
                  "new" device joins with a clean record
"""

from __future__ import annotations

from typing import Any, Literal

from orchflow.adversary.base import AdversaryBase, Presence, identity, near
from orchflow.core.interfaces import Registry
from orchflow.core.models import Device
from orchflow.core.plugins import register
from orchflow.core.spec import WorkflowSpec
from orchflow.policies.common import slot_peer


def _fixed(kwargs: dict[str, Any], behaviour: str) -> dict[str, Any]:
    if kwargs.get("behaviour") not in (None, behaviour):
        raise ValueError(f"this adversary is always {behaviour}; use sybil / whitewash to "
                         "combine identities with another behaviour")
    return {**kwargs, "behaviour": behaviour}


@register("adversary", "consistent")
class Consistent(AdversaryBase):
    name = "consistent"

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**_fixed(kwargs, "consistent"))


@register("adversary", "intermittent")
class Intermittent(AdversaryBase):
    name = "intermittent"

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**_fixed(kwargs, "intermittent"))


@register("adversary", "strategic")
class Strategic(AdversaryBase):
    name = "strategic"

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**_fixed(kwargs, "strategic"))


@register("adversary", "sybil")
class Sybil(AdversaryBase):
    """Each attacker adds ``identities - 1`` made-up devices to the registry (legacy accepted
    any row in the ``devices`` table; registration is unauthenticated here too). They stay for
    the whole run (one machine, no mobility) and all misbehave per ``behaviour``.

    identity_location: ``target`` (default) -- report a location next to the target task, in
    its cell (spread over its slots, e.g. traffic's intersections), so nearest binding prefers
    them; ``attacker`` -- next to the real device."""

    name = "sybil"

    def __init__(self, identities: int = 4,
                 identity_location: Literal["target", "attacker"] = "target",
                 **kwargs: Any) -> None:
        super().__init__(**kwargs)
        if identities < 1:
            raise ValueError("identities must be >= 1")
        if identity_location not in ("target", "attacker"):
            raise ValueError("identity_location must be target | attacker")
        self.n_identities, self.identity_location = identities, identity_location

    def identities(self, attacker: Device, registry: Registry, workflow: WorkflowSpec,
                   ) -> list[tuple[Device, Presence | None]]:
        always = Presence(join_s=0.0)
        out: list[tuple[Device, Presence | None]] = [(attacker, always)]
        task = self.target(workflow)
        for k in range(1, self.n_identities):
            if self.identity_location == "target":  # spread over the task's slots
                slot = (k - 1) % task.parallel_instances
                ident = identity(attacker, f"s{k}", location=near(task.slot_location(slot), k),
                                 peer=slot_peer(registry, task, slot))
            else:
                ident = identity(attacker, f"s{k}", location=near(attacker.location, k))
            out.append((ident, always))
        return out


@register("adversary", "whitewash")
class Whitewash(AdversaryBase):
    """Each attacker uses ``identities`` identities one after another: identity k exists from
    k * lifetime_s to (k+1) * lifetime_s and then vanishes for good (no goodbye); the next
    joins at the same place as a brand-new device. The last one stays until the run ends.
    Identity 0 is the attacker's own registry device; the rest are made up."""

    name = "whitewash"

    def __init__(self, identities: int = 4, lifetime_s: float = 900.0, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        if identities < 1 or lifetime_s <= 0:
            raise ValueError("need identities >= 1 and lifetime_s > 0")
        self.n_identities, self.lifetime_s = identities, lifetime_s

    def identities(self, attacker: Device, registry: Registry, workflow: WorkflowSpec,
                   ) -> list[tuple[Device, Presence | None]]:
        out: list[tuple[Device, Presence | None]] = []
        for k in range(self.n_identities):
            last = k == self.n_identities - 1
            pres = Presence(join_s=k * self.lifetime_s,
                            leave_s=None if last else (k + 1) * self.lifetime_s)
            ident = attacker if k == 0 else identity(attacker, f"w{k}",
                                                     location=near(attacker.location, k))
            out.append((ident, pres))
        return out
