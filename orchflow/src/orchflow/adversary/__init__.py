"""Attackers among the end devices. See ``base.py`` for the framework, ``attacks.py`` for
the attacker types. Importing this package registers the ``adversary`` plug-ins."""

from orchflow.adversary import attacks as _attacks  # noqa: F401 (register plug-ins)
from orchflow.adversary.base import Attack, AttackerLogic, Presence, Role, attach

__all__ = ["Attack", "AttackerLogic", "Presence", "Role", "attach"]
