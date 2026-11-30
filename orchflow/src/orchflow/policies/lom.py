"""``orchestration: {name: lom}`` -- Local Orchestration Mode (Track 1).

The coordinator delegates each task to the peer of the task's cell (with ``slot_locations``,
each slot to the peer of its own cell); that peer picks the devices and runs redeployments
itself, in its own cell (or the ``cells`` nearest cells a requirement asks for). Port of legacy
LOM_Approach.java and peer-node Mobility_LOM.java / xml_task_parser.java.

Redeployment (docs/protocol.md has the full table with legacy file:line references):

    peer -> failed   DEVICE_LEFT        "IP Address [ip] Device has left"  (dropped: it's gone)
    peer -> coord    REDEPLOY_START     "<Task>[k]</Task> Device left"
    peer -> coord    DEVICE_LEFT        "IP Address [ip] Device has left"
                     (peer picks a replacement in its own cell; deploys the artifact)
    peer -> coord    REDEPLOY_DONE      "Redeployment Done [k]"
    peer -> new      START_SERVICE      "Resume Execution" (*)
    new  -> peer     TASK_RESULT        first execution response

(*) commented out in the shipped source (Mobility_LOM.java:800-890), which left the new
device with no way to start; we keep only this one message of that block.

Not ported (hardcoded to the authors' Raspberry Pi testbed): ``Selected_Peer_Node = 1``
and the fixed ``10.103.72.x`` address rewrites -- replaced by the registry.
"""

from __future__ import annotations

from typing import Any

from orchflow.core.interfaces import NodeContext, NodeLogic
from orchflow.core.messages import Message, MsgKind
from orchflow.core.models import COORDINATOR_ID, Device, PeerNode
from orchflow.core.plugins import register
from orchflow.policies.common import (
    CoordinatorBase,
    DeviceLogic,
    Params,
    PeerBase,
    bind_task,
    emit_bound,
    emit_deploy_ended,
    parse_bkey,
    requirement,
    same_service_devices,
    select_device,
    slot_peers,
    start_deploy,
)


class LomCoordinator(CoordinatorBase):
    def __init__(self) -> None:
        super().__init__()
        self.unacked: dict[str, set[str]] = {}  # task -> peers that haven't bound yet

    def on_start(self, ctx: NodeContext) -> None:
        for task in ctx.workflow.topological_order():
            peers = self.task_peers[task.id] = slot_peers(ctx.registry, task)
            self.unacked[task.id] = set(peers.values())
            # each slot goes to the peer of its own cell (one per intersection for traffic)
            for peer_id in sorted(set(peers.values())):
                slots = [s for s, p in sorted(peers.items()) if p == peer_id]
                ctx.send(Message(kind=MsgKind.TASK_DELEGATE, src=ctx.node_id, dst=peer_id,
                                 task_id=task.id, payload={"slots": slots}))

    def on_message(self, ctx: NodeContext, msg: Message) -> None:
        if msg.kind == MsgKind.BIND_ACK and msg.task_id is not None:
            waiting = self.unacked.get(msg.task_id, set())
            waiting.discard(msg.src)
            if not waiting:
                self.mark_ready(ctx, msg.task_id)
        else:
            super().on_message(ctx, msg)


class LomPeer(PeerBase):
    def __init__(self, peer: PeerNode, params: Any) -> None:
        super().__init__(peer, params)
        self.setup_left: dict[str, int] = {}
        self.waiting_rebinds: dict[str, tuple[str, str]] = {}  # rid -> (key, departed device)

    def on_message(self, ctx: NodeContext, msg: Message) -> None:
        if msg.kind == MsgKind.TASK_DELEGATE and msg.task_id is not None:
            self.setup_task(ctx, msg.task_id, msg.payload.get("slots"))
        else:
            super().on_message(ctx, msg)

    def setup_task(self, ctx: NodeContext, task_id: str, slots: list[int] | None = None) -> None:
        """Legacy LOM: the peer parses the delegated workflow and searches its own registry
        (xml_task_parser.Database_Search / Device_Search). ``slots``: the task's parallel
        instances this peer runs (default all)."""
        task = ctx.workflow.task(task_id)
        bound = bind_task(ctx, self.policy(ctx), task, slots)
        self.bindings.update(bound)
        for key, dev in sorted(bound.items()):
            if dev is not None:
                emit_bound(ctx, key, dev)
                if self.in_cell(ctx, dev):  # a device of another cell: at first request
                    self.last_seen.setdefault(dev, ctx.now())
        started = sum(start_deploy(ctx, k, d, rebind_id=None, extra={"task_id": task_id})
                      for k, d in sorted(bound.items()) if d is not None)
        self.setup_left[task_id] = started
        if started == 0:
            self.ack(ctx, task_id)

    def ack(self, ctx: NodeContext, task_id: str) -> None:
        ctx.send(Message(kind=MsgKind.BIND_ACK, src=ctx.node_id, dst=COORDINATOR_ID,
                         task_id=task_id))

    def start_rebind(self, ctx: NodeContext, key: str, failed: str) -> None:
        """Legacy Mobility_LOM.get_device_status_after_2_mins (:348-403) then the
        Alternate_Device_Search block (:541-796)."""
        rid = self.new_rebind_id()
        self.rebinds[rid] = key
        self.emit_rebind_started(ctx, rid, key, failed)
        task_id, _, service, _ = parse_bkey(key)
        common: dict[str, Any] = {"src": ctx.node_id, "task_id": task_id, "rebind_id": rid}
        ctx.send(Message(kind=MsgKind.DEVICE_LEFT, dst=failed,
                         payload={"key": key, "device_id": failed}, **common))
        ctx.send(Message(kind=MsgKind.REDEPLOY_START, dst=COORDINATOR_ID,
                         payload={"key": key}, **common))
        ctx.send(Message(kind=MsgKind.DEVICE_LEFT, dst=COORDINATOR_ID,
                         payload={"key": key, "device_id": failed}, **common))
        self.find_replacement(ctx, rid, key, failed)

    def check_devices(self, ctx: NodeContext) -> None:
        waiting = sorted(self.waiting_rebinds.items())  # before this round adds new ones
        super().check_devices(ctx)
        for rid, (key, failed) in waiting:
            self.find_replacement(ctx, rid, key, failed, retry=True)

    def find_replacement(self, ctx: NodeContext, rid: str, key: str, failed: str,
                         retry: bool = False) -> None:
        """If no device is free, the redeployment stays open and is retried at every check
        (legacy hung; see deviations D9); its messages are the usual 6."""
        task_id, slot, service, _ = parse_bkey(key)
        task = ctx.workflow.task(task_id)
        exclude = same_service_devices(self.bindings, key) | {failed}
        if retry:  # by now we know whether the departed device came back
            exclude.discard(failed)
        # a watched (deployable) service always uses cells: 1, i.e. this peer's own cell
        new = select_device(ctx, self.policy(ctx), task, slot, requirement(task, service),
                            exclude)
        if new is None:
            self.waiting_rebinds[rid] = (key, failed)
            return
        self.waiting_rebinds.pop(rid, None)
        self.take_over(ctx, key, new.id)
        emit_bound(ctx, key, new.id, rid)
        if not start_deploy(ctx, key, new.id, rebind_id=rid, extra={"task_id": task_id}):
            self.finish_rebind(ctx, rid, key, new.id)

    def finish_rebind(self, ctx: NodeContext, rid: str, key: str, new: str) -> None:
        task_id = parse_bkey(key)[0]
        ctx.send(Message(kind=MsgKind.REDEPLOY_DONE, src=ctx.node_id, dst=COORDINATOR_ID,
                         task_id=task_id, rebind_id=rid, payload={"key": key}))
        self.emit_rebind_ended(ctx, rid, new)
        ctx.send(Message(kind=MsgKind.START_SERVICE, src=ctx.node_id, dst=new,
                         task_id=task_id, rebind_id=rid,
                         payload={"key": key, "peer": ctx.node_id}))

    def on_work_done(self, ctx: NodeContext, work_id: str, ok: bool,
                     data: dict[str, Any]) -> None:
        if not work_id.startswith("deploy:"):
            return
        emit_deploy_ended(ctx, ok, data)
        rid, key = data["rebind_id"], data["key"]
        if rid is None:
            self.setup_left[data["task_id"]] -= 1
            if self.setup_left[data["task_id"]] == 0:
                self.ack(ctx, data["task_id"])
        elif rid in self.rebinds:
            # legacy reports "Redeployment Done" after the upload whatever its outcome
            self.finish_rebind(ctx, rid, key, data["device_id"])


@register("orchestration", "lom")
class LomProtocol:
    name = "lom"

    def __init__(self, **params: Any) -> None:
        # legacy LOM peer loop runs every 30 s (Mobility_LOM.java:93); GOM's every 120 s
        self.params = Params(**{"check_interval_s": 30.0, **params})

    def coordinator(self) -> NodeLogic:
        return LomCoordinator()

    def peer(self, peer: PeerNode) -> NodeLogic:
        return LomPeer(peer, self.params)

    def device(self, device: Device) -> NodeLogic:
        return DeviceLogic(device, self.params)
