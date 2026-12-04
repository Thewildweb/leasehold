"""GPU holds: reserve GPUs in Nomad for work that runs outside it.

A hold is a batch job in the environment's GPU node pool that asks for ``nvidia/gpu``
devices and only sleeps for its TTL. While it runs, Nomad places nothing else on those
GPUs, so a person (or a process outside Nomad) can use them. It has the highest GPU
priority (``GPU_PRIORITIES["hold"]``): it preempts lanes, and waits for claims (they are
less than 10 apart, so neither preempts the other). It ends when the sleep ends or with
``release``, which stops and purges the job.

Every GPU job carries ``Meta.gpu_class``; holds also ``owner``, ``purpose`` and
``expires_at``. ``gpu_allocations`` lists what runs on the GPU nodes, with the GPUs each
allocation got.
"""

from __future__ import annotations

import re
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from leasehold import naming
from leasehold.nomad.render import GPU_DEVICE, _ns
from leasehold.spec.models import GPU_PRIORITIES

HOLD_PREFIX = "gpu-hold-"
HOLD_TASK = "hold"
DEFAULT_TTL = timedelta(hours=8)
MAX_TTL = timedelta(days=7)


def _owner_slug(owner: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", owner.lower()).strip("-")[:20].strip("-")
    if not slug:
        raise ValueError(f"owner {owner!r}: needs letters or digits")
    return slug


def hold_job(
    env: str,
    *,
    owner: str,
    count: int,
    ttl: timedelta,
    pool: str,
    image: str,
    model: str | None = None,
    gpu_id: str | None = None,
    purpose: str = "",
    now: datetime | None = None,
    suffix: str | None = None,
) -> dict[str, Any]:
    """The hold's Nomad job (API JSON)."""
    if count < 1:
        raise ValueError("count: at least 1 GPU")
    if not timedelta(minutes=1) <= ttl <= MAX_TTL:
        raise ValueError(f"ttl: between 1m and {MAX_TTL.days}d")
    if gpu_id and count != 1:
        raise ValueError("a hold on one GPU by id has count 1")
    now = now or datetime.now(UTC)
    job_id = f"{HOLD_PREFIX}{_owner_slug(owner)}-{suffix or secrets.token_hex(3)}"
    device: dict[str, Any] = {"Name": GPU_DEVICE, "Count": count}
    constraints = []
    if model:
        constraints.append({"LTarget": "${device.model}", "RTarget": model, "Operand": "="})
    if gpu_id:
        constraints.append({"LTarget": "${device.ids}", "RTarget": gpu_id,
                            "Operand": "set_contains"})  # fmt: skip
    if constraints:
        device["Constraints"] = constraints
    expires = now + ttl
    return {
        "ID": job_id,
        "Name": job_id,
        "Namespace": naming.nomad_namespace(env),
        "Type": "batch",
        "Datacenters": ["*"],
        "NodePool": pool,
        "Priority": GPU_PRIORITIES["hold"],
        "Meta": {
            "leasehold_env": env,
            "gpu_class": "hold",
            "owner": owner,
            "purpose": purpose,
            "expires_at": expires.strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
        "TaskGroups": [
            {
                "Name": HOLD_TASK,
                "Count": 1,
                "RestartPolicy": {"Attempts": 0, "Mode": "fail"},
                "ReschedulePolicy": {"Attempts": 0, "Unlimited": False},
                "Tasks": [
                    {
                        "Name": HOLD_TASK,
                        "Driver": "docker",
                        # No GPU runtime: the task only reserves the devices.
                        "Config": {
                            "image": image,
                            "command": "sleep",
                            "args": [str(int(ttl.total_seconds()))],
                        },
                        "Resources": {"CPU": 20, "MemoryMB": 32, "Devices": [device]},
                        "KillTimeout": _ns(timedelta(seconds=5)),
                    }
                ],
            }
        ],
    }


@dataclass(frozen=True)
class Gpu:
    id: str  # UUID
    model: str
    memory_mib: int | None
    index: int | None  # nvidia-smi's index: position by PCI bus ID on the node

    def __str__(self) -> str:
        mem = f", {self.memory_mib} MiB" if self.memory_mib else ""
        idx = f"index {self.index}, " if self.index is not None else ""
        return f"{self.id} ({idx}{self.model}{mem})"


def node_gpus(node: dict[str, Any]) -> dict[str, Gpu]:
    """The node's ``nvidia/gpu`` instances by UUID."""
    found = []
    for d in (node.get("NodeResources") or {}).get("Devices") or []:
        if f"{d.get('Vendor')}/{d.get('Type')}" != GPU_DEVICE:
            continue
        mem = ((d.get("Attributes") or {}).get("memory") or {}).get("Int")
        for inst in d.get("Instances") or []:
            bus = (inst.get("Locality") or {}).get("PciBusID") or ""
            found.append((bus, inst["ID"], d.get("Name") or "", mem))
    by_bus = sorted(found) if all(b for b, *_ in found) else None
    out = {}
    for bus, uuid, model, mem in found:
        idx = by_bus.index((bus, uuid, model, mem)) if by_bus else None
        out[uuid] = Gpu(uuid, model, mem, idx)
    return out


def alloc_gpu_ids(alloc: dict[str, Any]) -> list[str]:
    """UUIDs of the GPUs an allocation got."""
    out = []
    for task in ((alloc.get("AllocatedResources") or {}).get("Tasks") or {}).values():
        for d in task.get("Devices") or []:
            if f"{d.get('Vendor')}/{d.get('Type')}" == GPU_DEVICE:
                out += d.get("DeviceIDs") or []
    return out


@dataclass(frozen=True)
class GpuAllocation:
    node: str
    namespace: str
    job_id: str
    alloc_id: str
    status: str
    gpu_class: str  # hold, claim, lane; "-" for a job without gpu_class
    owner: str
    purpose: str
    started: datetime | None
    expires_at: str | None
    gpus: list[Gpu]


def _started(alloc: dict[str, Any]) -> datetime | None:
    ns = alloc.get("CreateTime")
    return datetime.fromtimestamp(ns / 1e9, UTC) if ns else None


def gpu_allocations(client: Any, pool: str) -> list[GpuAllocation]:
    """Pending and running allocations on the pool's nodes, with their GPUs."""
    out = []
    for stub in client.pool_nodes(pool):
        node = client.node(stub["ID"]) or {}
        gpus = node_gpus(node)
        for a in client.node_allocations(stub["ID"]):
            if a.get("ClientStatus") not in ("pending", "running"):
                continue
            meta = (a.get("Job") or {}).get("Meta") or {}
            out.append(
                GpuAllocation(
                    node=node.get("Name", stub["ID"][:8]),
                    namespace=a.get("Namespace", ""),
                    job_id=a.get("JobID", ""),
                    alloc_id=a["ID"],
                    status=a["ClientStatus"],
                    gpu_class=meta.get("gpu_class", "-"),
                    owner=meta.get("owner") or meta.get("leasehold_service", ""),
                    purpose=meta.get("purpose") or meta.get("leasehold_component", ""),
                    started=_started(a),
                    expires_at=meta.get("expires_at"),
                    gpus=[gpus.get(i, Gpu(i, "?", None, None)) for i in alloc_gpu_ids(a)],
                )
            )
    return sorted(out, key=lambda x: (x.node, x.gpu_class, x.job_id))


def format_allocations(rows: list[GpuAllocation], now: datetime | None = None) -> list[str]:
    now = now or datetime.now(UTC)
    lines = []
    for r in rows:
        ran = _span(now - r.started) if r.started else "?"
        left = ""
        if r.expires_at:
            end = datetime.strptime(r.expires_at, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
            left = f"  {_span(max(end - now, timedelta(0)))} left"
        gpus = ", ".join(f"{g.model} {g.id}" for g in r.gpus) or "no GPU"
        lines.append(f"{r.node}  {r.gpu_class:<5}  {r.namespace}/{r.job_id}  {r.status}  "
                     f"owner {r.owner or '?'}  {r.purpose or '-'}  {gpus}  "
                     f"for {ran}{left}")  # fmt: skip
    return lines


def _span(d: timedelta) -> str:
    m = int(d.total_seconds()) // 60
    return f"{m // 1440}d{m // 60 % 24}h" if m >= 1440 else f"{m // 60}h{m % 60:02d}m"


def is_hold(job: dict[str, Any] | None) -> bool:
    return bool(job) and (job.get("Meta") or {}).get("gpu_class") == "hold"
