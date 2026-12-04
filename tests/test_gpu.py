from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from leasehold.nomad import Platform, plan, render_job
from leasehold.nomad import gpu as lh_gpu
from leasehold.spec import load_spec
from leasehold.spec.models import Api, Scheduled

FIXTURES = Path(__file__).parent / "fixtures"
SHA = "0123abc"
PLATFORM = Platform(
    registry="ghcr.io/example",
    api_url="http://api:8400",
    kafka_bootstrap="kafka:9092",
    gpu_node_pool="gpu",
)
LANE = {
    "kind": "api",
    "node_class": "gpu",
    "count": {"min": 1, "max": 1},
    "resources": {"cpu": 2000, "memory": 8192},
    "gpu": {
        "count": 1,
        "class": "lane",
        "model": "NVIDIA RTX 2000 Ada Generation",
        "min_memory": "15G",
        "volumes": {"models": "/models"},
        "startup_grace": "5m",
        "service_tags": ["llm-lane", "model=gemma-4-12B", "slots=12"],
    },
}


@pytest.fixture
def spec():
    s = load_spec(FIXTURES / "certwatch" / "service.yml")
    return s.model_copy(update={"components": {**s.components, "lane": Api.model_validate(LANE)}})


def test_gpu_component_job(spec):
    job = render_job(spec, "lane", "prod", SHA, PLATFORM).job
    assert job["Priority"] == 30
    assert job["NodePool"] == "gpu"
    assert job["Meta"]["gpu_class"] == "lane"
    group = job["TaskGroups"][0]
    assert group["Volumes"] == {
        "models": {"Name": "models", "Type": "host", "Source": "models", "ReadOnly": True}
    }
    task = group["Tasks"][0]
    assert task["Config"]["runtime"] == "nvidia"
    assert task["VolumeMounts"] == [
        {"Volume": "models", "Destination": "/models", "ReadOnly": True}
    ]
    assert task["Resources"]["Devices"] == [
        {
            "Name": "nvidia/gpu",
            "Count": 1,
            "Constraints": [
                {
                    "LTarget": "${device.model}",
                    "RTarget": "NVIDIA RTX 2000 Ada Generation",
                    "Operand": "=",
                },
                {"LTarget": "${device.attr.memory}", "RTarget": "15360 MiB", "Operand": ">="},
            ],
        }
    ]
    svc = group["Services"][0]
    assert svc["Tags"][-3:] == ["llm-lane", "model=gemma-4-12B", "slots=12"]
    assert svc["Tags"][0] == "leasehold"
    assert svc["Checks"][0]["CheckRestart"]["Grace"] == 300 * 10**9
    assert group["Update"]["HealthyDeadline"] == 360 * 10**9
    assert group["Update"]["ProgressDeadline"] == 660 * 10**9


def test_components_without_gpu_are_unchanged(spec):
    job = render_job(spec, "worker", "prod", SHA, PLATFORM).job
    assert job["Priority"] == 50 and "NodePool" not in job and "gpu_class" not in job["Meta"]
    task = job["TaskGroups"][0]["Tasks"][0]
    assert "runtime" not in task["Config"] and "Devices" not in task["Resources"]
    group = job["TaskGroups"][0]
    assert group["Services"][0]["Checks"][0]["CheckRestart"]["Grace"] == 60 * 10**9
    assert group["Update"]["HealthyDeadline"] == 180 * 10**9


def test_claim_priority_and_gpu_pool_over_environment_pool(spec):
    claim = Api.model_validate(LANE | {"gpu": {"class": "claim", "count": 2}})
    spec = spec.model_copy(update={"components": {**spec.components, "lane": claim}})
    pool = Platform(**{**PLATFORM.__dict__, "node_pool": "dev"})
    job = render_job(spec, "lane", "dev", SHA, pool).job
    assert job["Priority"] == 85
    assert job["NodePool"] == "gpu"
    assert job["TaskGroups"][0]["Tasks"][0]["Resources"]["Devices"] == [
        {"Name": "nvidia/gpu", "Count": 2}
    ]


def test_environment_without_gpu_pool_leaves_gpu_components_out(spec):
    no_gpu = Platform(**{**PLATFORM.__dict__, "gpu_node_pool": None})
    p = plan([spec], "dev", SHA, no_gpu)
    assert p.skipped_gpu == ["certwatch-lane"]
    assert "certwatch-lane" not in {j.job_id for j in p.jobs}
    assert "certwatch-worker" in {j.job_id for j in p.jobs}
    with pytest.raises(ValueError, match="no GPU node pool"):
        render_job(spec, "lane", "dev", SHA, no_gpu)


def test_gpu_component_may_not_set_priority():
    with pytest.raises(ValidationError, match="priority from gpu.class"):
        Api.model_validate(LANE | {"priority": 60})


def test_gpu_needs_a_class_and_absolute_mounts():
    with pytest.raises(ValidationError):
        Api.model_validate(LANE | {"gpu": {"count": 1}})
    with pytest.raises(ValidationError, match="absolute path"):
        Api.model_validate(LANE | {"gpu": {"class": "lane", "volumes": {"models": "models"}}})


def test_scheduled_gpu_claim_has_no_service_tags():
    base = {"kind": "scheduled", "node_class": "gpu", "schedule": "@daily",
            "resources": {"cpu": 100, "memory": 128}}  # fmt: skip
    ok = Scheduled.model_validate(base | {"gpu": {"class": "claim"}})
    assert ok.job_priority == 85
    with pytest.raises(ValidationError, match="no Nomad service"):
        Scheduled.model_validate(base | {"gpu": {"class": "claim", "service_tags": ["x"]}})


# --- holds -----------------------------------------------------------------------------


NOW = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)


def test_hold_job():
    job = lh_gpu.hold_job(
        "prod", owner="Erik M", count=1, ttl=timedelta(hours=8), pool="gpu",
        image="ghcr.io/example/leasehold-base:abc", gpu_id="GPU-1", purpose="training",
        now=NOW, suffix="a1b2c3",
    )  # fmt: skip
    assert job["ID"] == "gpu-hold-erik-m-a1b2c3"
    assert (job["Namespace"], job["Type"], job["NodePool"]) == ("default", "batch", "gpu")
    assert job["Priority"] == 90
    assert job["Meta"] == {
        "leasehold_env": "prod",
        "gpu_class": "hold",
        "owner": "Erik M",
        "purpose": "training",
        "expires_at": "2026-12-03T20:00:00Z",
    }
    task = job["TaskGroups"][0]["Tasks"][0]
    assert task["Config"] == {
        "image": "ghcr.io/example/leasehold-base:abc",
        "command": "sleep",
        "args": ["28800"],
    }
    assert "runtime" not in task["Config"]
    assert task["Resources"]["Devices"] == [
        {
            "Name": "nvidia/gpu",
            "Count": 1,
            "Constraints": [
                {"LTarget": "${device.ids}", "RTarget": "GPU-1", "Operand": "set_contains"}
            ],
        }
    ]
    assert job["TaskGroups"][0]["RestartPolicy"]["Attempts"] == 0


def test_hold_limits():
    kw = {"owner": "erik", "pool": "gpu", "image": "i", "now": NOW}
    with pytest.raises(ValueError, match="ttl"):
        lh_gpu.hold_job("prod", count=1, ttl=timedelta(days=8), **kw)
    with pytest.raises(ValueError, match="count"):
        lh_gpu.hold_job("prod", count=0, ttl=timedelta(hours=1), **kw)
    with pytest.raises(ValueError, match="count 1"):
        lh_gpu.hold_job("prod", count=2, ttl=timedelta(hours=1), gpu_id="GPU-1", **kw)
    with pytest.raises(ValueError, match="owner"):
        lh_gpu.hold_job("prod", count=1, ttl=timedelta(hours=1), **(kw | {"owner": "!!"}))


def test_hold_priority_does_not_preempt_claims():
    # Nomad preempts only at a priority difference of 10 or more.
    from leasehold.spec.models import GPU_PRIORITIES as P

    assert P["hold"] - P["claim"] < 10
    assert P["claim"] - P["lane"] >= 10 and P["hold"] - P["lane"] >= 10


NODE = {
    "ID": "n1",
    "Name": "big",
    "NodeResources": {
        "Devices": [
            {
                "Vendor": "nvidia",
                "Type": "gpu",
                "Name": "NVIDIA RTX 2000 Ada Generation",
                "Attributes": {"memory": {"Int": 16380, "Unit": "MiB"}},
                "Instances": [{"ID": "GPU-ada", "Locality": {"PciBusID": "00000000:02:00.0"}}],
            },
            {
                "Vendor": "nvidia",
                "Type": "gpu",
                "Name": "NVIDIA GeForce RTX 3060",
                "Attributes": {"memory": {"Int": 12288, "Unit": "MiB"}},
                "Instances": [{"ID": "GPU-3060", "Locality": {"PciBusID": "00000000:01:00.0"}}],
            },
        ]
    },
}


def _alloc(aid, job_meta, gpu_ids, status="running"):
    return {
        "ID": aid,
        "Namespace": "default",
        "JobID": f"job-{aid}",
        "ClientStatus": status,
        "CreateTime": int((NOW - timedelta(hours=2)).timestamp() * 1e9),
        "Job": {"Meta": job_meta},
        "AllocatedResources": {
            "Tasks": {"t": {"Devices": [{"Vendor": "nvidia", "Type": "gpu", "DeviceIDs": gpu_ids}]}}
        },
    }


class FakeNomad:
    def pool_nodes(self, pool):
        assert pool == "gpu"
        return [{"ID": "n1"}]

    def node(self, node_id):
        return NODE

    def node_allocations(self, node_id):
        return [
            _alloc(
                "a1",
                {
                    "gpu_class": "lane",
                    "leasehold_service": "llm-lanes",
                    "leasehold_component": "e4b",
                },
                ["GPU-3060"],
            ),  # fmt: skip
            _alloc(
                "a2",
                {
                    "gpu_class": "hold",
                    "owner": "erik",
                    "purpose": "training",
                    "expires_at": "2026-12-03T20:00:00Z",
                },
                ["GPU-ada"],
            ),  # fmt: skip
            _alloc("a3", {"gpu_class": "claim"}, ["GPU-ada"], status="complete"),
        ]


def test_node_gpus_index_by_pci_bus():
    gpus = lh_gpu.node_gpus(NODE)
    assert gpus["GPU-3060"].index == 0 and gpus["GPU-ada"].index == 1
    assert gpus["GPU-ada"].memory_mib == 16380
    assert "index 1, NVIDIA RTX 2000 Ada Generation" in str(gpus["GPU-ada"])


def test_gpu_allocations_and_listing():
    rows = lh_gpu.gpu_allocations(FakeNomad(), "gpu")
    assert [(r.gpu_class, r.owner, [g.id for g in r.gpus]) for r in rows] == [
        ("hold", "erik", ["GPU-ada"]),
        ("lane", "llm-lanes", ["GPU-3060"]),
    ]
    lines = lh_gpu.format_allocations(rows, now=NOW)
    assert "8h00m left" in lines[0] and "for 2h00m" in lines[0]
    assert "e4b" in lines[1] and "left" not in lines[1]


def test_is_hold():
    assert lh_gpu.is_hold({"Meta": {"gpu_class": "hold"}})
    assert not lh_gpu.is_hold({"Meta": {"gpu_class": "lane"}})
    assert not lh_gpu.is_hold(None)
