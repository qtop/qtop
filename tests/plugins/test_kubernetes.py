## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Tests for the Kubernetes backend's kubectl node, pod and Kueue workload parsing."""

from pathlib import Path

import pytest
from support import nodes_by_name, sample_backend

from qtop_py import testing
from qtop_py.core_api import SchedulerInputError
from qtop_py.plugins.kubernetes import KubernetesBatchSystem, accelerator, cpu_millicores

SAMPLE = Path(__file__).resolve().parent / "kubernetes_samples" / "basic"
TRACES = {"nodes_json": "kubectl_nodes.json", "pods_json": "kubectl_pods.json", "workloads_json": "kueue_workloads.json"}


def backend(tmp_path=None, nodes=None, pods=None, workloads=None, traces=TRACES):
    return sample_backend(KubernetesBatchSystem, SAMPLE, traces, tmp_path, nodes_json=nodes, pods_json=pods, workloads_json=workloads)


def items(*records):
    return {"apiVersion": "v1", "kind": "List", "items": list(records)}


@pytest.mark.parametrize(("quantity", "millicores"), (("4", 4000), ("3500m", 3500), ("0.5", 500), ("15900m", 15900), (2, 2000)))
def test_cpu_quantities(quantity, millicores):
    assert cpu_millicores(quantity) == millicores


@pytest.mark.parametrize("quantity", ("4Gi", "-1", "1e3", "", "m"))
def test_malformed_cpu_quantities_are_scheduler_input_errors(quantity):
    with pytest.raises(SchedulerInputError, match="CPU quantity"):
        cpu_millicores(quantity)


def test_accelerator_resources():
    assert accelerator("nvidia.com/gpu") == ("gpu", "nvidia.com/gpu.product", None)
    assert accelerator("nvidia.com/mig-3g.40gb") == ("gpu", "nvidia.com/gpu.product", "3g.40gb")
    assert accelerator("google.com/tpu")[0] == "tpu" and accelerator("gpu.intel.com/xe") == ("gpu", None, None)
    assert accelerator("nvidia.com/mig-1g.10gb+me") is None and accelerator("memory") is None


def test_pods_are_namespace_slash_pod_jobs_and_waiting_kueue_workloads_are_queued():
    job_ids, users, states, queues = backend().get_jobs_info()
    assert job_ids[:3] == ["ml-team/llm-train-0", "ml-team/llm-train-1", "ml-team/stuck-eval"]
    assert "research/old-job" not in job_ids  # Succeeded, though the field selector would have dropped it
    assert job_ids[-2:] == ["ml-team/job-finetune-9b7e4", "research/job-sweep-3d1f0"]  # not admitted, not finished
    assert dict(zip(job_ids, states)) == {
        "ml-team/llm-train-0": "R",
        "ml-team/llm-train-1": "R",
        "ml-team/stuck-eval": "E",
        "research/notebook-x": "R",
        "research/eval-7": "P",
        "web/frontend-7f9c": "R",
        "kube-system/coredns-5d78": "R",
        "web/batch-etl": "R",
        "ml-team/llm-train-2": "Q",
        "tpu-team/jax-0": "R",
        "ml-team/job-finetune-9b7e4": "Q",
        "research/job-sweep-3d1f0": "Q",
    }
    assert users[0] == "ml-team" and queues[0] == "team-a" and queues[5] == "default"


def test_queues_count_pods_holding_resources_as_running():
    running, queued, queues = backend().get_queues_info()
    assert (running, queued) == (9, 3)
    assert [(q["queue_name"], q["run"], q["queued"]) for q in queues] == [("team-a", 2, 2), ("default", 6, 0), ("research", 1, 1)]


def test_nodes_estimate_cores_from_requests_and_report_accelerators():
    nodes = nodes_by_name(backend())
    h100 = nodes["gpu-h100-1"]
    assert (h100["np"], len(h100["core_job_map"]), h100["state"], h100["cpu_allocation_source"]) == (111, 80, "b", "estimated")
    assert h100["gpu_configured"] == [{"type": "NVIDIA-H100-80GB-HBM3", "count": 8, "device_indices": None, "mig_profile": None, "parent_gpu_uuid": None}]
    assert h100["gpu_used"][0]["count"] == 7  # 4 from limits only, 2, and 1 from the terminating pod
    assert [(b["job_id"], b["count"]) for b in h100["gpu_bindings"]] == [("ml-team/llm-train-0", 4), ("ml-team/llm-train-1", 2), ("ml-team/stuck-eval", 1)]
    assert nodes["cpu-a1"]["np"] == 15 and sorted(set(nodes["cpu-a1"]["core_job_map"].values())) == ["kube-system/coredns-5d78", "web/frontend-7f9c"]
    assert len(nodes["cpu-a1"]["core_job_map"]) == 2  # 500m rounds up to 1; the init container's 1 CPU outweighs 100m
    mig = nodes["gpu-a100-mig-1"]
    assert [(r["mig_profile"], r["count"]) for r in mig["gpu_configured"]] == [("1g.10gb", 14), ("3g.40gb", 2)]
    assert len(mig["core_job_map"]) == 7  # 2500m -> 3, plus the 4 of the pod still starting there
    assert nodes["tpu-v5e-1"]["gpu_configured"][0]["kind"] == "tpu"


def test_node_states():
    nodes = nodes_by_name(backend())
    assert {name: node["state"] for name, node in nodes.items()} == {
        "cpu-a1": "b",
        "cpu-a2": "o",  # cordoned, still running a pod
        "gpu-h100-1": "b",
        "gpu-a100-mig-1": "b",
        "gpu-mi300-1": "d",  # Ready Unknown
        "tpu-v5e-1": "b",
    }


def test_kueue_is_optional():
    without = dict(TRACES)
    del without["workloads_json"]
    job_ids = backend(traces=without).get_jobs_info()[0]
    assert len(job_ids) == 10 and not any(job_id.startswith("research/job-") for job_id in job_ids)


def test_pods_on_unlisted_nodes_and_malformed_lists(tmp_path):
    pod = {"metadata": {"namespace": "a", "name": "p"}, "spec": {"nodeName": "ghost", "containers": [{"resources": {"requests": {"cpu": "2"}}}]}, "status": {"phase": "Running"}}
    nodes = nodes_by_name(backend(tmp_path, nodes=items(), pods=items(pod), workloads=""))
    assert (nodes["ghost"]["np"], nodes["ghost"]["state"]) == (2, "?")
    with pytest.raises(SchedulerInputError, match="not a List"):
        backend(tmp_path, pods={"kind": "Pod"}).get_jobs_info()
    with pytest.raises(SchedulerInputError, match="without a namespace"):
        backend(tmp_path, pods=items({"metadata": {"name": "p"}})).get_jobs_info()


def test_the_sample_meets_the_library_contract(tmp_path):
    testing.check_backend(KubernetesBatchSystem)
    state = testing.check_sample(KubernetesBatchSystem, str(SAMPLE), str(tmp_path))
    assert {job["accounting_state"] for job in state["jobs"]} == {"running", "queued"}


def test_scheduler_auto_never_picks_kubernetes_for_kubectl_alone(monkeypatch):
    from qtop_py.core_errors import SchedulerNotSpecified
    from qtop_py.plugins.slurm import SlurmBatchSystem
    from qtop_py.schedulers import registry

    config = {"signature_commands": {"slurm": "sinfo", "kubernetes": "kubectl"}, "detection_order": ["kubernetes", "slurm"]}
    backends = {"slurm": SlurmBatchSystem, "kubernetes": KubernetesBatchSystem}
    installed = {"kubectl"}
    monkeypatch.setattr(registry.shutil, "which", lambda command: "/usr/bin/" + command if command in installed else None)
    with pytest.raises(SchedulerNotSpecified):  # a CI runner or laptop with kubectl and no scheduler
        registry.auto_get_avail_batch_system(config, backends)
    installed.add("sinfo")
    assert registry.auto_get_avail_batch_system(config, backends) == "slurm"
    assert registry.decide_batch_system("kubernetes", None, "auto", {"slurm": {}, "kubernetes": {}}, backends, config) == "kubernetes"
