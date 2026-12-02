## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Kubernetes backend, with Kueue: nodes, pods and pending workloads from kubectl get -o json.

qtop runs kubectl with the user's own kubeconfig and RBAC and installs nothing in the cluster.
Pods are jobs, identified as namespace/pod (the namespace and pod labels of dcgm-exporter); the
namespace stands in for the user, and the Kueue LocalQueue (or "default") for the queue. Kueue
Workloads that are not admitted yet have no pods, so they are read separately and shown queued.

Cores are allocated from the pods' CPU requests, in pod order: Kubernetes does not say which cores a
pod runs on, so the placement is estimated. kubernetes_cpu_accounting chooses how (shared or
per_pod), and kubernetes_ignore_pods leaves pods out by regular expression; see qtopconf.yaml. Accelerators come from extended resources:
nvidia.com/gpu and nvidia.com/mig-<profile> (NVIDIA device plugin, with the GPU Feature Discovery
product label as the type), amd.com/gpu, gpu.intel.com/* and google.com/tpu.
"""

import json
import logging
import math
import re
from collections import OrderedDict
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Tuple, cast

from qtop_py.core_api import GenericBatchSystem, SchedulerInputError, open_input
from qtop_py.core_safety import MAX_CORES_PER_NODE

if TYPE_CHECKING:
    from typing import Final

    from qtop_py.core_state_types import ClusterState, Config, GPUResource, JobsInfo, Node, Options, QueuesInfo

logger = logging.getLogger(__name__)

QUEUE_LABEL: "Final" = "kueue.x-k8s.io/queue-name"
DEFAULT_QUEUE: "Final" = "default"
## Extended resource -> accelerator kind, and the node label naming its type.
ACCELERATORS: "Final" = OrderedDict(
    [
        ("nvidia.com/gpu", ("gpu", "nvidia.com/gpu.product")),
        ("amd.com/gpu", ("gpu", "amd.com/gpu.product-name")),
        ("google.com/tpu", ("tpu", "cloud.google.com/gke-tpu-accelerator")),
    ]
)
MIG_RESOURCE: "Final" = re.compile(r"nvidia\.com/mig-([1-9][0-9]*g\.[1-9][0-9]*gb)")
INTEL_GPU: "Final" = re.compile(r"gpu\.intel\.com/(i915|xe)")
CPU_QUANTITY: "Final" = re.compile(r"([0-9]+(?:\.[0-9]+)?)(m?)")
COUNT_QUANTITY: "Final" = re.compile(r"[0-9]{1,6}")
## Pod state letters: Q waits for a node (or for Kueue), P is bound to a node and starting,
## R runs, E terminates; U is the Unknown phase.
JOB_ACCOUNTING: "Final" = {"Q": "queued", "P": "running", "R": "running", "E": "running", "U": "other"}
## kubernetes_cpu_accounting: shared lays a node's CPU requests end to end, so pods smaller than a core
## share one; per_pod gives each pod its own request rounded up to whole cores.
CPU_ACCOUNTING_POLICIES: "Final" = ("shared", "per_pod")


def cpu_millicores(quantity: object) -> int:
    """Return a CPU quantity ("4", "3500m", "0.5") in millicores; anything else is malformed."""
    match = CPU_QUANTITY.fullmatch(str(quantity))
    if not match:
        raise SchedulerInputError("Invalid Kubernetes CPU quantity: %r" % (quantity,))
    value = float(match.group(1))
    return int(math.ceil(value if match.group(2) else value * 1000))


def device_count(quantity: object) -> int:
    """Return an extended-resource count, which Kubernetes keeps whole."""
    if not COUNT_QUANTITY.fullmatch(str(quantity)):
        raise SchedulerInputError("Invalid Kubernetes device count: %r" % (quantity,))
    return int(str(quantity))


def accelerator(resource: str) -> Optional[Tuple[str, Optional[str], Optional[str]]]:
    """Return (kind, type label, MIG profile) of an extended resource, or None if it is no accelerator."""
    if resource in ACCELERATORS:
        kind, label = ACCELERATORS[resource]
        return kind, label, None
    mig = MIG_RESOURCE.fullmatch(resource)
    if mig:
        return "gpu", "nvidia.com/gpu.product", mig.group(1)
    if INTEL_GPU.fullmatch(resource):
        return "gpu", None, None
    return None


def cpu_accounting(config: Mapping[str, Any]) -> str:
    """Return kubernetes_cpu_accounting: shared (the default) or per_pod."""
    KUBERNETES_CPU_ACCOUNTING = config.get("kubernetes_cpu_accounting") or "shared"
    if KUBERNETES_CPU_ACCOUNTING not in CPU_ACCOUNTING_POLICIES:
        raise ValueError("kubernetes_cpu_accounting: expected one of %s" % ", ".join(CPU_ACCOUNTING_POLICIES))
    return str(KUBERNETES_CPU_ACCOUNTING)


def ignored_pod_patterns(config: Mapping[str, Any]) -> "List[re.Pattern[str]]":
    """Return kubernetes_ignore_pods compiled: regular expressions searched in "<owner kind> <namespace>/<name>"."""
    KUBERNETES_IGNORE_PODS = config.get("kubernetes_ignore_pods")
    if KUBERNETES_IGNORE_PODS is None:
        return []
    if not isinstance(KUBERNETES_IGNORE_PODS, list) or not all(isinstance(item, str) and item for item in KUBERNETES_IGNORE_PODS):
        raise ValueError("kubernetes_ignore_pods: expected a list of regular expressions")
    # qtop's YAML subset keeps the quotes of a quoted block-list item; they only protect spaces here
    unquoted = [item[1:-1] if len(item) > 2 and item[0] == item[-1] and item[0] in "'\"" else item for item in KUBERNETES_IGNORE_PODS]
    try:
        return [re.compile(item) for item in unquoted]
    except re.error as error:
        raise ValueError("kubernetes_ignore_pods: %s" % error) from None


def owner_kind(metadata: Mapping[str, Any]) -> str:
    """Return the kind of a pod's controller (DaemonSet, ReplicaSet, Job, StatefulSet, Node for static pods), else Pod."""
    owners = [owner for owner in metadata.get("ownerReferences") or [] if isinstance(owner, dict)]
    owners.sort(key=lambda owner: owner.get("controller") is not True)
    kind = owners[0].get("kind") if owners else None
    return kind if isinstance(kind, str) and kind else "Pod"


def shared_cores(requests: List[Tuple[str, int]]) -> Dict[int, str]:
    """Lay the pods' CPU requests (millicores) end to end; each core goes to the pod with the largest share of it."""
    if sum(millicores for _, millicores in requests) > MAX_CORES_PER_NODE * 1000:
        raise SchedulerInputError("Kubernetes pods request more than %d cores on one node" % MAX_CORES_PER_NODE)
    best: Dict[int, Tuple[int, str]] = {}
    start = 0
    for job_id, millicores in requests:
        end = start + millicores
        for core in range(start // 1000, -(-end // 1000)):
            share = min(end, (core + 1) * 1000) - max(start, core * 1000)
            if share > best.get(core, (0, ""))[0]:
                best[core] = (share, job_id)
        start = end
    return {core: job_id for core, (_, job_id) in sorted(best.items())}


def _resource(kind: str, gpu_type: Optional[str], profile: Optional[str], count: int, job_id: Optional[str] = None) -> "GPUResource":
    record: Dict[str, Any] = {"type": gpu_type, "count": count, "device_indices": None, "mig_profile": profile, "parent_gpu_uuid": None}
    if kind != "gpu":
        record["kind"] = kind
    if job_id is not None:
        record["job_id"] = job_id
    return cast("GPUResource", record)


def _containers_request(spec: Mapping[str, Any]) -> Dict[str, Any]:
    """The pod's effective requests: the sum over containers, or the largest init container if that is more.

    A container with a limit and no request is requested at its limit, as Kubernetes defaults it.
    """

    def requests(container: Mapping[str, Any]) -> Dict[str, Any]:
        resources = container.get("resources") or {}
        return dict(resources.get("limits") or {}, **(resources.get("requests") or {}))

    total: Dict[str, float] = {}
    for container in spec.get("containers") or []:
        for name, quantity in requests(container).items():
            value = cpu_millicores(quantity) if name == "cpu" else device_count(quantity) if accelerator(name) else None
            if value is not None:
                total[name] = total.get(name, 0) + value
    for container in spec.get("initContainers") or []:
        for name, quantity in requests(container).items():
            value = cpu_millicores(quantity) if name == "cpu" else device_count(quantity) if accelerator(name) else None
            if value is not None:
                total[name] = max(total.get(name, 0), value)
    return total


class KubernetesBatchSystem(GenericBatchSystem):
    """Kubernetes backend: nodes, pods as jobs, namespaces as users, Kueue LocalQueues as queues."""

    signature_command = "kubectl"
    auto_detect = False  # kubectl on the PATH (CI runners, laptops) does not mean this is the cluster to show
    experimental = True
    default_commands = {
        "nodes_json": "%(savepath)s/kubectl_nodes%(pid)s.json, kubectl get nodes -o json --request-timeout=30s",
        "pods_json": (
            "%(savepath)s/kubectl_pods%(pid)s.json, kubectl get pods --all-namespaces -o json --field-selector=status.phase!=Succeeded,status.phase!=Failed --request-timeout=30s"
        ),
        "workloads_json": "%(savepath)s/kueue_workloads%(pid)s.json, kubectl get workloads.kueue.x-k8s.io --all-namespaces -o json --request-timeout=30s",
    }
    optional_trace_keys = ("workloads_json",)
    optional_trace_warnings = {"workloads_json": "Kueue workloads unavailable (Kueue not installed or not readable); jobs Kueue holds back are not shown."}
    state_abbreviations = {
        "Q": "queued_of_user",
        "P": "running_of_user",
        "R": "running_of_user",
        "E": "exiting_of_user",
    }
    classic_account_note = "  (users are namespaces; queues are Kueue LocalQueues, else 'default')"

    @staticmethod
    def get_mnemonic() -> str:
        """Return the scheduler name, kubernetes."""
        return "kubernetes"

    @staticmethod
    def check_config(config: "Config") -> None:
        """kubernetes_cpu_accounting is shared or per_pod; kubernetes_ignore_pods lists regular expressions."""
        cpu_accounting(config)
        ignored_pod_patterns(config)

    def __init__(self, scheduler_output_filenames: Dict[str, str], config: "Config", options: "Options") -> None:
        self.nodes_file = scheduler_output_filenames.get("nodes_json", "")
        self.pods_file = scheduler_output_filenames.get("pods_json", "")
        self.workloads_file = scheduler_output_filenames.get("workloads_json", "")
        self.config = config
        self.options = options
        self.cpu_accounting = cpu_accounting(config)
        self.ignored_pods = ignored_pod_patterns(config)

    def get_cluster_state(self, options: "Options") -> "ClusterState":
        """The generic state, with each job's accounting state (pods bound to a node hold resources)."""
        state = super().get_cluster_state(options)
        accounting = {job["id"]: JOB_ACCOUNTING.get(job["state"], "other") for job in self._jobs()}
        for job in state["jobs"]:
            job["accounting_state"] = accounting[job["id"]]
        return state

    def get_jobs_info(self) -> "JobsInfo":
        """Return namespace/pod IDs (and namespace/workload for queued Kueue workloads), namespaces, states and queues."""
        jobs = self._jobs()
        return [job["id"] for job in jobs], [job["user"] for job in jobs], [job["state"] for job in jobs], [job["queue"] for job in jobs]

    def get_queues_info(self) -> "QueuesInfo":
        """Return running and queued jobs per queue; Kubernetes queues have no qtop limit or state."""
        queues: Dict[str, Any] = OrderedDict()
        for job in self._jobs():
            queue = queues.setdefault(job["queue"], {"queue_name": job["queue"], "run": 0, "queued": 0, "lm": "--", "state": "-"})
            queue["run"] += JOB_ACCOUNTING[job["state"]] == "running"
            queue["queued"] += job["state"] == "Q"
        return sum(q["run"] for q in queues.values()), sum(q["queued"] for q in queues.values()), list(queues.values())

    def get_worker_nodes(self, job_ids: List[str], job_queues: List[str], options: "Options") -> "List[Node]":
        """Return nodes with allocatable cores and accelerators; pods take cores (see CPU_ACCOUNTING_POLICIES) and devices in pod order."""
        nodes: Dict[str, Dict[str, Any]] = OrderedDict()
        labels: Dict[str, Mapping[str, Any]] = {}
        for item in self._items(self.nodes_file, "nodes"):
            name, node = self._node(item)
            nodes[name], labels[name] = node, (item.get("metadata") or {}).get("labels") or {}
        used: Dict[str, Dict[Tuple[str, Optional[str], Optional[str]], int]] = {}
        requests: Dict[str, List[Tuple[str, int]]] = {}
        for job in self._jobs():
            host = job["node"]
            if not host or job["state"] == "Q":
                continue
            node = nodes.setdefault(host, OrderedDict([("domainname", host), ("np", 0), ("core_job_map", {}), ("state", "?")]))
            node.setdefault("cpu_allocation_source", "estimated")
            if self.cpu_accounting == "shared":
                requests.setdefault(host, []).append((job["id"], job["millicores"]))
            else:
                first = len(node["core_job_map"])
                node["core_job_map"].update((first + core, job["id"]) for core in range(job["cores"]))
            for resource, count in job["devices"].items():
                kind, label, profile = accelerator(resource) or ("gpu", None, None)
                gpu_type = labels.get(host, {}).get(label) if label else None
                node.setdefault("gpu_bindings", []).append(_resource(kind, gpu_type, profile, count, job["id"]))
                host_used = used.setdefault(host, OrderedDict())
                host_used[(kind, gpu_type, profile)] = host_used.get((kind, gpu_type, profile), 0) + count
        for host, host_requests in requests.items():
            nodes[host]["core_job_map"] = shared_cores(host_requests)
        for host, node in nodes.items():
            node["np"] = max(node["np"], len(node["core_job_map"]))
            if node["np"] > MAX_CORES_PER_NODE:
                raise SchedulerInputError("Kubernetes node %s has more than %d cores" % (host, MAX_CORES_PER_NODE))
            if node["state"] == "-" and node["core_job_map"]:
                node["state"] = "b"
            if host in used:
                node["gpu_used"] = [_resource(kind, gpu_type, profile, count) for (kind, gpu_type, profile), count in used[host].items()]
        logger.info("worker_nodes contains %s entries", len(nodes))
        return self.ensure_worker_nodes_have_qnames(list(nodes.values()), job_ids, job_queues)

    def _node(self, item: Mapping[str, Any]) -> Tuple[str, Dict[str, Any]]:
        metadata, spec, status = item.get("metadata") or {}, item.get("spec") or {}, item.get("status") or {}
        name = metadata.get("name")
        if not isinstance(name, str) or not name:
            raise SchedulerInputError("Kubernetes node without a name")
        allocatable = status.get("allocatable") or {}
        ready = [c.get("status") for c in status.get("conditions") or [] if c.get("type") == "Ready"]
        state = "d" if ready != ["True"] else "o" if spec.get("unschedulable") else "-"
        node: Dict[str, Any] = OrderedDict([("domainname", name), ("np", -(-cpu_millicores(allocatable.get("cpu", "0")) // 1000)), ("core_job_map", {}), ("state", state)])
        node["cpu_allocation_source"] = "estimated"
        labels = metadata.get("labels") or {}
        configured = []
        for resource, quantity in allocatable.items():
            found = accelerator(resource)
            if found and device_count(quantity):
                kind, label, profile = found
                configured.append(_resource(kind, labels.get(label) if label else None, profile, device_count(quantity)))
        if configured:
            node["gpu_configured"] = configured
        return name, node

    def _jobs(self) -> List[Dict[str, Any]]:
        if not hasattr(self, "_parsed_jobs"):
            jobs = [job for job in (self._pod(item) for item in self._items(self.pods_file, "pods")) if job is not None]
            if self.workloads_file:
                jobs += [job for job in (self._workload(item) for item in self._items(self.workloads_file, "workloads")) if job is not None]
            self._parsed_jobs = [job for job in jobs if not self._ignored(job)]
        return self._parsed_jobs

    def _ignored(self, job: Mapping[str, Any]) -> bool:
        """Return True if kubernetes_ignore_pods matches the job's "<owner kind> <namespace>/<name>"."""
        subject = "%s %s" % (job["owner"], job["id"])
        return any(pattern.search(subject) for pattern in self.ignored_pods)

    @staticmethod
    def _identity(item: Mapping[str, Any], what: str) -> Tuple[str, str, Mapping[str, Any]]:
        metadata = item.get("metadata") or {}
        namespace, name = metadata.get("namespace"), metadata.get("name")
        if not isinstance(namespace, str) or not namespace or not isinstance(name, str) or not name:
            raise SchedulerInputError("Kubernetes %s without a namespace and name" % what)
        return namespace, name, metadata

    def _pod(self, item: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
        namespace, name, metadata = self._identity(item, "pod")
        spec, status = item.get("spec") or {}, item.get("status") or {}
        phase = status.get("phase", "Pending")
        if phase in ("Succeeded", "Failed"):  # kept out by the field selector; a -s trace may still have them
            return None
        node = spec.get("nodeName") or ""
        if metadata.get("deletionTimestamp"):
            state = "E"
        elif phase == "Running":
            state = "R"
        elif phase == "Pending":
            state = "P" if node else "Q"
        else:
            state = "U"
        requests = _containers_request(spec)
        millicores = int(requests.pop("cpu", 0))
        if millicores > MAX_CORES_PER_NODE * 1000:
            raise SchedulerInputError("Kubernetes pod %s/%s requests more than %d cores" % (namespace, name, MAX_CORES_PER_NODE))
        labels = metadata.get("labels") or {}
        queue = labels.get(QUEUE_LABEL)
        return {
            "id": "%s/%s" % (namespace, name),
            "user": namespace,
            "state": state,
            "queue": queue if isinstance(queue, str) and queue else DEFAULT_QUEUE,
            "node": node,
            "owner": owner_kind(metadata),
            "millicores": millicores,
            "cores": int(math.ceil(millicores / 1000.0)),
            "devices": OrderedDict((resource, int(count)) for resource, count in requests.items() if count),
        }

    def _workload(self, item: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
        """A Kueue Workload not yet admitted, as a queued job; admitted ones run as pods."""
        namespace, name, _ = self._identity(item, "workload")
        status = item.get("status") or {}
        finished = any(c.get("type") == "Finished" and c.get("status") == "True" for c in status.get("conditions") or [])
        if status.get("admission") or finished:
            return None
        queue = (item.get("spec") or {}).get("queueName")
        return {
            "id": "%s/%s" % (namespace, name),
            "user": namespace,
            "state": "Q",
            "queue": queue or DEFAULT_QUEUE,
            "node": "",
            "owner": "Workload",
            "millicores": 0,
            "cores": 0,
            "devices": {},
        }

    def _items(self, path: str, what: str) -> List[Mapping[str, Any]]:
        """Read the items of a kubectl get -o json List."""
        with open_input(path, "r", encoding="utf-8", errors="replace", options=self.options) as stream:
            text = stream.read()
        if not text.strip():
            return []
        document = json.loads(text)
        items = document.get("items") if isinstance(document, dict) else None
        if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
            raise SchedulerInputError("kubectl %s JSON in %s is not a List with items" % (what, path))
        return items
