# Synthetic Kubernetes fixtures

These MIT-licensed traces are authored for qtop, not captured from a cluster.
They follow the `kubectl get -o json` List output of:

- `kubectl_nodes.json`: `kubectl get nodes -o json`
- `kubectl_pods.json`: `kubectl get pods --all-namespaces -o json --field-selector=status.phase!=Succeeded,status.phase!=Failed`
- `kueue_workloads.json`: `kubectl get workloads.kueue.x-k8s.io --all-namespaces -o json`

Six nodes: two CPU nodes (one cordoned), an H100 node with the NVIDIA device
plugin and the GPU Feature Discovery product label, an A100 node in MIG mixed
strategy (`nvidia.com/mig-1g.10gb`, `nvidia.com/mig-3g.40gb`), an AMD MI300
node whose kubelet stopped reporting (Ready Unknown), and a GKE TPU v5e node.

The pods cover Running, Pending on a node, Pending without one, terminating,
and one Succeeded pod that the field selector would have dropped. GPU counts
appear in limits only, or in both requests and limits. One init container
requests more CPU than its pod's containers. Two Kueue workloads wait for
admission (they have no pods yet), one is admitted and one finished.

Real-cluster traces are still needed to confirm site variations such as
other device plugins, time-sliced GPUs and very large pod lists.
