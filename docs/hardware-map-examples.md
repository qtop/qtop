# Hardware map examples: distinct architectures

How well `experimental_hardware_map` describes a range of distinct architectures, shown as one
`Map line` per system type. The table is meant primarily to show the shape of those lines; it makes
no statement about any system, site or vendor. System and product names belong to their owners and
only say which hardware a line imitates. The `#` column is each system's rank on the
[TOP500 list of November 2026](https://www.top500.org/lists/top500/2026/11/), published by the TOP500 project and referenced
here for technical discussion only. The field reference is in
[documentation.md](documentation.md#experimental-hardware-map).

The lines are illustrative: the node names are placeholders, and core counts,
NUMA splits and NIC placement come from public descriptions of each system, not
from its scheduler. On a real cluster, check the device and core numbering once
against `nvidia-smi topo -m`, `amd-smi topology`, `xpu-smi topology` or `lstopo`.
`tests/test_hwmap.py` parses every line below.

&#x1F7E2; fits &middot; &#x1F7E1; can be written, but loses or bends something &middot; &#x1F534; cannot be written.
"Before" is the format of 0.9.20261201 before `link=`, cores, cards and NICs.

| # | Before | Now | System | Architecture | What is left |
| --- | --- | --- | --- | --- | --- |
| 7, 26 | &#x1F7E2; | &#x1F7E2; | Eagle, Eos | x86 + 8&times; H100, NVSwitch | |
| 5, 10 | &#x1F7E2; | &#x1F7E2; | JUPITER, Alps | 4&times; GH200 superchips | |
| 2, 6 | &#x1F7E1; | &#x1F7E2; | El Capitan, HPC7 | 4&times; MI300A APU, Infinity Fabric | |
| 14, 27 | &#x1F7E1; | &#x1F7E2; | Lux, MAXIMUS-384 | 8&times; MI355X or MI300X, one NIC per GPU | |
| 3 | &#x1F7E1; | &#x1F7E2; | Frontier | 4&times; MI250X = 8 dies, paired in each package | |
| 4 | &#x1F7E1; | &#x1F7E2; | Aurora | 2&times; Xeon Max + 6&times; GPU Max, 2 tiles each | |
| 24 | &#x1F7E1; | &#x1F7E2; | Horizon | GB200 NVL72: one NVLink domain over 18 nodes | |
| 30 | &#x1F7E1; | &#x1F7E2; | Sunway TaihuLight | SW26010: 4 core groups of 1 management + 64 compute cores | |
| 1 | &#x1F534; | &#x1F7E2; | LineShine | LingKun LX2, 304 cores, CPU only | |
| 85 | &#x1F534; | &#x1F7E1; | Crossroads | Xeon Max with on-package HBM, CPU only | HBM memory modes (flat, cache) |
| 9 | &#x1F534; | &#x1F7E1; | Fugaku | A64FX, 4 core groups of 12, Tofu D 6D torus | torus coordinates, unless node names carry them |

```text
## Eagle, Eos: 8 GPUs on one NVSwitch, 4 per CPU socket, one NIC each
h[001-008]     gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56
## JUPITER, Alps: 4 Grace Hopper superchips, each its own NUMA node, all NVLinked
h[001-008]     gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72
## El Capitan, HPC7: 4 MI300A APUs, each its own NUMA node, Infinity Fabric between all
h[001-008]     gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-95 numa.core=/24
## Lux, MAXIMUS-384: 8 GPUs in an Infinity Fabric mesh, one NIC per GPU
h[001-008]     gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-127 numa.core=/64
## Frontier: 8 dies, 2 per package (card), all linked; one NIC per package
h[001-008]     gpu=0-7 card=/2 link=0-7 numa=/2 nic=/2 core=0-63 numa.core=/16
## Aurora: 12 tiles, 2 per GPU (card), Xe Link between all, 3 GPUs per socket
h[001-008]     gpu=0-11 card=/2 link=0-11 numa=/6 nic=/1 core=0-103 numa.core=/52
## Horizon: GB200 NVL72, the 72 GPUs of 18 nodes share one NVLink domain
h[001-144]     rack=18 gpu=0-3 link=@rack numa=/2 core=0-143 numa.core=/72
## Fugaku: 48 cores in 4 core memory groups; racks of 384 nodes, no torus coordinates
h[0001-0384]   rack=384 core=0-47 numa.core=/12
## Sunway TaihuLight: 4 core groups of 65, x-mpe marks each group's management core
h[0001-1024]   cabinet=1024 supernode=256 core=0-259 numa.core=/65 x-mpe.core=0+65+130+195
## LineShine: 304 cores, here in 4 NUMA domains
h[0001-0064]   core=0-303 numa.core=/76
## Crossroads: 2 sockets of 56 cores, 4 NUMA domains each (SNC4); HBM memory modes not shown
h[0001-0064]   core=0-111 numa.core=/14
```

[hardware-map-examples-systems.md](hardware-map-examples-systems.md) has a line for each of 100
large systems; it is AI-generated and not validated.

Each line describes one node type, so a real map lists each system's own node
names once; the lines above reuse `h[...]` only to keep them short.
