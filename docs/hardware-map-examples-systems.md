# Hardware map examples: 100 large systems

> &#x26A0;&#xFE0F; **AI-generated and not validated.** The lines below were written by an AI assistant from
> public descriptions of each architecture. Confirmations and corrections are welcome as pull requests.

This table is meant primarily to show the shape of the `Map line` on a range of real architectures,
from 8-GPU servers to NVL72 racks and CPU-only nodes. It is illustrative only: it makes no statement
about any system, site or vendor, and none of them is affiliated with or endorses qtop. System and
product names belong to their owners and are used only to say which hardware a line imitates.
Source: the systems, their `#` (rank) and the Processor and Accelerator columns come from the
[TOP500 list of November 2026](https://www.top500.org/lists/top500/2026/11/), published by the TOP500 project. The list is
referenced for technical discussion only, quoting the few columns needed to explain each line;
the list, its performance figures and the TOP500 name remain with the TOP500 project, and the
list itself is the reference for any of these facts.
The field reference is in [documentation.md](documentation.md#experimental-hardware-map) and the
architecture overview in [hardware-map-examples.md](hardware-map-examples.md).

- Node names are placeholders made from the system name; each line describes one node type.
- GPUs per node, sockets, NUMA splits and NIC placement are assumptions; the notes name the main ones.
- Device and core indices follow the scheduler's numbering; on a real cluster, check them once against
  `nvidia-smi topo -m`, `amd-smi topology`, `xpu-smi topology` or `lstopo`.
- `tests/test_hwmap.py` parses every line, so each is valid syntax; that says nothing about the hardware.

&#x1F7E2; fits &middot; &#x1F7E1; can be written, but loses or bends something &middot; &#x1F534; cannot be written

| # | Fit | System | Processor | Accelerator | Map line | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | &#x1F7E2; | LineShine | LingKun LX2 304C 1.55GHz | none | `lineshine[01-04] core=0-303 numa.core=/76` | 4 NUMA domains assumed |
| 2 | &#x1F7E2; | El Capitan | AMD 4th Gen EPYC 24C 1.8GHz | AMD Instinct MI300A | `elcapitan[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-95 numa.core=/24` | APU: each its own NUMA node |
| 3 | &#x1F7E2; | Frontier | AMD Optimized 3rd Generation EPYC 64C 2GHz | AMD Instinct MI250X | `frontier[01-04] gpu=0-7 card=/2 link=0-7 numa=/2 nic=/2 core=0-63 numa.core=/16` | 8 dies, 2 per package (card) |
| 4 | &#x1F7E2; | Aurora | Xeon CPU Max 9470 52C 2.4GHz | Intel Data Center GPU Max | `aurora[01-04] gpu=0-11 card=/2 link=0-11 numa=/6 nic=/1 core=0-103 numa.core=/52` | 12 tiles, 2 per GPU (card) |
| 5 | &#x1F7E2; | JUPITER Booster | GH Superchip 72C 3GHz | NVIDIA GH200 Superchip | `jupiterboost[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72` | 4 superchips, each its own NUMA node |
| 6 | &#x1F7E2; | HPC7 | AMD 4th Gen EPYC 24C 1.8GHz | AMD Instinct MI300A | `hpc7[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-95 numa.core=/24` | APU: each its own NUMA node |
| 7 | &#x1F7E2; | Eagle | Xeon Platinum 8480C 48C 2GHz | NVIDIA H100 | `eagle[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 8 | &#x1F7E2; | HPC6 | AMD Optimized 3rd Generation EPYC 64C 2GHz | AMD Instinct MI250X | `hpc6[01-04] gpu=0-7 card=/2 link=0-7 numa=/2 nic=/2 core=0-63 numa.core=/16` | 8 dies, 2 per package (card) |
| 9 | &#x1F7E1; | Supercomputer Fugaku | A64FX 48C 2.2GHz | none | `supercompute[0001-0384] rack=384 core=0-47 numa.core=/12` | 6D torus (Tofu D) coordinates cannot be written |
| 10 | &#x1F7E2; | Alps | NVIDIA Grace 72C 3.1GHz | NVIDIA GH200 Superchip | `alps[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72` | 4 superchips, each its own NUMA node |
| 11 | &#x1F7E2; | LUMI | AMD Optimized 3rd Generation EPYC 64C 2GHz | AMD Instinct MI250X | `lumi[01-04] gpu=0-7 card=/2 link=0-7 numa=/2 nic=/2 core=0-63 numa.core=/16` | 8 dies, 2 per package (card) |
| 12 | &#x1F7E2; | HANGANG | NVIDIA Grace 72C 3.1GHz | NVIDIA GH200 Superchip | `hangang[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72` | 4 superchips, each its own NUMA node |
| 13 | &#x1F7E2; | Leonardo | Xeon Platinum 8358 32C 2.6GHz | NVIDIA A100 SXM4 64 GB | `leonardo[01-04] gpu=0-3 link=0-3 numa=/4 nic=/1 core=0-31 numa.core=/32` | 4 GPUs per node |
| 14 | &#x1F7E2; | Lux | AMD EPYC 9575F 64C 3.3GHz | AMD Instinct MI355X | `lux[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-127 numa.core=/64` | 8 GPUs, Infinity Fabric mesh |
| 15 | &#x1F7E2; | Isambard-AI phase 2 | NVIDIA Grace 72C 3.1GHz | NVIDIA GH200 Superchip | `isambardaiph[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72` | 4 superchips, each its own NUMA node |
| 16 | &#x1F7E2; | Tuolumne | AMD 4th Gen EPYC 24C 1.8GHz | AMD Instinct MI300A | `tuolumne[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-95 numa.core=/24` | APU: each its own NUMA node |
| 17 | &#x1F7E2; | ISEG2 | Xeon Platinum 8468 48C 2.1GHz | NVIDIA H200 SXM5 141 GB | `iseg2[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 18 | &#x1F7E2; | MareNostrum 5 ACC | Xeon Platinum 8460Y+ 32C 2.3GHz | NVIDIA H100 64GB | `marenostrum5[01-04] gpu=0-3 link=0-3 numa=/2 nic=/1 core=0-63 numa.core=/32` | 4 GPUs per node |
| 19 | &#x1F7E2; | Discovery 6 | NVIDIA Grace 72C 3.1GHz | NVIDIA GH200 Superchip | `discovery6[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72` | 4 superchips, each its own NUMA node |
| 20 | &#x1F7E2; | Maximus-02 | Intel Xeon Platinum 8570 56C 4GHz | NVIDIA H200 SXM5 141 GB | `maximus02[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 21 | &#x1F7E2; | ABCI 3.0 | Xeon Platinum 8558 48C 2.1GHz | NVIDIA H200 SXM5 141 GB | `abci30[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 22 | &#x1F7E2; | NIPA(NHN Cloud)-CL-1 | AMD EPYC 9365 36C 3.4GHz | NVIDIA B200 | `nipanhncloud[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-71 numa.core=/36` | HGX: 8 GPUs on NVSwitch |
| 23 | &#x1F7E2; | CHIE-4 | Xeon Platinum 8570 56C 2.1GHz | NVIDIA B200 SXM 180GB | `chie4[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 24 | &#x1F7E2; | Horizon | NVIDIA Grace 72C 3.1GHz | NVIDIA GB200 Superchip | `horizon[01-36] rack=18 gpu=0-3 link=@rack numa=/2 core=0-143 numa.core=/72` | NVL72: one NVLink domain per 18-node rack |
| 25 | &#x1F7E2; | Shaheen III - GPU | NVIDIA Grace 72C 3.1GHz | NVIDIA GH200 Superchip | `shaheeniiigp[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72` | 4 superchips, each its own NUMA node |
| 26 | &#x1F7E2; | Eos NVIDIA DGX SuperPOD | Xeon Platinum 8480C 56C 3.8GHz | NVIDIA H100 | `eosnvidiadgx[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 27 | &#x1F7E2; | MAXIMUS-384 | Intel Xeon Platinum 8570 56C 4GHz | AMD Instinct MI300X | `maximus384[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | 8 GPUs, Infinity Fabric mesh |
| 28 | &#x1F7E2; | SSC-24 | Xeon Gold 6430 32C 2.1GHz | NVIDIA H100 SXM5 80GB | `ssc24[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-63 numa.core=/32` | HGX: 8 GPUs on NVSwitch |
| 29 | &#x1F7E2; | Venado | NVIDIA Grace 72C 3.1GHz | NVIDIA GH200 Superchip | `venado[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72` | 4 superchips, each its own NUMA node |
| 30 | &#x1F7E2; | Sunway TaihuLight | Sunway SW26010 260C 1.45GHz | none | `sunwaytaihul[0001-1024] cabinet=1024 supernode=256 core=0-259 numa.core=/65 x-mpe.core=0+65+130+195` | x-mpe marks the management cores |
| 31 | &#x1F7E2; | CHIE-3 | Xeon Platinum 8480C 56C 2GHz | NVIDIA H100 | `chie3[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 32 | &#x1F7E2; | CEA-HE | GH Superchip 72C 3GHz | NVIDIA GH200 Superchip | `ceahe[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72` | 4 superchips, each its own NUMA node |
| 33 | &#x1F7E2; | CHIE-2 | Xeon Platinum 8480C 56C 2GHz | NVIDIA H100 | `chie2[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 34 | &#x1F7E2; | DAEDALUS | NVIDIA Grace 72C 3.1GHz | NVIDIA GH200 Superchip | `daedalus[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72` | 4 superchips, each its own NUMA node |
| 35 | &#x1F7E2; | PowerEdge XE9680 | Xeon Platinum 8480L 56C 2GHz | NVIDIA H100 80GB | `poweredgexe9[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 36 | &#x1F7E2; | Nano 4 | Xeon Platinum 8480+ 56C 2GHz | NVIDIA H200 SXM5 141 GB | `nano4[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 37 | &#x1F7E2; | Perlmutter | AMD EPYC 7763 64C 2.45GHz | NVIDIA A100 SXM4 40 GB | `perlmutter[01-04] gpu=0-3 link=0-3 numa=/4 nic=/1 core=0-63 numa.core=/64` | 4 GPUs per node |
| 38 | &#x1F7E2; | Njoerd | Xeon Platinum 8462Y+ 32C 2.8GHz | NVIDIA H100 SXM5 80GB | `njoerd[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-63 numa.core=/32` | HGX: 8 GPUs on NVSwitch |
| 39 | &#x1F7E2; | Cassava AI Factory | Xeon Platinum 8558 48C 2.1GHz | NVIDIA H200 SXM5 141 GB | `cassavaaifac[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 40 | &#x1F7E2; | Harpia | AMD EPYC 9354 32C 3.25GHz | NVIDIA H100 SXM5 80GB | `harpia[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-63 numa.core=/32` | HGX: 8 GPUs on NVSwitch |
| 41 | &#x1F7E2; | ABCI-Q | Intel Xeon Platinum 8558 48C 2.1GHz | NVIDIA H100 SXM5 80GB | `abciq[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 42 | &#x1F7E2; | NIPA() | Intel Xeon 6960P 72C 2.7GHz | none | `nipa[01-04] core=0-143 numa.core=/72` | |
| 43 | &#x1F7E2; | NIPA(NHN Cloud)-CL-2 | AMD EPYC 9365 36C 3.4GHz | NVIDIA B200 | `nipanhncloud[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-71 numa.core=/36` | HGX: 8 GPUs on NVSwitch |
| 44 | &#x1F7E2; | El Dorado | AMD 4th Gen EPYC 24C 1.8GHz | AMD Instinct MI300A | `eldorado[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-95 numa.core=/24` | APU: each its own NUMA node |
| 45 | &#x1F7E2; | Arrhenius GPU | NVIDIA Grace 72C 3.1GHz | NVIDIA GH200 Superchip | `arrheniusgpu[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72` | 4 superchips, each its own NUMA node |
| 46 | &#x1F7E2; | Gefion | Xeon Platinum 8480C 56C 2GHz | NVIDIA H100 SXM5 80GB | `gefion[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 47 | &#x1F7E2; | ASPIRE 2B (GPU Partition) | AMD EPYC 9655 96C 2.6GHz | NVIDIA H200 SXM5 141 GB | `aspire2bgpup[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-191 numa.core=/96` | HGX: 8 GPUs on NVSwitch |
| 48 | &#x1F7E2; | Selene | AMD EPYC 7742 64C 2.25GHz | NVIDIA A100 | `selene[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-127 numa.core=/64` | HGX: 8 GPUs on NVSwitch |
| 49 | &#x1F7E2; | LISA | Xeon Platinum 8558 48C 2.1GHz | NVIDIA H100 | `lisa[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 50 | &#x1F7E2; | RIKYU | NVIDIA Grace 72C 3.1GHz | NVIDIA GB200 Superchip | `rikyu[01-36] rack=18 gpu=0-3 link=@rack numa=/2 core=0-143 numa.core=/72` | NVL72: one NVLink domain per 18-node rack |
| 51 | &#x1F7E2; | SuperPOD | Xeon Platinum 8480C 56C 3.8GHz | NVIDIA H100 80GB | `superpod[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 52 | &#x1F7E1; | AI-03 | AMD EPYC 9334 32C 2.7GHz | AMD Instinct MI210 64 GB | `ai03[01-04] gpu=0-7 link=/4 numa=/4 nic=/2 core=0-63 numa.core=/32` | PCIe cards; bridges in groups of 4 assumed |
| 53 | &#x1F7E2; | Explorer-WUS3 | AMD EPYC 7V12 48C 2.45GHz | AMD Instinct MI250X | `explorerwus3[01-04] gpu=0-7 card=/2 link=0-7 numa=/2 nic=/2 core=0-95 numa.core=/24` | 8 dies, 2 per package (card) |
| 54 | &#x1F7E2; | Helios GPU | NVIDIA Grace 72C 3.1GHz | NVIDIA GH200 Superchip | `heliosgpu[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72` | 4 superchips, each its own NUMA node |
| 55 | &#x1F7E2; | Jean Zay H100 | Xeon Platinum 8468 48C 2.1GHz | NVIDIA H100 SXM5 80GB | `jeanzayh100[01-04] gpu=0-3 link=0-3 numa=/2 nic=/1 core=0-95 numa.core=/48` | 4 GPUs per node |
| 56 | &#x1F7E2; | FPT AI Factory Japan | Xeon Platinum 8558 48C 2.1GHz | NVIDIA H200 SXM5 141 GB | `fptaifactory[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 57 | &#x1F7E2; | EYAS | Intel Xeon Platinum 8568Y+ 48C 2.3GHz | NVIDIA H200 SXM5 141 GB | `eyas[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 58 | &#x1F7E2; | Miyabi-G | Grace Hopper Superchip 72C 3GHz | none listed (GH200) | `miyabig[01-04] gpu=0 numa=/1 nic=/1 core=0-71 numa.core=/72` | 1 superchip per node |
| 59 | &#x1F7E2; | FPT AI Factory Vietnam | Xeon Platinum 8462Y+ 32C 2.8GHz | NVIDIA H100 SXM5 80GB | `fptaifactory[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-63 numa.core=/32` | HGX: 8 GPUs on NVSwitch |
| 60 | &#x1F7E2; | ISEG | Xeon Platinum 8468 48C 2.1GHz | NVIDIA H100 SXM5 80 GB | `iseg[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 61 | &#x1F7E2; | Adastra | AMD Optimized 3rd Generation EPYC 64C 2GHz | AMD Instinct MI250X | `adastra[01-04] gpu=0-7 card=/2 link=0-7 numa=/2 nic=/2 core=0-63 numa.core=/16` | 8 dies, 2 per package (card) |
| 62 | &#x1F7E2; | Ubilink | Xeon Platinum 8462Y+ 32C 2.8GHz | NVIDIA H100 80GB | `ubilink[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-63 numa.core=/32` | HGX: 8 GPUs on NVSwitch |
| 63 | &#x1F7E2; | Reindeer | Xeon Platinum 8480C 48C 2GHz | NVIDIA H200 | `reindeer[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 64 | &#x1F7E2; | JUWELS Booster Module | AMD EPYC 7402 24C 2.8GHz | NVIDIA A100 | `juwelsbooste[01-04] gpu=0-3 link=0-3 numa=/2 nic=/1 core=0-47 numa.core=/24` | 4 GPUs per node |
| 65 | &#x1F7E2; | Sunrise | AMD EPYC 9575F 64C 3.3GHz | AMD Instinct MI355X | `sunrise[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-127 numa.core=/64` | 8 GPUs, Infinity Fabric mesh |
| 66 | &#x1F7E2; | Israel-1 | Xeon Platinum 8480+ 56C 2GHz | NVIDIA H100 | `israel1[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 67 | &#x1F7E2; | ASUS HGX H200 | Xeon Platinum 8558 48C 2.1GHz | NVIDIA H200 | `asushgxh200[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 68 | &#x1F7E2; | MareNostrum 5 GPP | Xeon Platinum 03H-LC 56C 1.7GHz | none | `marenostrum5[01-04] core=0-111 numa.core=/56` | |
| 69 | &#x1F7E2; | TSUBAME4.0 | AMD EPYC 9654 96C 3.55GHz | NVIDIA H100 SXM5 94GB | `tsubame40[01-04] gpu=0-3 link=0-3 numa=/2 nic=/1 core=0-191 numa.core=/96` | 4 GPUs per node |
| 70 | &#x1F7E2; | SAKURAONE CYD | Intel Xeon 6960P 72C 2.7GHz | NVIDIA B200 SXM 180GB | `sakuraonecyd[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-143 numa.core=/72` | HGX: 8 GPUs on NVSwitch |
| 71 | &#x1F7E2; | Zenith | AMD EPYC 9575F 64C 3.3GHz | AMD Instinct MI355X | `zenith[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-127 numa.core=/64` | 8 GPUs, Infinity Fabric mesh |
| 72 | &#x1F7E2; | Shaheen III - CPU | AMD EPYC 9654 96C 2.4GHz | none | `shaheeniiicp[01-04] core=0-191 numa.core=/24` | NPS4 assumed |
| 73 | &#x1F7E2; | HPC5 | Xeon Gold 6252 24C 2.1GHz | NVIDIA Tesla V100 | `hpc5[01-04] gpu=0-3 link=0-3 numa=/2 nic=/1 core=0-47 numa.core=/24` | 4 GPUs per node |
| 74 | &#x1F7E2; | VISION | Xeon Platinum 8480C 56C 3.8GHz | NVIDIA HGX H200 141GB | `vision[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 75 | &#x1F7E2; | SAKURAONE | Xeon Platinum 8580 60C 2GHz | NVIDIA H100 SXM5 80GB | `sakuraone[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-119 numa.core=/60` | HGX: 8 GPUs on NVSwitch |
| 76 | &#x1F7E2; | cluster A | Xeon Platinum 8558P 48C 2.7GHz | NVIDIA HGX B200 | `clustera[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 77 | &#x1F7E2; | Cluster B | Xeon Platinum 8562Y+ 32C 2.8GHz | NVIDIA HGX B200 | `clusterb[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-63 numa.core=/32` | HGX: 8 GPUs on NVSwitch |
| 78 | &#x1F7E2; | Viper-GPU | AMD Instinct MI300A 24C 1.8GHz | AMD Instinct MI300A | `vipergpu[01-04] gpu=0-1 link=0-1 numa=/1 nic=/1 core=0-47 numa.core=/24` | APU: each its own NUMA node; 2 per node assumed |
| 79 | &#x1F7E2; | Sejong | AMD EPYC 7742 64C 2.25GHz | NVIDIA A100 | `sejong[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-127 numa.core=/64` | HGX: 8 GPUs on NVSwitch |
| 80 | &#x1F7E2; | Helma | AMD EPYC 9554 64C 3.1GHz | NVIDIA H200 SXM5 141 GB | `helma[01-04] gpu=0-3 link=0-3 numa=/2 nic=/1 core=0-127 numa.core=/64` | 4 GPUs per node |
| 81 | &#x1F7E2; | kakaocloud | AMD EPYC 7763 64C 2.45GHz | NVIDIA A100 80GB | `kakaocloud[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-127 numa.core=/64` | HGX: 8 GPUs on NVSwitch |
| 82 | &#x1F7E2; | MUSICA Phase 1 | AMD EPYC 9654 96C 2.4GHz | NVIDIA H100 SXM5 94GB | `musicaphase1[01-04] gpu=0-3 link=0-3 numa=/2 nic=/1 core=0-191 numa.core=/96` | 4 GPUs per node |
| 83 | &#x1F7E2; | Hunter | AMD 4th Gen EPYC 24C 1.8GHz | AMD Instinct MI300A | `hunter[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-95 numa.core=/24` | APU: each its own NUMA node |
| 84 | &#x1F7E2; | Voyager-EUS2 | AMD EPYC 7V12 48C 2.45GHz | NVIDIA A100 80GB | `voyagereus2[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 85 | &#x1F7E1; | Crossroads | Xeon CPU Max 9480 56C 1.9GHz | none | `crossroads[01-04] core=0-111 numa.core=/14` | HBM memory modes cannot be written; SNC4 assumed |
| 86 | &#x1F7E2; | PITAGORA | Xeon Gold 6548Y+ 32C 2.5GHz | NVIDIA H100 | `pitagora[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-63 numa.core=/32` | HGX: 8 GPUs on NVSwitch |
| 87 | &#x1F7E2; | Setonix - GPU | AMD Optimized 3rd Generation EPYC 64C 2GHz | AMD Instinct MI250X | `setonixgpu[01-04] gpu=0-7 card=/2 link=0-7 numa=/2 nic=/2 core=0-63 numa.core=/16` | 8 dies, 2 per package (card) |
| 88 | &#x1F7E2; | Discovery 5 | AMD EPYC 7543 32C 2.8GHz | NVIDIA A100 SXM4 40 GB | `discovery5[01-04] gpu=0-3 link=0-3 numa=/4 nic=/1 core=0-31 numa.core=/32` | 4 GPUs per node |
| 89 | &#x1F7E2; | Polaris | AMD EPYC 7532 32C 2.4GHz | NVIDIA A100 SXM4 40 GB | `polaris[01-04] gpu=0-3 link=0-3 numa=/4 nic=/2 core=0-31 numa.core=/32` | 4 GPUs per node |
| 90 | &#x1F7E2; | SSC-21 | AMD EPYC 7543 32C 2.8GHz | NVIDIA A100 80GB | `ssc21[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-63 numa.core=/32` | HGX: 8 GPUs on NVSwitch |
| 91 | &#x1F7E2; | Portage | AMD 4th Gen EPYC 24C 1.8GHz | AMD Instinct MI300A | `portage[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-95 numa.core=/24` | APU: each its own NUMA node |
| 92 | &#x1F7E2; | Mary Coombs | Xeon Gold 6448Y 32C 2.1GHz | NVIDIA H100 SXM5 80GB | `marycoombs[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-63 numa.core=/32` | HGX: 8 GPUs on NVSwitch |
| 93 | &#x1F7E2; | rzAdams | AMD 4th Gen EPYC 24C 1.8GHz | AMD Instinct MI300A | `rzadams[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-95 numa.core=/24` | APU: each its own NUMA node |
| 94 | &#x1F7E2; | Capella | AMD EPYC 9334 32C 2.7GHz | NVIDIA H100 SXM5 94GB | `capella[01-04] gpu=0-3 link=0-3 numa=/2 nic=/1 core=0-63 numa.core=/32` | 4 GPUs per node |
| 95 | &#x1F7E2; | HPE ProLiant Compute XD685 | AMD EPYC 9455 48C 3.15GHz | NVIDIA H200 SXM5 141 GB | `hpeproliantc[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-95 numa.core=/48` | HGX: 8 GPUs on NVSwitch |
| 96 | &#x1F7E2; | Frontera | Xeon Platinum 8280 28C 2.7GHz | none | `frontera[01-04] core=0-55 numa.core=/28` | |
| 97 | &#x1F7E2; | Roihu-G | GH Superchip 72C 3GHz | NVIDIA GH200 Superchip | `roihug[01-04] gpu=0-3 link=0-3 numa=/1 nic=/1 core=0-287 numa.core=/72` | 4 superchips, each its own NUMA node |
| 98 | &#x1F7E2; | Yep1 | Xeon Platinum 8480C 56C 3.8GHz | NVIDIA H100 SXM5 80 GB | `yep1[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 99 | &#x1F7E2; | BioHive-2 | Xeon Platinum 8480C 56C 2GHz | NVIDIA H100 | `biohive2[01-04] gpu=0-7 link=0-7 numa=/4 nic=/1 core=0-111 numa.core=/56` | HGX: 8 GPUs on NVSwitch |
| 100 | &#x1F7E2; | CEA-HF | AMD EPYC 7763 64C 2.45GHz | none | `ceahf[01-04] core=0-127 numa.core=/64` | |

> &#x26A0;&#xFE0F; **AI-generated and not validated.** The lines above were written by an AI assistant from
> public descriptions of each architecture. Confirmations and corrections are welcome as pull requests.
