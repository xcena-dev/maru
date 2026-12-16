# Deployments

Each deployment uses one backend, `node` or `cxl`.

The two backends differ in who owns the pool memory. With `cxl`, every host maps the shared CXL pool directly. With `node`, each node that holds KV, a GPU node or a memory node, runs one storage service (`maru-storage`) that owns that node's storage; a GPU node uses one store: its DRAM, its local CXL, or a memory node reached over RDMA as its `remote` store.

Run one MaruServer per deployment.

![Three memory pools, with the processes each one runs. CXL memory pool: the vLLM engine on host A and on host B maps one shared CXL pool behind a CXL switch, and the Resource Manager allocates the pool's memory to every host. Local memory pool: vLLM 1 and vLLM 2 map and copy KV to the DRAM or local CXL pool on one GPU node; maru-storage --role gpu runs on the node and owns the pool, and for a local CXL pool, the Resource Manager on the node allocates its memory. RDMA memory pool: the vLLM engine on GPU node A and on GPU node B moves KV over RDMA to the DRAM or CXL pool on a memory node; each GPU node runs maru-storage --role gpu, and the memory node runs maru-storage --role memory, which owns the pool, and, for a CXL pool, the Resource Manager allocates its memory. Every setup runs one MaruServer, maru-server --backend cxl or --backend node, which holds keys and locations only.](../../image/quick_start_setups.png)

| Pool | Who shares it | Start here |
|---|---|---|
| CXL memory pool | Hosts behind one CXL switch, mapping one CXL pool; also CXL-backed LMCache or SGLang | {doc}`Shared CXL <shared_cxl>` (`cxl`) |
| Local memory pool | vLLM engines on one GPU node, in its DRAM or local CXL | {doc}`Quick Start <../quick_start>` (`node`) |
| RDMA memory pool | vLLM engines on several GPU nodes, in a memory node's DRAM or CXL over RDMA | {doc}`Memory Node over RDMA <memory_node>` (`node`, `remote` store) |

The Resource Manager is the central allocator of a CXL pool: Maru processes get their regions of CXL memory from it. Run it only when the pool is CXL.

`maru-server` without `--backend` runs the `cxl` backend. Complete {doc}`../installation` before starting the services.

```{toctree}
:hidden:

Memory Node over RDMA <memory_node>
Shared CXL <shared_cxl>
```
