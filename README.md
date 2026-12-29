<p align="center">
  <img src="docs/source/image/maru.png" alt="Maru" height="120">
</p>

<h3 align="center">Maru: High-Performance KV Cache Storage Engine on CXL and RDMA Memory Pools</h3>

<p align="center">
  <a href="https://xcena-dev.github.io/maru/"><img src="https://img.shields.io/badge/docs-live-blue" alt="Documentation"></a>
  <a href="https://opensource.org/licenses/Apache-2.0"><img src="https://img.shields.io/badge/License-Apache_2.0-green.svg" alt="License"></a>
</p>

**Maru** is a KV cache storage engine for LLM inference, built on shared memory pools. One engine computes the KV of a prompt and stores it in a shared pool. Other engines load that KV instead of recomputing the prefix.

Maru supports two kinds of pool. A **CXL memory pool** is CXL memory that CXL-attached nodes reach through a CXL switch and map directly. An **RDMA memory pool** is the DRAM, CXL memory or NVMe SSD store of a memory node, which GPU nodes without CXL reach over one-sided RDMA. Engines on one GPU node can also share a DRAM, CXL or local NVMe SSD store that the node owns.

<p align="center">
  <img src="docs/source/image/maru_shared_kv_cache.png" alt="Engine A stores the KV of request 1 in a shared KV cache, and engines B and C load it for requests 2 and 3. The shared KV cache is one of three pools: a CXL memory pool that CXL-attached nodes map directly (cxl), a local memory pool of DRAM or CXL that the engines on one GPU node share (node), or an RDMA memory pool of memory nodes' DRAM or CXL that GPU nodes reach over one-sided RDMA (node with a remote store)">
</p>

| [**Documentation**](https://xcena-dev.github.io/maru/) | [**Quick Start**](docs/source/getting_started/quick_start.md) | [**Deployments**](docs/source/getting_started/deployments/index.md) |

## Why Maru?

- **Shared KV storage** — Engines reuse KV stored in a common pool instead of recomputing the cached prefix. Each engine still loads the KV it needs into its own GPU cache.
- **Local and remote pools** — Workers map a node-owned DRAM or CXL store, or a shared CXL pool, directly. GPU nodes without CXL read and write a memory node's pool with one-sided RDMA through their own staging. MaruServer handles metadata only and never relays KV payloads.
- **Shared capacity** — Engines on a pool reuse one stored KV object. Per-worker GPU caches and transfer buffers stay separate from that storage.
- **vLLM, LMCache and SGLang** — The native vLLM connector (`MaruKVConnector`) supports every backend. LMCache and SGLang use the directly mapped `cxl` backend.

## Architecture

The connector configuration of a vLLM worker selects one backend.

- **Node backend** (`maru_node`) — Each GPU node runs one GPU StorageService (`maru-storage --role gpu`) that owns one store. With `dram` or `local_cxl`, the store is on the GPU node and workers map it and copy to it. With `remote`, the store is a memory node's DRAM or CXL pool, owned by the memory StorageService (`maru-storage --role memory`), and workers reach it over RDMA. MaruServer (`maru-server --backend node`) keeps the Catalog of published keys.
- **`cxl`** — Workers map a shared CXL region directly. MaruServer (`maru-server --backend cxl`) keeps the key registry. LMCache and SGLang use this backend.

The Resource Manager runs only where CXL memory is used (`local_cxl` or `cxl`). See the [Architecture Overview](docs/source/design_doc/architecture_overview.md) and [Node StorageService](docs/source/design_doc/node_storage_service.md) for components, capacity and recovery.

## Quick Start

### Prerequisites

- OS: Ubuntu 24.04 LTS+
- Python: 3.12+
- gcc: 13.3.0+, cmake: 3.28.3+
- [uv](https://docs.astral.sh/uv/) (recommended; `install.sh` falls back to pip)
- For a [path-backed CXL pool](docs/source/getting_started/installation.md#prerequisites), clients open a DAX file by path (for example, `/dev/dax0.0`). Nodes that hold or read the pool over CXL need a DAX device or an emulation environment.
- For node remote storage: an RDMA NIC and compatible NIXL/UCX runtime on GPU workers and memory nodes; see the [NIXL stack instructions](docs/source/getting_started/installation.md#nixl-stack)

```bash
sudo apt-get update
sudo apt-get install -y python3 python3-venv python3-pip git \
    build-essential cmake libnuma-dev

# uv — used for all Python installs below
curl -LsSf https://astral.sh/uv/install.sh | sh
```

### Installation

```bash
git clone https://github.com/xcena-dev/maru
cd maru

uv venv --python 3.12 .venv
source .venv/bin/activate
./install.sh
```

### Choose a setup

<p align="center">
  <img src="docs/source/image/quick_start_setups.png" alt="Three setups, each with one MaruServer as the Catalog. Shared CXL: two nodes map one shared CXL memory through a CXL switch, with one Resource Manager. Node store on one GPU node: two vLLM engines map and copy to one DRAM or local CXL pool that maru-storage owns. Node store with a memory node: the vLLM engine on each GPU node reads and writes the memory node's DRAM or CXL pool over RDMA, and maru-storage on each GPU node exchanges control messages with maru-storage --role memory." width="860">
</p>

| Your setup | Start here |
|---|---|
| vLLM engines on one GPU node sharing its DRAM or local CXL | [Quick Start](docs/source/getting_started/quick_start.md) (node backend) |
| vLLM engines on several GPU nodes sharing a memory node's DRAM or CXL pool over RDMA | [Memory Node over RDMA](docs/source/getting_started/deployments/memory_node.md) (node backend, `remote` store) |
| Nodes attached to the same CXL memory, or CXL-backed LMCache or SGLang | [Shared CXL](docs/source/getting_started/deployments/shared_cxl.md) (`cxl`), or the example below |

For allocator-backed `local_cxl`, StorageService and workers map FD regions through the Resource Manager's Unix socket. Upgrade both before installing an allocator plugin, set the tier's `rm` to `unix:/absolute/path/to/rm.sock`, and omit `dax_path`. See [Allocator plugin deployment](docs/source/design_doc/maru_resource_manager.md#allocator-plugins).

### Shared CXL example

#### 1. Start the Resource Manager

The Resource Manager must be running before any other Maru service that uses CXL.

**Production** — start as a systemd daemon:

```bash
# Default (127.0.0.1:9850)
sudo systemctl start maru-resource-manager

# With custom host/port
sudo systemctl edit maru-resource-manager

[Service]
ExecStart=
ExecStart=/usr/local/bin/maru-resource-manager --host <ip> --port <port>

sudo systemctl restart maru-resource-manager
```

**Development/debugging** — run directly with custom options:

```bash
# Default (127.0.0.1:9850)
sudo maru-resource-manager --log-level debug

# With custom host/port
sudo maru-resource-manager --host <ip> --port <port> --log-level debug
```

The RM listens on TCP by default. Use `--socket PATH` with an absolute path to open a client Unix socket. When an allocator plugin is selected, the RM also opens `<state-dir>/rm.sock` unless a path was given. For the `cxl` backend, MaruServer passes the selected address to workers.

The [RM protocol for FD regions](docs/source/design_doc/maru_resource_manager.md#region-fds) requires an FD-aware client on the same host. In plugin mode, ordinary `ALLOC` requests over TCP or without the FD flag now return `-EOPNOTSUPP` instead of `-ENODEV`. Keep multi-host Shared CXL deployments in DAX mode.

> If you change the RM port, pass the new address to MaruServer with `--rm-address`. For FD regions, give the absolute Unix socket address.

<a id="2-start-the-metadata-server"></a>

#### 2. Start MaruServer

`maru-server` without `--backend` runs the `cxl` backend.

```bash
# Default (127.0.0.1:5555, checks the Resource Manager at 127.0.0.1:9850)
maru-server

# With custom host/port
maru-server --host <ip> --port <port>

# With a remote DAX Resource Manager
maru-server --rm-address <rm-ip>:<rm-port>
```

On one host, run `maru-server --backend cxl` without an RM address. MaruServer asks `127.0.0.1:9850` for the allocation mode. It keeps TCP for DAX or an older RM that omits the mode. For allocator-plugin FD regions it switches to `unix:/var/lib/maru-resourced/rm.sock`. Omit `--dax-path` for FD regions.

StorageService makes the same choice when a `local_cxl` tier omits both `rm` and `dax_path`. An explicit address always wins, even `127.0.0.1:9850`. Automatic FD selection requires both default endpoints to belong to the same RM and report `FD`. If either address differs or several RMs share the host, use `maru-server --rm-address unix:/absolute/path/to/rm.sock` or set the tier's `rm` to that Unix address. Keep an explicit Unix address for earlier FD-aware StorageService or node RM releases.

StorageService retries `NODE_CLAIM` while the RM is down, restarting or busy, including when the configured or selected Unix socket is missing. A missing socket during automatic selection stops startup. Wrong socket types, permission errors and incompatible replies stop startup at either step.

Use FD-aware versions of the RM, MaruServer and MaruHandler on the same host and in the same PID namespace. Workers must also share the RM's hostname for automatic hold cleanup after a crash. LMCache, the native vLLM connector and SGLang keep their existing engine settings. See [Single-host FD setup and errors](docs/source/getting_started/deployments/shared_cxl.md#allocator-plugin-on-one-host).

#### 3. Store and retrieve

```python
from maru import MaruConfig, MaruHandler

config = MaruConfig(
    server_url="tcp://localhost:5555",
    pool_size=1024 * 1024 * 100,  # 100 MiB
)

with MaruHandler(config) as handler:
    data = b"A" * (1024 * 1024)  # 1MB KV chunk

    # 1. Allocate a page in CXL shared memory
    handle = handler.alloc(size=len(data))

    # 2. Copy the payload into the directly mapped CXL page
    handle.buf[:] = data

    # 3. Register the key — only metadata (key → region, offset) is sent
    handler.store(key="example-key", handle=handle)

    # Retrieve: returns a memoryview pointing into CXL memory
    result = handler.retrieve(key="example-key")
    assert result is not None
    assert bytes(result.view[:5]) == b"AAAAA"
```

## vLLM Integration

`MaruKVConnector` is a KV connector that plugs Maru into vLLM directly, without LMCache. vLLM loads it from the `maru_vllm` package, and its settings go in `kv_connector_extra_config`. It requires vLLM v0.14 or later, and asynchronous loads require v0.16 or later.

On the node backend, each engine connects to its GPU node's StorageService socket:

```bash
vllm serve <model> --revision <commit> --kv-transfer-config '{
    "kv_connector": "MaruKVConnector",
    "kv_connector_module_path": "maru_vllm",
    "kv_role": "kv_both",
    "kv_load_failure_policy": "recompute",
    "kv_connector_extra_config": {
        "maru_node": "/run/maru/node.sock",
        "maru_engine_id": "engine-1",
        "maru_cache_namespace": "<model>@<commit>"
    }
}'
```

On `cxl`, each engine connects to MaruServer and allocates its pool in shared CXL (`maru_pool_size`):

```bash
vllm serve <model> --kv-transfer-config '{
    "kv_connector": "MaruKVConnector",
    "kv_connector_module_path": "maru_vllm",
    "kv_role": "kv_both",
    "kv_connector_extra_config": {"maru_server_url": "tcp://localhost:5555", "maru_pool_size": "4G"}
}'
```

See the [vLLM guide](docs/source/integration/vllm.md) for every setting and the supported models.

## LMCache Integration

Maru works as a native [LMCache](https://github.com/LMCache/LMCache) storage backend via the `maru_path` and `maru_pool_size` config fields. Requires LMCache [`5502419`](https://github.com/LMCache/LMCache/commit/550241961be6edae295cd0a374db1e46f96fe388) (2026-04-03) or later. It supports both **P2P KV cache sharing** and **disaggregated prefill** scenarios.

```yaml
# LMCache config
maru_path: "maru://localhost:${MARU_SERVER_PORT}"
maru_pool_size: 4
```

For details on LMCache integration, see the [documentation](https://xcena-dev.github.io/maru/source/integration/lmcache.html).

LMCache uses directly mapped `cxl`. GPU nodes without CXL use the native vLLM connector with `maru_node` and a `dram`, `remote` or `ssd` store.

## Plugins

Maru core is vendor-neutral. Hardware- or vendor-specific behaviour lives in separate packages that register a `maru.handler_plugins` entry point; `MaruHandler` discovers them at construction time and calls their hooks — loading is soft-fail, so a missing or broken plugin never breaks KV-cache operation. Select plugins at runtime with `MARU_PLUGINS` (unset → load all).

```python
# In the plugin package's pyproject.toml
[project.entry-points."maru.handler_plugins"]
my_plugin = "my_pkg.plugin:MyPlugin"
```

A plugin implements any subset of `MaruHandlerPlugin` (`on_init`, `on_batch_retrieve`, `on_close`, `contribute_stats`). See [`maru_handler/plugin.py`](maru_handler/plugin.py) for the interface.

## Tools

`marutop` — a single command (installed with the package) for monitoring and device admin. With no arguments it shows a unified `top`-style view combining physical DAX pools and per-instance usage; subcommands select a focused view or the device admin tool:

```bash
marutop                    # unified live view: DEVICES (pool) + INSTANCES
marutop pool               # physical DAX pool gauges (CSV export with --csv)
marutop usage              # per-instance allocated/used/slack
marutop stats              # per-operation latency/throughput dashboard
marutop device init /dev/dax0.0   # DAX device UUID header: init | show | clear
```

See [`tools/README.md`](tools/README.md) for full options. (The older `python -m tools.pool_monitor` invocations still work via thin shims.)

## License

Copyright 2026 [XCENA Inc.](https://xcena.com) Licensed under the Apache License 2.0.
