<p align="center">
  <img src="docs/source/image/maru.png" alt="Maru" height="120">
</p>

<h3 align="center">Maru: High-Performance KV Cache Storage Engine on CXL and RDMA Memory Pools</h3>

<p align="center">
  <a href="https://xcena-dev.github.io/maru/"><img src="https://img.shields.io/badge/docs-live-blue" alt="Documentation"></a>
  <a href="https://opensource.org/licenses/Apache-2.0"><img src="https://img.shields.io/badge/License-Apache_2.0-green.svg" alt="License"></a>
</p>

**Maru** stores reusable KV cache in shared memory for LLM inference. The native vLLM connector supports the node backend (selected by `maru_node`). Each GPU node serves one store in DRAM, local CXL or remote memory. The directly mapped `cxl` backend also supports LMCache and SGLang.

| Backend | Storage and GPU access | Services |
|---|---|---|
| node, `dram` | Node-owned DRAM, mapped by local workers | MaruServer (`maru-server --backend node`) and GPU StorageService (`maru-storage --role gpu`) |
| node, `local_cxl` | Node-owned CXL, mapped by local workers | MaruServer, GPU StorageService and Resource Manager |
| node, `remote` | GPU ↔ worker staging ↔ RDMA ↔ memory-node DRAM or CXL | MaruServer, GPU StorageService and memory StorageService (`maru-storage --role memory`). Local CXL needs a Resource Manager on the memory host. |
| `cxl` | GPU ↔ directly mapped shared CXL | MaruServer (`maru-server --backend cxl`) and Resource Manager |

KV payloads bypass metadata services. Remote workers issue RDMA READ and WRITE directly through their own registered staging. Memory nodes own the remote pages and publish keys only after COMMIT. Reads do not create cached copies on GPU nodes.

```mermaid
flowchart LR
    W["vLLM worker"] <-.-> C["MaruServer"]
    W <-.-> G["GPU StorageService"]
    G <-.-> M["maru-storage --role memory"]
    M <-.-> C
    W <==>|"GPU copy"| S["worker staging"]
    S <==>|"RDMA READ / WRITE"| P[("memory-node store")]
    M -.->|"map, register, fence"| P
```

Compatible engines reuse keys within the selected store and namespace. GPU-local stores skip new writes when full; memory nodes use a shared LRU. GPU copies and RDMA staging still move bytes. Node components use the same release, and their Catalog is separate from the `cxl` registry.

See [Node StorageService](docs/source/design_doc/node_storage_service.md) for store configuration, capacity and recovery.

## Quick Start

### System Components

Follow the [Quick Start](docs/source/getting_started/quick_start.md) to share KV cache between two vLLM engines on one GPU node using DRAM. See [Deployments](docs/source/getting_started/deployments/index.md) for shared CXL and RDMA setups. The `cxl` example below uses a Resource Manager, MaruServer and a CXL-attached client.

For allocator-backed `local_cxl`, StorageService and workers map FD regions through the Resource Manager's Unix socket. Upgrade both before installing an allocator plugin, set the tier's `rm` to `unix:/absolute/path/to/rm.sock`, and omit `dax_path`. See [Allocator plugin deployment](docs/source/design_doc/maru_resource_manager.md#allocator-plugins).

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

### 1. Start the Resource Manager

The resource manager must be running before any other Maru service.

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

### 2. Start MaruServer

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

Use FD-aware versions of the RM, MaruServer and MaruHandler on the same host and in the same PID namespace. Workers must also share the RM's hostname for automatic hold cleanup after a crash. LMCache, the native vLLM connector and SGLang keep their existing engine settings. See [Single-host FD setup and errors](docs/source/getting_started/deployments/shared_cxl.md#allocator-plugin-on-one-host).

### Basic Usage

```python
from maru import MaruConfig, MaruHandler

config = MaruConfig(
    server_url="tcp://localhost:5555",
    pool_size=1024 * 1024 * 100,  # 100MB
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

## LMCache Integration

Maru works as a native [LMCache](https://github.com/LMCache/LMCache) storage backend via the `maru_path` and `maru_pool_size` config fields. Requires LMCache [`5502419`](https://github.com/LMCache/LMCache/commit/550241961be6edae295cd0a374db1e46f96fe388) (2026-04-03) or later. It supports both **P2P KV cache sharing** and **disaggregated prefill** scenarios.

```yaml
# LMCache config
maru_path: "maru://localhost:${MARU_SERVER_PORT}"
maru_pool_size: 4
```

For details on LMCache integration, see the [documentation](https://xcena-dev.github.io/maru/source/integration/lmcache.html).

LMCache uses directly mapped `cxl`. GPU nodes without CXL use the native vLLM connector with `maru_node` and a `dram` or `remote` store.

## vLLM Integration

`MaruKVConnector` is a KV connector that plugs Maru into vLLM directly, without LMCache. vLLM loads it from the `maru_vllm` package, and its settings go in `kv_connector_extra_config`. Requires vLLM v0.14 or later.

```bash
vllm serve <model> --kv-transfer-config '{
    "kv_connector": "MaruKVConnector",
    "kv_connector_module_path": "maru_vllm",
    "kv_role": "kv_both",
    "kv_connector_extra_config": {"maru_server_url": "tcp://localhost:5555", "maru_pool_size": "4G"}
}'
```

For node-owned stores, configure `maru_node`, `maru_engine_id`, `maru_cache_namespace` and `kv_load_failure_policy="recompute"` as shown in the [vLLM guide](docs/source/integration/vllm.md#node-backend).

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
