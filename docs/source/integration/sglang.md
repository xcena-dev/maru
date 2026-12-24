# SGLang HiCache

## Overview

Maru integrates with SGLang's **Hierarchical Cache (HiCache)** as an L3 storage backend. HiCache organizes KV cache in three tiers:

| Tier | Storage | Managed by |
|------|---------|------------|
| L1 | GPU VRAM | SGLang |
| L2 | Host DRAM | SGLang |
| **L3** | **CXL Shared Memory** | **Maru** |

When GPU memory pressure triggers eviction, KV pages flow down: L1 → L2 → L3. On cache hit, pages flow back up. In this guide the Maru adapter uses the directly mapped `cxl` backend, so SGLang instances on the same node can reuse the shared L3 without a P2P network payload transfer. Cache hits still copy bytes from CXL to host DRAM and then to GPU memory. See the {doc}`vLLM guide <vllm>` for the node backend (selected by `maru_node`) and its remote stores.

For {ref}`single-host FD regions <cxl-fd-setup>`, run `maru-server` to select the default RM socket automatically. For multiple RMs or a different TCP or socket address, pass `--rm-address unix:/absolute/path/to/rm.sock`. Keep `maru_server_url` and the HiCache settings unchanged. For a socket permission error, check the RM's `--socket-group`. Multi-host CXL switches require DAX.

## Prerequisites

**SGLang** — requires the write-through idle fix [`079a1fd`](https://github.com/sgl-project/sglang/commit/079a1fd). Install from main:

```bash
uv pip install "sglang[all] @ git+https://github.com/sgl-project/sglang#subdirectory=python"
```

See [SGLang installation docs](https://docs.sglang.ai/start/install.html) for GPU-specific options.

> The write-through idle fix ([#20560](https://github.com/sgl-project/sglang/pull/20560)) is required for L3 stores. Without it, write-through events are not processed when the scheduler is idle, so KV pages never reach L3 storage.

## Configuration

SGLang loads Maru via the `--hicache-storage-backend dynamic` flag. All Maru settings are passed through `--hicache-storage-backend-extra-config` as a JSON string with `maru_`-prefixed keys.

```bash
sglang serve \
    --model-path Qwen/Qwen2.5-7B \
    --enable-hierarchical-cache \
    --hicache-ratio 2.0 \
    --hicache-write-policy write_through \
    --hicache-mem-layout page_first_direct \
    --hicache-storage-backend dynamic \
    --hicache-storage-backend-extra-config '{
        "backend_name": "maru",
        "module_path": "maru_sglang.maru_storage",
        "class_name": "MaruStorage",
        "interface_v1": 1,
        "maru_server_url": "tcp://localhost:5555",
        "maru_pool_size": "4G"
    }'
```

> **Important:** `interface_v1` must be set to `1` for the V1 API path (`batch_get_v1`/`batch_set_v1`) to be used. Without it, SGLang falls back to the legacy API which does not support `page_first_direct` layout.

### HiCache parameters

| Parameter | Description |
|-----------|-------------|
| `--enable-hierarchical-cache` | Enable the HiCache system |
| `--hicache-ratio 2.0` | Host cache = 2× GPU cache size |
| `--hicache-write-policy write_through` | Persist to L3 on cache hit |
| `--hicache-mem-layout page_first_direct` | Page-first memory layout (required by MaruStorage) |
| `--hicache-storage-backend dynamic` | Load backend class dynamically |

### Maru extra-config parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `interface_v1` | `0` | Set to `1` to enable V1 API (required for `page_first_direct`) |
| `maru_server_url` | `tcp://localhost:5555` | Address of MaruServer (`maru-server --backend cxl`) |
| `maru_pool_size` | `4G` | CXL shared memory pool size (`"4G"`, `"500M"`, etc.) |
| `maru_chunk_size_bytes` | `1M` | Chunk size for memory allocation |
| `maru_instance_id` | auto UUID | Unique client instance identifier |
| `maru_timeout_ms` | `2000` | ZMQ socket timeout (ms) |
| `maru_use_async_rpc` | `true` | Async DEALER client (`false`: blocking REQ client) |
| `maru_max_inflight` | `64` | Max concurrent in-flight async requests |
| `maru_eager_map` | `true` | Pre-map all shared regions on connect |

## Integration Architecture

```mermaid
sequenceDiagram
    participant SG as SGLang HiCache
    participant MHS as MaruStorage
    participant MH as MaruHandler
    participant MS as MaruServer
    participant CXL as CXL Memory

    Note over SG,CXL: Store Path (L2 → L3)
    SG->>MHS: batch_set_v1(keys, host_indices)
    MHS->>MHS: collect host pages as memoryviews
    MHS->>MH: batch_store(keys, memoryviews)
    MH->>CXL: alloc + memcpy (per key)
    MH->>MS: batch_register_kv(keys, regions, offsets)
    MH-->>MHS: [True, ...]
    MHS-->>SG: [True, ...]

    Note over SG,CXL: Retrieve Path (L3 → L2)
    SG->>MHS: batch_get_v1(keys, host_indices)
    MHS->>MH: batch_retrieve(keys)
    MH->>MS: lookup_kv(keys)
    MS-->>MH: region_id, offset, length
    MH->>CXL: map region (if needed)
    MH-->>MHS: [MemoryInfo, ...]
    MHS->>CXL: ctypes.memmove(maru_buf → host_page)
    MHS-->>SG: [True, ...]
```

The V1 API uses `batch_store` / `batch_retrieve` for single-RPC batch operations. For MLA models (1 chunk/key), host pages are passed directly as memoryviews. For non-MLA models (K+V in separate buffer pools), K and V are concatenated into a contiguous buffer before passing to `batch_store`.

## Quick Start: Single Instance

```bash
cd examples/sglang/single/

# Start MaruServer + SGLang (Ctrl-C to stop)
bash single_example.sh

# In another terminal:
bash run_simple_query.sh
bash run_benchmark.sh
```

See [examples/sglang/single/README.md](https://github.com/xcena-dev/maru/blob/main/examples/sglang/single/README.md) for details.

## P2P Sharing: Two Instances

```bash
cd examples/sglang/p2p_sharing/

# Start MaruServer + 2 SGLang instances (Ctrl-C to stop)
bash p2p_example.sh

# In another terminal:
bash run_simple_query.sh  # Send query to inst1, then inst2 (cache hit check)
bash run_benchmark.sh     # TTFT measurement
```

**Success criteria:**
- Instance 2 logs show `batch_get_v1 result: N/N hits` (100% cache hit). Maru writes this line at the `DEBUG` level, so start the instances with `MARU_LOG_LEVEL=DEBUG bash p2p_example.sh` to see it.
- Compare outputs with a recompute baseline and record TTFT under the actual model, prompt and hardware configuration. A fixed speedup is not a correctness condition.

See [examples/sglang/p2p_sharing/README.md](https://github.com/xcena-dev/maru/blob/main/examples/sglang/p2p_sharing/README.md) for details on the write-through flush mechanism.

## Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| `RuntimeError: Failed to connect MaruHandler` | Connection, allocation or mapping failed | Check MaruServer and the Handler log for {ref}`RM errors <cxl-fd-setup>`. |
| No cache hits on Instance 2 | Write-through not flushed | Send two queries to Instance 1 first (hit-count threshold) and wait ~3s |
| `ImportError: maru_sglang` | Package not installed | Run `uv pip install -e .` from `maru/` root |
| Cache hits without a TTFT improvement | Transfer, prompt length, scheduling or compute costs can dominate | Check the actual restore path and compare matching requests before attributing the cause |

> **See also:** [Architecture Overview](../design_doc/architecture_overview.md), [LMCache](lmcache.md), [Python API Reference](../api_reference/api.md)
