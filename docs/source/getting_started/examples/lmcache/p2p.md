# P2P KV Cache Sharing

This example demonstrates how to share KV cache across multiple vLLM instances using Maru as a shared storage backend.

## Overview

When multiple vLLM instances serve the same or similar prompts, they can reuse cached prefix KV. This example uses the directly mapped `cxl` backend: Instance 2 loads the KV that Instance 1 stored in shared CXL memory. GPU loads still copy bytes. For workers without CXL, the native vLLM node backend (selected by `maru_node`) provides DRAM or direct RDMA storage. This LMCache configuration uses `cxl`.

## Prerequisites

- At least **2 GPUs**
- [LMCache](https://github.com/LMCache/LMCache) and [LMCache_inprocess](https://github.com/LMCache/LMCache_inprocess) installed (`uv pip install lmcache lmcache_inprocess`). Since LMCache 0.5.8, `MaruBackend` ships in LMCache_inprocess.
- [vLLM](https://docs.vllm.ai/) installed
- Maru installed (see {doc}`../../installation`)

## Configuration

Both instances share a single configuration file (`maru-config.yaml`):

```yaml
chunk_size: 256
local_cpu: False
max_local_cpu_size: 0
enable_async_loading: True

enable_p2p: False
enable_controller: False

# Maru backend
maru_path: "maru://localhost:${MARU_SERVER_PORT}"
maru_pool_size: 4

extra_config:
  lookup_backoff_time: 0.001
```

Maru is loaded as an LMCache [storage backend](https://docs.lmcache.ai/kv_cache/storage_backends/index.html). For details on each configuration field, see {doc}`../../../integration/lmcache`.

## How to Run

(Optional) Create and activate a virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 1. Launch two vLLM instances

The launcher script starts MaruServer (`maru-server --backend cxl`) and both vLLM instances automatically:

```bash
cd examples/lmcache/p2p_sharing
./p2p_example.sh
```

Wait until you see:

```
All servers are up. You can send request now...
```

### 2. Try a simple query

Open a new terminal and send a single prompt to both instances:

```bash
cd examples/lmcache/p2p_sharing

# Send a prompt to Instance 1 (store KV cache), then the same prompt to Instance 2 (retrieve)
./run_simple_query.sh
```

You'll see the prompt and both instances' responses printed directly. Check `inst2.log` for cache hit messages:

```
LMCache INFO: [req_id=cmpl-a5a94ea4577d4025-0] Retrieved 256 out of 256 required tokens (from 256 total tokens). size: 0.0029 gb, cost 3.0579 ms, throughput: 0.9581 GB/s; (cache_engine.py:874:lmcache.v1.cache_engine)
```

### 3. Run a benchmark

Once you've confirmed cache sharing works, measure the TTFT (Time-To-First-Token) speedup:

```bash
./run_benchmark.sh
```

This sends streaming requests to both instances and reports the TTFT speedup from KV cache reuse:

```
==========================================================
  P2P KV Cache Sharing - Results
==========================================================
  Session 1 (store):    TTFT = 1234.5 ms
  Session 2 (retrieve): TTFT = 56.7 ms
  TTFT Speedup:         21.77x
  Cache Hit:            Yes
==========================================================
```

Press `Ctrl+C` in the first terminal to stop all servers.
