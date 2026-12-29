# Maru-vLLM Direct Integration — P2P KV Cache Sharing

P2P KV cache sharing between two vLLM instances via CXL shared memory, bypassing
LMCache.

## Architecture

```
Instance 1 (GPU 0)                    Instance 2 (GPU 1)
     vLLM                                  vLLM
       |                                     |
  MaruKVConnector                      MaruKVConnector
       |                                     |
       +----------- MaruHandler -------------+
                        |
                   CXL Shared Memory
                        |
                   MaruServer (metadata)
```

## Prerequisites

- 2+ NVIDIA GPUs
- maru installed with its KV placement kernels: `./install.sh` from the maru
  source tree, or `uv pip install -e /path/to/maru --no-build-isolation` in an
  environment that already has PyTorch and the CUDA toolkit. The direct
  connector carries its own CUDA kernels for the coalesced multi-layer
  transfers and falls back to a transfer per layer without them, which is
  materially slower.
  `python -c "import maru_kv_ops; print(maru_kv_ops.is_available())"` checks
  importability only. The engine's layout and transfer logs determine the
  actual path. vLLM 0.29+ logical pages use the stride-based placement
  bindings; unsupported layouts or unavailable bindings use per-layer copies.
- vLLM v0.14+ installed
- maru-server binary available

## Quick Start (Automated)

```bash
./p2p_example.sh [model]

# Examples:
./p2p_example.sh                        # Default: Qwen/Qwen2.5-0.5B
./p2p_example.sh meta-llama/Llama-3-8B
```

This will:
1. Start `maru-server`
2. Launch two vLLM instances with `MaruKVConnector`
3. Run the P2P KV cache sharing test
4. Clean up all processes

## Step-by-Step (Manual)

### 1. Start maru-server

```bash
source env.sh
maru-server --port $MARU_SERVER_PORT
```

### 2. Launch vLLM instances

```bash
# Terminal 1: Instance 1 (GPU 0)
./p2p_vllm_launcher.sh inst1 Qwen/Qwen2.5-0.5B

# Terminal 2: Instance 2 (GPU 1)
./p2p_vllm_launcher.sh inst2 Qwen/Qwen2.5-0.5B
```

### 3. Run the test

```bash
./run_simple_query.sh                       # prompt + output verification
./run_benchmark.sh --model Qwen/Qwen2.5-0.5B # TTFT measurement
```

## Configuration

All settings are in `env.sh`. Override via environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `MARU_SERVER_PORT` | `10000 + uid` | MaruServer port |
| `MARU_INST1_PORT` | `12000 + uid + 10` | vLLM instance 1 port |
| `MARU_INST2_PORT` | `12000 + uid + 11` | vLLM instance 2 port |
| `MARU_POOL_SIZE` | `4G` | CXL shared memory pool size |
| `MARU_KV_CHUNK_TOKENS` | `256` | Tokens per KV cache chunk |
| `GPU_MEM_UTIL` | `0.1` | vLLM GPU memory utilization |

## Expected Output

Instance 2 should show lower TTFT because it loads the KV cache from CXL instead
of recomputing prefill. `Cache Hit: Yes` means only that the printed
`TTFT Speedup` is above 1.50x; confirm the load as described below.

## Troubleshooting

**Instance 2 TTFT is slower, not faster:**
- Check whether Instance 2 found the prompt in Maru: while it runs,
  `vllm:external_prefix_cache_hits_total` on its `/metrics` endpoint counts the
  tokens it matched there, as does the `External prefix cache hit rate` in its
  stats line (every 10 s by default). `p2p_example.sh` stops the instances as
  soon as the test ends, so read these with the instances started by hand
- vLLM counts a match when it schedules the load, so a failed load still
  counts. The worker's load line confirms the restore; with the default model
  and settings it is
  `Maru: packed-loaded L layers x M chunks (T tokens) for req …`, logged once
  the `maru_vllm` logger is enabled (vLLM configures only its own `vllm` logger)
- If nothing matched, verify `maru-server` is running and both instances connect to it
- For very small models (0.5B) with short prompts, CXL retrieve overhead may
  exceed prefill savings

**Garbage output on Instance 2:**
KV cache data corruption. Ensure per-chunk injection is used (not concatenated
1D load).

## Files

| File | Description |
|------|-------------|
| `env.sh` | Environment variables (ports, pool size, chunk tokens) |
| `p2p_vllm_launcher.sh` | Launch one vLLM instance (inst1/inst2) with MaruKVConnector |
| `p2p_example.sh` | Full automated example (server + 2x vLLM + test) |
| `run_simple_query.sh` | Simple query test: prompt + output verification |
| `run_benchmark.sh` | Benchmark wrapper (around run_benchmark.py) |
| `run_benchmark.py` | TTFT measurement: store on inst1, retrieve on inst2 |

For a single-instance basic connector check, see [`../single/`](../single/).
