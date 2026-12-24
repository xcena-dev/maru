# Maru-vLLM Direct Integration — Single-Instance Verification

The cheapest way to verify the Maru-vLLM direct connector (`MaruKVConnector`):
one vLLM instance that stores KV to Maru on the first request and reuses it on a
repeat. Use this for a basic connector check at the maru level before running
the cross-instance [`../p2p_sharing/`](../p2p_sharing/) example or the naru
benchmark harness.

## How it works

```
            vLLM (GPU 0, prefix cache OFF)
                      |
                MaruKVConnector
                      |
                 MaruHandler ── CXL Shared Memory
                      |
                 MaruServer (metadata)

1st request → cold: full prefill, KV stored to Maru
2nd request → warm: prefix found in Maru, KV loaded, prefill skipped (cache hit)
```

vLLM's own prefix cache is **disabled** (`--no-enable-prefix-caching` in
`single_vllm_launcher.sh`) so that Maru is the only cache source — otherwise a
repeated prompt would be served from the GPU-resident prefix cache and the
connector's store/load paths would never run.

## Prerequisites

- 1+ NVIDIA GPU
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
./single_example.sh [--model MODEL]

# Example:
./single_example.sh                     # Default: Qwen/Qwen2.5-0.5B
./single_example.sh --model meta-llama/Llama-3-8B
```

This starts `maru-server` + one vLLM instance and sends the same prompt twice.
`Cache Hit: Yes` means the printed `TTFT Speedup`, rounded to two decimals, is
above 1.50x; the script exits non-zero otherwise. To confirm the restore, find
the worker's load line for the second request in `single.log`. With the default
model and settings it is
`Maru: packed-loaded L layers x M chunks (T tokens) for req …`; other models and
load modes log other lines. vLLM configures only its own `vllm` logger, so
enable the `maru_vllm` logger first, for example in a logging config passed
through `VLLM_LOGGING_CONFIG_PATH`, which replaces vLLM's default config. To
check the restored KV, compare greedy output with `run_simple_query.sh` as in
the manual steps below.

## Step-by-Step (Manual)

```bash
# 1. Start maru-server
source env.sh
maru-server --port $MARU_SERVER_PORT

# 2. Launch the single instance (GPU 0, prefix cache OFF)
./single_vllm_launcher.sh Qwen/Qwen2.5-0.5B

# 3. Verify
# Greedy output (temperature 0). Each call sends one request.
./run_simple_query.sh                       # 1st: computes and stores, if the prompt is not in Maru yet
./run_simple_query.sh                       # 2nd: loads from Maru; compare its output with the 1st
./run_benchmark.sh --model Qwen/Qwen2.5-0.5B # TTFT: cold vs warm speedup
```

Both calls use the default model. Confirm that the second one loaded KV with the
worker's load line described above, in the instance's own output.

## Configuration

All settings are in `env.sh`:

| Variable | Default | Description |
|----------|---------|-------------|
| `MARU_SERVER_PORT` | `10000 + uid` | MaruServer port |
| `MARU_INST_PORT` | `12000 + uid + 20` | vLLM instance port |
| `MARU_POOL_SIZE` | `4G` | CXL shared memory pool size |
| `MARU_KV_CHUNK_TOKENS` | `256` | Tokens per KV cache chunk |
| `GPU_MEM_UTIL` | `0.1` | vLLM GPU memory utilization |

## Files

| File | Description |
|------|-------------|
| `env.sh` | Environment variables (ports, pool size, chunk tokens) |
| `single_vllm_launcher.sh` | Launch one vLLM instance with MaruKVConnector, prefix cache OFF |
| `single_example.sh` | Full automated example (server + 1x vLLM + verification) |
| `run_simple_query.sh` | Simple query test: one greedy request per call; run it twice to store, then reuse |
| `run_benchmark.sh` | Benchmark wrapper (around run_benchmark.py) |
| `run_benchmark.py` | TTFT measurement: cold store vs warm Maru reuse |
