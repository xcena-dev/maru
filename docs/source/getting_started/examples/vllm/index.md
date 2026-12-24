# vLLM Examples

Runnable examples of the Maru-vLLM direct connector (`MaruKVConnector`), which accesses the selected Maru backend without LMCache in the serving path. The single-instance and P2P launchers below use directly mapped `cxl`. Examples live under `examples/vllm/`:

| Example | Directory | What it shows |
|---------|-----------|---------------|
| Single-instance verification | `examples/vllm/single/` | One instance stores KV and reuses it on a repeat request — the cheapest connector check |
| P2P KV cache sharing | `examples/vllm/p2p_sharing/` | Two instances share KV cache, so the second skips prefill |

For node-owned DRAM, local CXL or remote storage, use the complete service and connector examples in {doc}`../../../integration/vllm` and {doc}`../../../design_doc/node_storage_service`.

## Prerequisites

These prerequisites describe the default `cxl` single-instance/P2P launchers. Node remote stores additionally require NIXL/UCX and RDMA NICs.

- 1 GPU for the single-instance example, 2+ for P2P
- Maru installed with its KV placement kernels: `./install.sh` from the Maru source tree, or `uv pip install -e /path/to/maru --no-build-isolation` in an environment that already has PyTorch and the CUDA toolkit. The connector carries its own CUDA kernels for the coalesced multi-layer transfers and falls back to a transfer per layer without them, which is materially slower. `python -c "import maru_kv_ops; print(maru_kv_ops.is_available())"` checks importability only. The engine's layout and transfer logs determine the actual path. Logical pages can use the stride-based placement bindings; unsupported layouts or unavailable bindings use per-layer copies.
- vLLM v0.14+ installed
- MaruServer (`maru-server --backend cxl`) available on the command line

## Single-instance verification

One vLLM instance stores KV to Maru on the first request and loads it back on a repeat. vLLM's own prefix cache is disabled in the launcher so that Maru is the only cache source — otherwise the repeated prompt would be served from the GPU-resident prefix cache and neither connector path would run.

```
            vLLM (GPU 0, prefix cache OFF)
                      |
                MaruKVConnector
                      |
                 MaruHandler ── CXL Shared Memory
                      |
                 MaruServer (metadata)

1st request → cold: full prefill, KV stored to Maru
2nd request → warm: prefix found in Maru, KV loaded, prefill skipped
```

### Automated

```bash
cd examples/vllm/single
./single_example.sh                              # Default: Qwen/Qwen2.5-0.5B
./single_example.sh --model meta-llama/Llama-3-8B
```

The script starts MaruServer and one vLLM instance, then sends the same prompt twice. This benchmark measures TTFT only, which does not prove a correct restore; to compare greedy output, use `run_simple_query.sh` in the steps below. The script prints `Cache Hit: Yes` when its `TTFT Speedup`, rounded to two decimals, is above 1.50x, and exits non-zero otherwise. To confirm the restore, find the worker's load line for the second request in `single.log`. With the example's default model and settings it is `Maru: packed-loaded L layers x M chunks (T tokens) for req …`, and its counts show how much KV was loaded; other models and load modes log other lines. vLLM configures only its own `vllm` logger, so Maru prints this INFO line only once you enable the `maru_vllm` logger, for example in a logging config passed through `VLLM_LOGGING_CONFIG_PATH`, which replaces vLLM's default config.

### Step-by-step

```bash
cd examples/vllm/single

# 1. Start MaruServer
source env.sh
maru-server --port $MARU_SERVER_PORT

# 2. Launch the instance (GPU 0, prefix cache OFF)
./single_vllm_launcher.sh Qwen/Qwen2.5-0.5B

# 3. Verify
# Greedy output (temperature 0). Each call sends one request.
./run_simple_query.sh                            # 1st: computes and stores, if the prompt is not in Maru yet
./run_simple_query.sh                            # 2nd: loads from Maru; compare its output with the 1st
./run_benchmark.sh --model Qwen/Qwen2.5-0.5B     # TTFT: cold vs warm
```

Both calls use the default model. Confirm that the second one loaded KV with the
worker's load line described above, in the instance's own output.

### Configuration

Settings live in `examples/vllm/single/env.sh` and can be overridden through the environment:

| Variable | Default | Description |
|----------|---------|-------------|
| `MARU_SERVER_PORT` | `10000 + uid` | MaruServer port |
| `MARU_INST_PORT` | `12000 + uid + 20` | vLLM instance port |
| `MARU_POOL_SIZE` | `4G` | CXL shared memory pool size |
| `MARU_KV_CHUNK_TOKENS` | `256` | Tokens per KV cache chunk |
| `GPU_MEM_UTIL` | `0.1` | vLLM GPU memory utilization |

## P2P KV cache sharing

Two vLLM instances share KV cache through CXL shared memory. The first stores the prefix, the second loads it and skips prefill.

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

### Automated

```bash
cd examples/vllm/p2p_sharing
./p2p_example.sh                                 # Default: Qwen/Qwen2.5-0.5B
./p2p_example.sh meta-llama/Llama-3-8B
```

The script starts MaruServer, launches both instances, runs the sharing test, and cleans up every process it started.

### Step-by-step

```bash
cd examples/vllm/p2p_sharing

# 1. Start MaruServer
source env.sh
maru-server --port $MARU_SERVER_PORT

# 2. Launch the instances (separate terminals)
./p2p_vllm_launcher.sh inst1 Qwen/Qwen2.5-0.5B   # GPU 0
./p2p_vllm_launcher.sh inst2 Qwen/Qwen2.5-0.5B   # GPU 1

# 3. Run the test
./run_simple_query.sh                            # prompt + output verification
./run_benchmark.sh --model Qwen/Qwen2.5-0.5B     # TTFT measurement
```

Instance 2 should report a lower TTFT, because it loads the KV cache from CXL instead of recomputing prefill. `Cache Hit: Yes` means only that the printed `TTFT Speedup` is above 1.50x; confirm the load as described under Troubleshooting.

### Configuration

Settings live in `examples/vllm/p2p_sharing/env.sh`:

| Variable | Default | Description |
|----------|---------|-------------|
| `MARU_SERVER_PORT` | `10000 + uid` | MaruServer port |
| `MARU_INST1_PORT` | `12000 + uid + 10` | vLLM instance 1 port |
| `MARU_INST2_PORT` | `12000 + uid + 11` | vLLM instance 2 port |
| `MARU_POOL_SIZE` | `4G` | CXL shared memory pool size |
| `MARU_KV_CHUNK_TOKENS` | `256` | Tokens per KV cache chunk |
| `GPU_MEM_UTIL` | `0.1` | vLLM GPU memory utilization |

The two examples use different instance ports, so they do not collide when run on the same machine.

### Troubleshooting

**Instance 2 TTFT is not faster.** Check whether Instance 2 found the prompt in Maru. While it runs, `vllm:external_prefix_cache_hits_total` on its `/metrics` endpoint counts the tokens it matched there, and its stats line, logged every 10 s by default, shows the same matches as `External prefix cache hit rate`. `p2p_example.sh` stops the instances as soon as the test ends, so read these in the step-by-step setup. vLLM counts a match when it schedules the load, so a load that then fails still counts. The worker's load line confirms the restore; see the single-instance example for the line and the logger it needs. If nothing matched, confirm MaruServer is running and that both instances connect to it. For very small models with short prompts the CXL retrieve overhead can exceed the prefill it saves.

**Garbage output on Instance 2.** KV cache corruption — confirm the load is using per-chunk injection rather than a concatenated 1D load.

## Further reading

Each example directory has a README with its full file listing. For connector configuration — including the asynchronous load and store settings — see [vLLM](../../../integration/vllm.md).
