# vLLM

(vllm-prerequisites)=

## Prerequisites

**vLLM v0.14+** — required for `KVConnectorBase_V1` support.

This is an interface minimum. Check the selected store's model and transfer restrictions below. A remote store on the node backend (selected by `maru_node`) also needs a compatible NIXL/UCX runtime; see {ref}`nixl-stack`.

**Async loading requires vLLM v0.16.0+** (`maru_async_load`, also named `maru_enable_deferred_loading` in older configurations). Older versions do not retain GPU blocks when a request is cancelled while waiting for a KV load. Maru rejects async loading during initialization on those versions; upgrade vLLM or disable that option. Synchronous loading remains available on v0.14+.

**vLLM v0.29+** resolves one KV cache layout per model in the engine core (`VLLM_KV_CACHE_LAYOUT` selects it; `NHD` and `HND` are aliases for `LBNHC` and `LBHNC`) and hands every layer the logical page `[blocks, KV heads, tokens, K|V]`, whatever the physical order. Maru reads the resolved layout from the engine and splits each head's row into its K and V halves, so for dense attention a chunk object holds the same K/V-major bytes as a rank-5 cache of vLLM v0.25 and earlier. Chunk transfers place these pages with a `maru_kv_ops` kernel that reads the page's strides, so every physical order takes the kernel path. Pages whose content does not split into two heads (MLA, uneven K/V widths, inline quantization scales) use per-layer copies.

**Storing a hybrid model as several KV cache groups requires vLLM v0.30.0+.** A model whose layers keep different kinds of KV cache, such as sliding-window or Mamba-type layers next to full attention, has several KV cache groups; see {ref}`vllm-hybrid-models`. On older versions the connector does not declare hybrid support: vLLM then runs sliding-window models as one KV cache group and refuses Mamba hybrids at startup.

```bash
uv pip install vllm
```

See [vLLM installation docs](https://docs.vllm.ai/en/latest/getting_started/installation.html) for GPU-specific options.

## Model support

{doc}`supported_models` lists the KV cache structures and models the connector stores and the structures it refuses at startup. Node remote and SSD stores use chunkwise objects and reject layerwise format and overlap.

## Integration Architecture

MaruKVConnector is a native vLLM KV connector that enables direct KV cache sharing between vLLM instances — **without any middleware**. With the default `cxl` backend, the KV moves through CXL shared memory.

```mermaid
flowchart LR
    subgraph prev["Previous (via LMCache)"]
        direction TB
        V1["vLLM"] --> LC["LMCacheConnector"] --> LE["LMCache Engine"]
        LE --> SM["StorageManager"] --> MC["MaruConnector"]
        MC --> MH1["MaruHandler"] --> CXL1["CXL"]
    end

    subgraph direct["Direct (this connector)"]
        direction TB
        V2["vLLM"] --> MKV["MaruKVConnector"]
        MKV --> MH2["MaruHandler"] --> PATH2["Selected storage backend<br/>cxl: mapped CXL<br/>maru_node: local pool or worker RDMA"]
    end

    prev --> direct
```

The direct connector supports the following integration and data paths:

- **Fewer dependencies** — only vLLM + Maru (node remote stores also need NIXL)
- **Mapped CXL transfers** (`cxl` backend) — GPU ↔ mapped CXL copies. CUDA registration, cache layout and the available placement kernels determine the copy or fallback path; GPU bytes still move.
- **Node stores** (`maru_node`) — GPU ↔ mapped node DRAM or local CXL, or GPU ↔ worker-owned staging ↔ direct RDMA ↔ memory-node DRAM/CXL. Services control ownership and publication.
- **Raw KV payloads** — no `MemoryObj` conversion in this connector; metadata RPC still serializes control information

### Component Roles

MaruKVConnector implements vLLM's `KVConnectorBase_V1` interface with a dual-role design:

| Role | Component | Responsibility |
|------|-----------|----------------|
| **SCHEDULER** | `MaruSchedulerConnector` | Checks chunk-by-chunk which prefix is cached; builds metadata for worker |
| **WORKER** | `MaruWorkerConnector` | Moves each chunk's stored objects between GPU memory and the selected backend |

The scheduler uses a metadata-only Handler; the worker's Handler owns the payload path for the selected backend.

## Data Path

The following store/load sequences illustrate the default `cxl` backend with MaruServer (`maru-server --backend cxl`), for a model with one KV cache group at TP=1, full chunks, CXL regions registered with CUDA and the `maru_kv_ops` kernel. The text after each diagram covers other chunks, registration and the kernel; {ref}`vllm-tensor-parallelism` and {ref}`vllm-hybrid-models` cover TP and several groups. See the node setup below and {doc}`../design_doc/node_storage_service` for local node stores and remote worker staging.

### Store Path (GPU → CXL)

When a vLLM instance completes prefill, the connector stores KV cache in chunks:

```mermaid
sequenceDiagram
    participant vLLM as vLLM Worker
    participant MKV as MaruKVConnector
    participant MH as MaruHandler
    participant MS as MaruServer
    participant CXL as CXL Memory

    vLLM->>MKV: save_kv_layer(layer, kv_tensor, attn_metadata), once per layer
    Note over MKV: Once the step has run every layer
    loop For each chunk the step completed (256 tokens)
        MKV->>MH: alloc(nbytes)
        MH-->>MKV: handle (CXL page)
        MKV->>CXL: every layer of the chunk, GPU to mapped CXL
    end
    MKV->>MH: batch_store(keys, handles) — register only, no memcpy
    MH->>MS: batch_exists_kv(keys), batch_register_kv(entries)
```

The save path uses `handler.alloc()` to get a pre-mapped CXL page for each chunk. A `maru_kv_ops` kernel copies every layer of the chunk from vLLM's paged cache into that page in one transfer. Without the kernel, each layer's hook copies that layer's KV into the page with `torch.Tensor.copy_()`. The `batch_store()` call that follows only registers the keys with MaruServer, so no additional data copy occurs.

### Load Path (CXL → GPU)

When a second instance receives a request with a matching prefix:

```mermaid
sequenceDiagram
    participant Sched as Scheduler
    participant MKV as MaruKVConnector
    participant MH as MaruHandler
    participant MS as MaruServer
    participant CXL as CXL Memory
    participant GPU as GPU Memory

    Sched->>MKV: get_num_new_matched_tokens()
    MKV->>MH: batch_exists(chunk keys)
    MH->>MS: batch_exists_kv(keys)
    MH-->>MKV: one bool per key
    Note over MKV: Counts the leading stored chunks (e.g., 3 of 4)

    Note over MKV: Worker phase
    MKV->>MH: batch_retrieve(keys), one key per chunk
    MH->>MS: batch_lookup_kv(keys)
    MH-->>MKV: MemoryInfo (CXL mmap memoryview) or None, per key
    MKV->>GPU: maru_kv_ops kernel reads each chunk from CXL and writes every layer into the paged KV cache
```

MaruHandler's DaxMapper tries to register each mapped CXL region with `cudaHostRegister`, so the kernel reads a chunk's page in a registered region directly, without an intermediate CPU or GPU copy. A partial chunk, or a setup without the kernel, is copied layer by layer. With `maru_use_layerwise`, `batch_retrieve` takes one key per (chunk, layer) and each layer's object is copied separately.

If CUDA registration fails for a region, the packed connector checks each slab's actual pin status before passing a host pointer to the placement kernel. Sync loads copy an unpinned slab to the GPU and run the placement kernel on that copy, as async loads already do for every slab. Stores gather into one reusable GPU slab and copy it to CXL before publishing the keys. Pinned slabs keep the direct kernel path, including in batches that also contain unpinned slabs. This preserves caching when pinning fails, at reduced transfer performance.

(vllm-chunk-keys)=

### Chunk-Based Storage

Tokens are divided into fixed-size chunks (default 256 tokens) for storage:

```
Prompt: [tok0..tok255 | tok256..tok511 | tok512..tok767 | tok768..tok900]
         chunk 0        chunk 1          chunk 2          (incomplete, not stored)
```

The connector hashes the prompt from its first token to each chunk end. For a single KV cache group at TP=1, the `cxl` object key is `kv_<hash>_m<namespace>_c<chunk_tokens>` with DSpark off and `kv_<hash>_m<namespace>_dspark_<digest>_c<chunk_tokens>` with DSpark on. Layerwise storage appends `_L<layer>` to that key.

MaruServer keeps one key space for every engine on the `cxl` backend, so `_m<namespace>` names what makes an engine compute its KV: the weights, the changes the engine makes to the model config (`--hf-overrides`, `--hf-config-path`), the dtype, the KV cache dtype setting and the KV cache format, the layers kept out of a quantized KV cache (`kv_cache_dtype_skip_layers`), the quantization vLLM runs, dummy weights (`--load-format dummy`) and the draft model of a speculative method (its weights, commit, method and quantization). The KV cache format is the spec vLLM gives each KV cache group, its kind, dtypes and quantization, which names what the setting does not, such as a packed format the model picks as it loads. `fp8` and `fp8_e4m3` share KV on platforms with the same FP8 encoding. A `cxl` worker refuses to register a uint8 FP8 layer if its attention backend uses a different encoding from the configured one. Engines with different attention backends otherwise share FP8 KV, and KV that one backend stored can change another's output slightly; use one backend, or different `maru_cache_namespace` values, where outputs must match. The weights are named by `maru_cache_namespace` when it is set, else by the model vLLM loads, and by the commit vLLM resolves the hub revision to: an engine started after the hub moves `main` to other weights computes another namespace. Engines that differ in any of these miss each other's KV instead of loading it. The TP size, the block size and the chunk length are left out: engines of different TP sizes still share the slices that hold the same heads, and keys name the chunk length. As on node, `cxl` refuses an FP8 KV cache whose scales vLLM calculates at runtime (`calculate_kv_scales`, vLLM 0.27 and older), since every engine would calculate its own.

FP8 keys on `cxl` include the effective encoding. After an upgrade, lookups for FP8 objects stored under the older keys miss and vLLM recomputes them.

Under `HF_HUB_OFFLINE=1` vLLM loads a hub model from its snapshot in the Hugging Face cache (`models--<org>--<name>/snapshots/<commit>`). A snapshot holds the files of one commit, so it is named by the hub name and that commit, and shares KV with engines that load the commit online when vLLM resolves their revision to a commit, as vLLM 0.28 and later do. For files loaded from any other local path (the weights, a `--hf-config-path` directory or a draft model) and for a callable `hf_overrides`, which is named only by the function's name, the connector refuses to start without `maru_cache_namespace`: nothing else tells it that other files were written to the same path, or that another function took the same name. Set it to a name of these exact inputs, such as the weights' checkpoint revision, and give it a new value whenever they change. Engines that load those weights from different local paths then share KV. The commit of a hub revision stays part of the namespace when `maru_cache_namespace` is set, so an engine that loads the weights from the hub and one that loads a local copy do not share KV.

The scheduler computes the namespace, and the workers store and load under the key suffix it sends with each step's metadata. A model can change settings where a worker loads it: vLLM's Transformers backend writes the dtype it runs into the model config, a checkpoint with an FP8 KV cache scheme turns `auto` into `fp8`, and DeepSeek-V4.1 writes its packed `fp8_ds_mla` format into the KV cache dtype setting. The scheduler sees such a change only where the worker runs in its process, as with vLLM's default executor on one GPU; under TP, DP or the `mp` and `ray` executors it keeps the settings it was given. The namespace leaves the model config out for this reason, and names the KV cache dtype setting as the scheduler holds it. For a model that changes that setting as it loads, an engine whose worker runs in the scheduler's process and an engine whose workers run in other processes therefore compute different namespaces, and miss each other's KV instead of loading it.

### Partial Prefix Reuse

```
Instance A:
  Request: "The quick brown fox jumps over the lazy dog. Once upon a time..."
  → Stores chunk 0, 1, 2

Instance B:
  Request: "The quick brown fox jumps over the lazy dog. In a galaxy far away..."
  → chunk 0, 1 hit (common prefix), chunk 2 miss
  → Loads chunk 0, 1 from CXL, computes the rest
```

### GPU prefix caching and external stores

A vLLM prefix-cache hit does not mean that the same KV exists in Maru. In a multi-turn conversation, a previous turn's generated tokens may be present only in the GPU cache. For caches retaining the full prefix, the first store of the next turn starts at the end of the prefix found in Maru, copying those missing chunks together with the new prompt suffix. A later lookup can then reuse them after vLLM evicts the conversation.

Synchronous stores include the missing cached prefix on the admission step; later prefill steps store only their new chunks. Asynchronous stores retain the original start until the prompt finishes. Full Maru hits still avoid storing already present chunks, including a held-back compute block.

The repair applies when every stored group retains all prefix blocks: full-attention groups (including promoted groups with a `sliding_window` field) and non-windowed MLA groups. Bounded-replay and other skipped groups do not store KV and do not restrict the repair. Replaying a window before a confirmed Maru hit preserves the hit's store boundary.

Mamba and stored sliding-window groups keep their existing store rules because historical states or blocks may already be gone; missing history in those groups can still require recomputation.

### Requests Maru does not cache

Maru keys a chunk by its token ids alone. A request whose KV also depends on something else neither loads from nor stores to Maru, on any backend: requests with images or other multimodal inputs, a LoRA adapter, a `cache_salt`, or prompt embeddings. vLLM computes them as usual, and vLLM's own prefix cache, when enabled (the default), still applies to them because it hashes these inputs.

## Setup

For {ref}`FD regions on one host <cxl-fd-setup>`, omit `--rm-address` to let MaruServer query `127.0.0.1:9850` and select `unix:/var/lib/maru-resourced/rm.sock`. For multiple RMs or a different TCP or socket address, pass `--rm-address unix:/absolute/path/to/rm.sock`. Keep the `MaruKVConnector` configuration below, without `maru_node`. Only the data workers map regions. The metadata-only scheduler has no RM connection. For `MAP_HOLD` errors, check that all workers use the same RM. Keep CXL switch deployments on DAX.

For DAX, start the Resource Manager as in {ref}`the Shared CXL setup <quickstart-single-host>`. Run MaruServer and each engine in separate terminals. For two GPUs on one host, set `CUDA_VISIBLE_DEVICES=0` in the first engine's environment and `CUDA_VISIBLE_DEVICES=1` in the second.

**Start MaruServer:**

```bash
maru-server --backend cxl
# Listens on tcp://127.0.0.1:5555 by default
```

**Launch vLLM with MaruKVConnector (dynamic loading):**

```bash
vllm serve <model> \
    --kv-transfer-config '{
        "kv_connector": "MaruKVConnector",
        "kv_connector_module_path": "maru_vllm",
        "kv_role": "kv_both",
        "kv_connector_extra_config": {
            "maru_server_url": "tcp://localhost:5555",
            "maru_pool_size": "4G"
        }
    }'
```

The `kv_connector_module_path` tells vLLM to dynamically import `MaruKVConnector` from the `maru_vllm` package. No vLLM source code changes are required.

**Second instance (same node):**

```bash
vllm serve <model> \
    --port 8001 \
    --kv-transfer-config '{
        "kv_connector": "MaruKVConnector",
        "kv_connector_module_path": "maru_vllm",
        "kv_role": "kv_both",
        "kv_connector_extra_config": {
            "maru_server_url": "tcp://localhost:5555",
            "maru_pool_size": "4G"
        }
    }'
```

Check both engines' `/health` endpoints before sending requests. See {ref}`Verify sharing <quickstart-cxl-verify>` for the commands.

## Configuration

(vllm-node-backend)=

### Node backend

Set `maru_node` in `kv_connector_extra_config` to the socket of the GPU StorageService (`maru-storage --role gpu`). Each GPU node serves one `dram`, `local_cxl`, `remote` or `ssd` store. A memory StorageService (`maru-storage --role memory`) owns a `dram`, `local_cxl` or `ssd` store. MaruServer (`maru-server --backend node`) tracks keys for the node backend.

For a `local_cxl` tier, omit `rm` and `dax_path` to let StorageService select TCP for DAX or the default Unix socket for FD regions. An explicit `local_cxl.rm` disables selection. For older FD-aware releases, multiple RMs or a different TCP or socket address, set `"rm": "unix:/absolute/path/to/rm.sock"` in the tier. See {ref}`allocator-plugin-deployment` for version requirements.

Start one MaruServer:

```bash
maru-server --backend node --host 127.0.0.1 --port 5556
```

A GPU DRAM configuration (`gpu.json`) needs no CXL or Resource Manager:

```json
{
  "node_id": "gpu-1",
  "server": "tcp://127.0.0.1:5556",
  "page_size": "32MiB",
  "tiers": [{"store": "dram", "size": "16GiB", "hugepage": false}]
}
```

Create the service state directory, then check and start the GPU StorageService in its own terminal.

```bash
sudo install -d -o "$USER" -g "$(id -gn)" /run/maru
maru-storage --role gpu --config gpu.json --check
maru-storage --role gpu --config gpu.json
```

Launch vLLM in a separate terminal.

```bash
vllm serve <model> --kv-transfer-config '{
  "kv_connector": "MaruKVConnector",
  "kv_connector_module_path": "maru_vllm",
  "kv_role": "kv_both",
  "kv_load_failure_policy": "recompute",
  "kv_connector_extra_config": {
    "maru_node": "/run/maru/node.sock",
    "maru_engine_id": "engine-1",
    "maru_cache_namespace": "model-immutable-revision",
    "maru_async_load": true
  }
}'
```

Choose a service page size that holds the largest chunk or group object. Set capacity, page size and the MaruServer address in service JSON. Configure staging size, RDMA device, timeout and remote write hints on the GPU StorageService. ATTACH supplies the effective transfer settings. See {ref}`node connector settings <node-connector-settings>` for the keys rejected by name.

`maru_engine_id` and `maru_cache_namespace` are required. Set `maru_cache_namespace` to the immutable target checkpoint revision. The connector also includes the model configuration, weight and KV dtypes, quantization, KV geometry and stored format in the node namespace. Dummy weights have a separate namespace. Speculative decoding adds the draft model's identity when one is loaded. N-gram decoding shares the namespace of an engine without a draft model.

The node namespace uses stored KV format v2. After an upgrade, lookups for objects written with the old format miss and vLLM recomputes them. All ranks share the engine name and attach with separate TP and DP indices.

For remote storage, start `maru-storage --role memory --config memory.json` on the memory host and configure GPU `remote.url` and `key_file`. Workers READ and WRITE directly through their own registered staging. ATTACH sizes staging from the worker’s step estimate and load share. Write-behind includes the longest prompt for packed full-attention groups. Without an estimate, the worker requests the larger of 64 pages and 1 GiB rounded up to whole pages. For workers without grant progress, the default request is capped at 8 GiB rounded down to whole pages. An explicit `staging_size` sets the requested size. The node checks host and cgroup headroom and any configured `staging_max_bytes` across workers. With grant progress, the worker confirms its registered size and write slots at READ_JOIN. Remote nodes reject layerwise format and overlapped loads. Workers and the GPU service must share a PID namespace.

For a local NVMe SSD, configure the GPU tier `{"store": "ssd", "path": "/mnt/nvme/maru", "size": "1TiB"}` on a directory that meets the {ref}`SSD requirements <ssd-requirements>`. The GPU service performs all SSD I/O between `pool.data` and each worker's staging, and workers copy between staging and the GPU. An explicit `staging_max_bytes` limits the sum of all workers’ buffers. SSD staging also supports huge pages. SSD nodes reject layerwise format and overlapped loads.

Remote nodes, including those backed by a memory-node SSD, default to async loads. They also default to async stores when the memory node supports staged stores. Set `maru_async_store=false` to use synchronous stores. GPU-local SSD nodes default to async loads and synchronous stores. DRAM and local CXL nodes default to synchronous transfers. With packed async stores, each worker can hold up to 256 MiB of device slabs outside vLLM's memory profile while waiting for a worker staging slot on any remote tier, including memory-node SSD, or for local DRAM/CXL credit. GPU-local SSD stores skip a chunk when no write credit or staging page is available. When prefill completes and remote write staging is full, these device slabs hold extra chunks separately from staging. With grant progress support, a background thread waits for a submitted write or a pending read release to make a write slot available. If neither tier has room or no work can free a slot, the worker counts `store_skipped_no_staging`. Skips caused by the device buffer limit also count toward `store_skipped_device_buffer_full`. Older peers retain the one-second wait. For many concurrent long prompts, raise `staging_size`. Async scheduling automatically enables async loads. An explicit `maru_async_load=false` requires `--no-async-scheduling`. TP > 1 or multiple KV groups require async loads. Store credit waits default to zero (`maru_credit_wait_ms`), and lookup timeout defaults to 2,000 ms (`maru_lookup_timeout_ms`). `maru_load_read_depth` defaults to 2 and must be at least 1.

Remote keys become visible after memory-node COMMIT. Workers discard read copies after use. See {doc}`../getting_started/deployments/memory_node` for setup and {doc}`../design_doc/node_storage_service` for service configuration, capacity and recovery.

(vllm-node-support)=

#### Node backend support

| Configuration or feature | Node backend support |
| --- | --- |
| GPU `dram` | Yes; local node sharing |
| GPU `local_cxl` | Yes; node-owned CXL regions |
| GPU `remote`, memory `local_cxl` | Yes; worker direct RDMA |
| GPU `remote`, memory `dram` | Yes |
| Several GPU nodes using one memory node | Yes; compatible namespace and geometry |
| Several engines on one GPU node | Yes; shared node store |
| Several memory endpoints per GPU service | No; one `url` |
| Several memory nodes mapping the same region | No; each memory node owns its regions |
| Multiple MaruServer instances per deployment | No |
| TP, DP, multiple KV groups | Yes; TP > 1 or multiple groups require async loads |
| Synchronous load | Yes with one group and TP=1, with async scheduling off |
| Async load and async store | Yes; async load requires vLLM 0.16+ |
| Layerwise format and overlapped load | `dram` and `local_cxl` only; remote and SSD reject both at startup |
| CUDA graphs | Yes |
| Pipeline or context parallelism | Rejected |
| Model layouts | See {doc}`supported_models`; remote and SSD use chunkwise format |
| Quantized (FP8) KV cache | Yes, except scales calculated at runtime (`calculate_kv_scales`), which are rejected at startup |
| Multimodal, LoRA, salted or embedding requests | Computed without Maru caching |
| Read hints and promote | Remote memory-node extension |
| Write hint and bounded write wait | Remote reservation; configured on GPU service |
| Region extension and memory generation | Memory-node `local_cxl` lifecycle |
| GPU `ssd` | Yes; local NVMe SSD through service I/O and worker staging |
| Several stores on one node | Unsupported |
| Usage monitoring | `marutop usage` describes `cxl`; inspect service errors and worker read/store outcome logs for node stores |

### Connector settings

The deployment keys below describe `cxl`. Use the node configuration above for `maru_node`; its transfer knobs follow the store restrictions.

Settings in `kv_connector_extra_config`:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `maru_server_url` | str | `tcp://localhost:5555` | `cxl` MaruServer address; node stores set `server` in service JSON |
| `maru_pool_size` | str/int | `1G` | `cxl` allocation size; node stores set `size` in service JSON |
| `maru_chunk_size` | str/int | `4M` unless sized from the model | `cxl` page size (allocation unit). Unset, it is the size of the largest KV object the connector stores when it knows that size, and `4M` otherwise. Omit it with `maru_node`: the connector rejects the combination. Dynamic node pools use the worker's largest object size, and fixed pools use `page_size` from the service JSON |
| `maru_instance_id` | str | auto | Unique instance ID (default: auto-generated UUID) |
| `maru_cache_namespace` | str | model name | `cxl`: names the weights in the namespace that keys carry; required for weights loaded from a local path outside the Hugging Face cache (see {ref}`vllm-chunk-keys`); required on node stores |
| `maru_eager_map` | bool | `true` | Pre-map other instances' CXL regions on connect |
| `maru_kv_chunk_tokens` | int | `256` | KV cache chunk granularity (in tokens) |

Asynchronous transfer settings

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `maru_async_load` | bool | `false` (`true` for remote and SSD nodes, async scheduling on node stores, multiple KV groups and TP>1) | Load cache hits on a background thread between steps instead of inside the forward pass |
| `maru_async_store` | bool | `true` for remote nodes with staged store support, `false` otherwise | Allow stores to complete after the forward pass |
| `maru_overlap_load_with_compute` | bool | `false` | Overlap an async load's per-layer transfers with attention compute (either storage format) |
| `maru_overlap_release_after_layers` | int | `1` | Layers that must be copied before an overlapped load is reported complete and vLLM may schedule the request; requires `maru_overlap_load_with_compute` |

Storage format — how a request's KV is grouped into CXL objects:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `maru_use_layerwise` | bool | `false` | `false` = chunkwise: one object per chunk holding every layer. `true` = layerwise: one object per (chunk, layer) |

Diagnostics and fallback guards — leave these at their defaults in normal operation:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `maru_load_copy_ahead` | int | `2` | Chunk slabs a fallback load copies to the GPU ahead of its per-layer injects, on a side stream; `0` copies each slab in line. Each thread and stream that loads keeps this many slabs of GPU memory for the life of the worker, each `2 × layers × chunk tokens × KV hidden size × dtype size` (32 MiB for Llama 3.1 8B at 256-token chunks). They are allocated on the first load, after vLLM has sized its KV cache, so `gpu_memory_utilization` does not account for them |
| `maru_load_admission_window` | int | `0` | Cap on asynchronous loads in flight; `0` submits all |
| `maru_log_timing` | bool | `false` | Emit per-request CPU timing and request timeline logs to stderr |

#### Renamed parameters

These three knobs were renamed to name the axis a deployer chooses. The former names are still accepted and log a deprecation warning:

| Former name | Current name |
|-------------|--------------|
| `maru_enable_deferred_loading` | `maru_async_load` |
| `maru_enable_write_behind` | `maru_async_store` |
| `maru_enable_layerwise_overlap` | `maru_overlap_load_with_compute` |

`maru_enable_async_loading` and `maru_enable_fused_load` were removed. They gated a load path that the packed storage layout never entered, and no measurement ever exercised it.

### Asynchronous load and store

The load and store settings independently move transfers off the model worker's forward path.

`maru_async_load` holds a cache-hit request in `WAITING_FOR_REMOTE_KVS` while a background thread performs the Maru lookup and the CXL→GPU transfer, then reports completion through a CUDA event. The forward pass no longer waits on the retrieve RPC. This is the mechanism vLLM itself calls an asynchronous load: the request waits in `WAITING_FOR_REMOTE_KVS`.

On the node backend, asynchronous loads can share GPU blocks when vLLM prefix caching is enabled, every KV group uses full attention or MLA, and no group has a sliding window. A request that needs chunks from an in-flight load defers its read until that load finishes. On success, it reuses the GPU prefix and loads only the remaining tokens. If the load fails, the waiting request reads the missing chunks itself.

A request waiting for KV initially holds blocks for its loaded prefix. It needs room for the rest of its prompt and any speculative lookahead before it can run. On vLLM < 0.23, Maru budgets this full requirement for requests waiting for KV and earlier waiters, capped at the model's maximum length. A request that does not fit stays in `WAITING` and keeps its place until vLLM gives it blocks. The first request in line is admitted on its own; vLLM sizes the cache to fit one maximum-length request.

On vLLM 0.23+ without speculative lookahead, Maru uses vLLM's reservation for
in-flight prefills without adding its own block budget. This allows loads to
overlap when their initial allocations fit, even if their complete prompts
would not all fit at once. With speculative lookahead (for example, draft-model
or EAGLE decoding), Maru retains its budget: the upstream reservation counts
prompt tails but can leave too little room for the oldest request's lookahead.
Methods without lookahead slots, such as ngram, use the ordinary version rule.
vLLM 0.31+ reserves the draft slots of every speculative method itself, so a
load Maru admits can still wait for vLLM's own reservation. With several KV
cache groups, the budget counts a request's blocks in every group, the groups
Maru does not store included, because vLLM allocates them all from one pool: a
block per `block_size` tokens in a full-attention or MLA group, at most vLLM's
per-request admission cap in a sliding-window group, and one block in a
circular buffer.

This budget counts GPU blocks; `maru_load_admission_window` below counts loads in flight.

`maru_async_store` lets the forward pass return before the store completes. With staged stores on a remote node, the worker copies KV to staging and a background sender obtains destination pages. The memory node publishes the keys at COMMIT.

With DSpark speculative decoding (`"method": "dspark"`), a model with one KV
cache group, such as Qwen3-4B with `deepseek-ai/dspark_qwen3_4b_block7`, also
stores after the drafter runs: vLLM's V2 model runner replays DSpark's draft
step as a full CUDA graph unless `--enforce-eager`, and a replay calls no
per-layer connector hook for the draft layers. The target's layers store from
their hooks as usual, and the layers that called none in the step are stored
after the drafter, so each chunk holds the draft layers too. The layerwise
format then stores the draft layers' objects and the chunk's `_DONE` marker;
the chunkwise format, whose chunk is one object of every layer, stores the
chunk. A load that overlaps compute (`maru_overlap_load_with_compute`) is
also awaited for every layer before the drafter runs, so the draft layers do
not depend on their per-layer hooks to wait for it.

DSpark object keys identify the ordered KV layer groups. With a compatible
pool, switching DSpark on or off computes any KV missing for the new layout.

**Sharing KV.** Pin the same target checkpoint revision on every engine.
DSpark readers and writers must also use the same draft checkpoint revision
and draft quantization method. The node namespace includes the speculative
method and draft quantization. When the draft uses separate weights, it also
includes their name and revision. If you replace local weights in place,
change `maru_cache_namespace`.
On `cxl`, the namespace includes the draft model, its commit and its quantization.

**Upgrading an existing deployment.** On the node backend, stored KV format
v2 gives upgraded engines a separate namespace from engines that predate
layout-specific keys. On `cxl`, upgraded engines include `_m<namespace>` in
every key and miss all keys stored by engines that omit it.

On a model with one KV cache group, other speculative decoding methods store
only from the per-layer hooks, as without speculative decoding. A method whose
draft layers call none, as DFlash's likely do when vLLM replays its draft step
as a full CUDA graph the way it does DSpark's, is not covered. For models with
several KV cache groups, see {ref}`vllm-hybrid-models`.

`maru_load_admission_window` bounds how many asynchronous loads may be in
flight at once. The default `0` submits every load immediately. Set a
positive value to limit outstanding loads. When the window is full, SSD
stores recompute the new load. For other stores the loader waits.

### Storage granularity and overlap

`maru_use_layerwise` selects how a request's KV is grouped into CXL objects. The two layouts differ throughout the store and load paths. `<object_key>` is a chunk's complete object key, with the suffixes listed under {ref}`vllm-tensor-parallelism`:

| | chunkwise (`false`, default) | layerwise (`true`) |
|---|---|---|
| One CXL object holds | every layer of one chunk | one (chunk, layer) pair |
| Key | `<object_key>` | `<object_key>_L<layer_idx>` |
| Keys per request | chunks | chunks x layers |
| CXL page size | per-layer size x layers | per-layer size |
| Completion marker | the object key itself, registered once every layer is written | a separate `<object_key>_DONE` key |
| Store | one gathered D2H per chunk | one write per layer |
| Load | whole slab per chunk, contiguous pages coalesced | one retrieve per (layer, chunk) |

The key count is the practical difference: layerwise resolves one key per (chunk, layer) instead of one per chunk, so both the key count and the retrieve metadata RPC volume grow by the model's layer count. Chunkwise is the default for that reason; layerwise remains available for deployments that need per-layer object granularity.

Both layouts store MLA models. A chunkwise MLA object holds one latent plane per layer where other models hold a K and a V plane, and moves through the per-layer copies rather than the gather kernel.

`maru_overlap_load_with_compute` works with either storage layout and requires `maru_async_load`; it pipelines a request's per-layer transfers against attention compute. Under the chunkwise layout each layer is sliced out of the chunkwise slabs; under the layerwise layout each layer's own chunk objects are gathered directly. Every (chunk, layer) key is still resolved before the request is released, so the layerwise layout pays its full metadata RPC volume up front — only the transfers overlap compute. The connector logs a warning and disables the knob when `maru_async_load` is off.

![Layerwise overlap: without overlap compute waits for the whole transfer; with overlap it starts once layer 1 has arrived, so compute fits inside the transfer and the transfer time is what remains as the floor; giving each request its own stream splits the bandwidth and raises that floor](../image/layerwise_overlap_concept.png)

The loader thread queues the per-layer copies while the request waits for KV. The load is reported complete — which is what lets vLLM schedule the request — once `maru_overlap_release_after_layers` of them have landed, one layer by default, so the request's prefill compute runs while the remaining layers arrive rather than after them. A cache-hit request computes only the tokens left over past its cached chunks, so one layer of compute is shorter than one layer of transfer: the compute fits inside the transfer and the transfer time is what sets time to first token. All async-load transfers share one stream. That keeps each at full CXL bandwidth — splitting them across streams makes each transfer take as many times longer as there are loading requests, raising that floor — and it means a later request's first layer only lands once the earlier one has finished, so requests take their turn without any extra admission mechanism.

The knob therefore applies at any concurrency. On a 16k prompt it lowered cache-hit TTFT by 24%, 25% and 17% at 2, 4 and 8 concurrent requests, and raised throughput throughout; per-token generation time rose 4-5% at 4 and 8 concurrent requests, which is the cost of every request starting earlier.

#### Choosing the release point

`maru_overlap_release_after_layers` sets how many layers must be copied before the load is reported complete. The layers still in flight at that point are waited for inside the request's own forward pass, and those waits are taken on the model stream, which carries the whole batched step — so reporting early charges one request's remaining load time to every request scheduled alongside it.

Waiting for more layers first keeps that cost out of the batch: while the request is unscheduled it is the only thing waiting on its own load. It does not delay the request's own first token either, which needs the last layer no matter when the request was scheduled — the hold is free while it stays inside the delay the scheduler takes to re-admit the request anyway, and only past that does the count begin costing time to first token.

Which way to err depends on whether a layer's copy or a layer's compute takes longer:

- **Compute slower than the copy** — the forward pass never catches up, there is nothing left to wait on, and the default of `1` is already right.
- **Copy slower than compute** — the forward pass catches up almost at once and blocks on layers still in flight. Raising the count trades those blocks away.

Longer prompts and more concurrent loads both push a deployment toward the second case. The value is an absolute layer count, not a fraction of model depth, so one tuned on a 32-layer model does not carry to an 80-layer one, and a value at or above a model's KV-layer count reports the load only after the last layer — the overlap turned off in all but name. Sweep it per deployment.

```bash
vllm serve <model> \
    --kv-transfer-config '{
        "kv_connector": "MaruKVConnector",
        "kv_connector_module_path": "maru_vllm",
        "kv_role": "kv_both",
        "kv_connector_extra_config": {
            "maru_server_url": "tcp://localhost:5555",
            "maru_pool_size": "4G",
            "maru_async_load": true,
            "maru_overlap_load_with_compute": true,
            "maru_overlap_release_after_layers": 7
        }
    }'
```

The count is read only by the overlap path, so `maru_overlap_load_with_compute` must be on for it to mean anything — along with the overlap's own prerequisite, `maru_async_load` enabled. Either storage format can use the overlap, so `maru_use_layerwise` does not constrain this count. Raising the count on its own changes nothing; the connector logs a warning saying so, and a separate warning if the overlap was requested but its prerequisite is unmet.

### maru_kv_chunk_tokens

Controls how many tokens per chunk when storing KV cache:

- **Smaller** (64, 128): Finer prefix reuse granularity, more Maru keys
- **Larger** (512, 1024): Fewer keys, but coarser reuse granularity
- **Default 256**: Good balance for most use cases
- **Auto-aligned**: Automatically adjusted to a multiple of vLLM `block_size`

`cxl` keys include the engine namespace (see {ref}`vllm-chunk-keys`), and single-group ones the chunk length. Engines upgraded from a version whose keys lack either miss the objects stored under the older keys. If MaruServer keeps running, those objects still occupy CXL pages, and new stores can fail when the pool fills. Stop all engines that share the MaruServer, restart it or switch to a fresh pool, then start the upgraded engines.

### maru_pool_size

For `cxl`, memory an instance gets at a time: its first allocation and each expansion when full. Node stores instead use service `size`; remote capacity belongs to the memory node. The estimate below sizes one `cxl` allocation. Under TP it applies to each rank that stores, and `num_kv_heads` is one rank's share: the model's KV heads divided by the TP size, and at least 1 (see {ref}`vllm-tensor-parallelism`):

```
pool_size ≈ num_layers × kv_head_dim × num_kv_heads × 2(K+V) × max_cached_tokens × dtype_bytes
```

Example (Llama 7B, fp16):
```
32 layers × 128 head_dim × 32 heads × 2(K+V) × 4096 tokens × 2 bytes ≈ 2GB
```

(vllm-tensor-parallelism)=

## Tensor parallelism

The `cxl` and node backends support tensor parallelism for the KV cache structures listed in {ref}`Supported Models <vllm-model-support>`. vLLM starts one connector per TP worker, and each worker stores and loads only the KV it holds. Every rank hashes a prompt to the same chunk keys, so a key must also name the slice: if all ranks registered their heads under one key, MaruServer would keep the first and every other rank would load heads that are not its own.

For a single KV cache group, the `cxl` backend appends the effective chunk length after the slice name. The node backend's namespace includes the configured chunk length and the block size, so its single-group keys omit `_c<chunk_tokens>`. On the `cxl` backend, insert `_m<namespace>` immediately after `kv_<hash>` in each example below (see {ref}`vllm-chunk-keys`), and with DSpark enabled `_dspark_<digest>` after it.

| A worker holds | `cxl` object key | Example |
|---|---|---|
| Every KV head: TP=1, or an MLA latent that each rank holds in full | `kv_<hash>_c<chunk_tokens>` | `kv_<hash>_c256` for 256-token chunks |
| KV heads `[a, b)` | `kv_<hash>_h<a>-<b>_c<chunk_tokens>` | Llama-3.1-8B (8 KV heads) at TP=2 with 256-token chunks uses `_h0-4_c256` on rank 0 and `_h4-8_c256` on rank 1 |
| Rank `r`'s part of a slice named by rank: each Mamba-type state, and the attention KV of sliding-window and full layers when TP exceeds the KV heads (below) | `kv_<hash>_tp<TP>_r<r>_c<chunk_tokens>`, followed by `_g<group_id>` with several KV cache groups | Qwen3.5-0.8B at TP=2: `_tp2_r0_c544_g0` on rank 0 |

The layerwise format appends its `_L<layer>` and `_DONE` suffixes to the complete object key. A model with several KV cache groups (see {ref}`vllm-hybrid-models`) appends `_c<chunk_tokens>_g<group_id>` to the slice name, followed for an MLA group by `_b<block_size>`, since its objects keep vLLM's block layout (see {ref}`vllm-deepseek-v41`). It names the KV heads of each attention group, full or sliding window, as above: Qwen3.5-0.8B at TP=2 stores `kv_<hash>_h0-1_c544_g3` on rank 0.

Ranks that hold identical KV share one slice name: the MLA latent, and the heads vLLM replicates when there are more TP ranks than KV heads (4 KV heads at TP=8 put each head on two ranks). The lowest of those ranks stores the slice and the others only load it. A Mamba-type state is named by rank instead: vLLM divides every state evenly over the ranks, and a rank's Gated DeltaNet conv state gathers its share of the q, k and v channels, which no head range describes. No two ranks hold the same part, so every rank stores its own, including a rank that only loads replicated heads. A model with several attention groups, such as gpt-oss, names its attention KV by rank as well at a tensor parallel size above its KV heads: vLLM then replicates each group's heads by that group's own count, which the connector cannot tell from the model's. Every rank then stores its own copy of its heads. So does a model whose sliding-window and full-attention layers vLLM keeps in one group, as it does with its hybrid KV cache manager off (`--disable-hybrid-kv-cache-manager`, or vLLM before 0.30): one rank's object holds both kinds of layer, and two ranks that share a full-attention head can hold different sliding-window heads.

Because keys name heads rather than ranks, engines of different TP sizes share exactly the slices that hold the same heads. With 8 KV heads, TP=8 and TP=16 engines share every slice, while TP=2 and TP=4 engines share none. A slice is never read as a different set of heads. Mamba-type states differ for every TP size, so a model with such a group hits only on chunks that an engine of the same TP size stored. On the node backend, engines can reuse a head slice across TP sizes when its head range, chunk length and stored KV format match. Each multi-group node object appends `_f` and 16 hex digits identifying its group's stored bytes, including Mamba slot strides and raw MLA member offsets and layouts.

The scheduler reports a chunk as cached only when every slice that the hit needs is stored, so no rank is asked to load a slice the lookup did not find. It has no rank of its own, but it knows the TP size and the model's KV heads, so it lists every slice itself and checks all of them in one `batch_exists`.

The ranks do not talk to each other. vLLM sends every worker the same metadata and treats a load or store as finished only once every worker reports it. A load that fails on any rank is handled for the whole request by `kv_load_failure_policy`: under vLLM's default `"fail"` the request fails; under `"recompute"` vLLM recomputes it from the first block any worker reports as failed, or from its first token for a model with several KV cache groups (see {ref}`vllm-load-failures`).

Above TP=1 every load is async (`maru_async_load=true`, which needs vLLM 0.16+). The connector turns it on unless it is set, and refuses `maru_async_load=false`. An async load reports its result on every rank, and vLLM merges every rank's result, before the request computes; with `maru_overlap_load_with_compute` a rank reports once its first `maru_overlap_release_after_layers` layers have landed, and the forward waits for each later layer before using it (see [Storage granularity and overlap](#storage-granularity-and-overlap)). A sync load runs in the step that computes its request, and a rank whose load fails is the only one that knows: the all-reduce in every layer would spread its unfilled KV to every rank, and the other ranks would store what they computed from it. For the same reason, a layerwise-overlap load whose per-layer copies the loader thread cannot queue fails while the request waits for KV. A `maru_node` worker fails it the same way at TP=1; only a TP=1 `cxl` worker leaves those copies for the forward to issue.

Each worker process connects its own MaruHandler:

- `maru_pool_size` applies to each TP rank that stores. Without replicated KV heads a rank stores 1/TP of every chunk, so ranks with `P / TP` each hold as many tokens as a single TP=1 worker with `P`. A rank that only loads replicated heads or an MLA latent stores none of them, only its own part of each Mamba-type state. A rank that stores nothing at all, such as every rank but rank 0 of an MLA model, takes one page when it connects instead of `maru_pool_size`.
- A configured `maru_instance_id` becomes `<id>-tp<rank>`, so that MaruServer sees each rank as its own owner. With data parallelism, replica `d` > 0 adds its index, as `<id>-dp<d>-tp<rank>` (`<id>-dp<d>` at TP=1). Leaving the id unset already gives every process its own UUID.
- On the node backend, ranks share `maru_engine_id` and attach with their TP rank and DP index. Remote workers each have dedicated staging. Only ranks of the same vLLM instance attached to the same GPU-node run share a memory-node write domain; another GPU node or run has a separate domain.

On the node backend, workers report their namespace above TP=1 or with several KV groups. Multi-group workers also report their group suffixes. A single-group TP=1 worker sends a handshake only when its registered format differs from config. For per-tensor FP8, `fp8` and `fp8_e4m3` specify the platform FP8 encoding, and `fp8_e5m2` specifies E5M2. Opaque integer caches share only within the same storage dtype, backend, KV dtype setting, vLLM version and platform FP8 dtype. An unnamed backend shares only within its vLLM instance. Engines with different attention backends share FP8 KV when the backends use the same encoding. FP8 attention computes differently in each backend, so KV that one backend stored can change another's output slightly; use one backend, or different `maru_cache_namespace` values, where outputs must match.

In vLLM's `MultiConnector`, list `NixlConnector` first when Maru sends a handshake. With Nixl's handshake, Maru uses the configured namespace and group suffixes for lookup. This works for standard FP8, including dense FLASHMLA, CUTLASS_MLA, TRITON_MLA and FLASHINFER_MLA. FP8 lookups miss with unverified MLA backends. Lookups miss the worker's chunks when its format differs, including models that pack several group members side by side in a block (DeepSeek-V4.1 and Qwen3.8-Flash-Next). If lookup finds another engine's chunk, the worker can fail to load it and vLLM recomputes it.

On `cxl` the workers store and load under the key suffix the scheduler sends with each step's metadata (see {ref}`vllm-chunk-keys`), so `cxl` sends no handshake and runs next to `NixlConnector` in either order.

Pipeline parallelism and decode or prefill context parallelism are refused at startup: a pipeline stage would have to address its layers locally in the slab and the placement kernel, which index them globally.

(vllm-hybrid-models)=

## Hybrid models

vLLM puts layers that keep different kinds of KV cache into separate KV cache groups, for example sliding-window and full-attention layers, or Gated DeltaNet (Mamba-type) and full-attention layers. On vLLM 0.30+ the connector stores each group's part of a chunk as its own CXL object, keyed `<chunk_key>_c<chunk_tokens>_g<group_id>`, and reports a hit only for chunks that every group can resume from. A single-group object omits the group ID.

The key names the chunk length because a chunk key hashes the prompt only up to the chunk's end. With a Mamba-type group a chunk is one vLLM block, and vLLM sizes that block from the per-rank state and attention page, so engines with different TP sizes (or KV cache dtypes) can use different chunks: Qwen3.5-0.8B has 544-token chunks at TP=2 and 272-token chunks at TP=4. Their objects for the same prompt prefix then get different keys, and neither engine loads the other's.

{doc}`supported_models` lists the hybrid models the connector stores and the ones it refuses at startup. Tensor parallelism is supported (see {ref}`vllm-tensor-parallelism`). Hybrid models are supported on this connector only, not on the LMCache path.

### Required settings

The connector refuses to start a model with several groups unless:

- Use `cxl` (the default) or `maru_node`. Remote nodes require chunkwise storage and reject overlap.
- `maru_use_layerwise` is `false` (the default), unless every group the connector stores is an MLA group, as DeepSeek-V4.1's are (see {ref}`vllm-deepseek-v41`).
- Speculative decoding is off, or is DSpark (`"method": "dspark"`) on a model without a Mamba-type group, as on DeepSeek-V4.1-Flash (see {ref}`vllm-deepseek-v41`). The connector refuses every other method. It refuses DSpark too with a Mamba-type group: in `align` mode vLLM moves a Mamba state block among the request's last blocks without telling the connector.
- Mamba-type groups use vLLM's `align` Mamba cache mode. vLLM picks it when prefix caching is on, which is the default. Keep prefix caching on: with `--no-enable-prefix-caching`, vLLM sets the mode to `none` even if `--mamba-cache-mode align` is given, and the connector refuses the model. Do not pass `--mamba-cache-mode all`.
- The model does not have both Mamba-type groups and MLA groups, as GLM-5.3-Flash does. Qwen3.8-Flash-Next is the exception: its MLA group is of full-attention layers that each keep an MLA cache, on vLLM's `block_size` (see {ref}`vllm-qwen38-flash-next`).
- Every group uses vLLM's one `block_size`, except MLA groups, which may use other block sizes, as DeepSeek-V4.1's do; `maru_kv_chunk_tokens` is then rounded to a multiple of every group's block size. vLLM normally sets the groups up this way.
- Every attention group has the same KV heads per rank and head size. vLLM gives groups whose heads differ different block sizes, and the connector stores every group in one shape.
- On `cxl`, `maru_chunk_size`, if set, holds the largest (chunk, group) object. On node stores, service `page_size` must hold it.
- Loads are async (`maru_async_load=true`). The connector turns it on for a model with several groups unless it is set, and refuses `maru_async_load=false`: vLLM cannot take a failed sync load of such a model correctly; see {ref}`vllm-load-failures`.

```bash
vllm serve Qwen/Qwen3.5-0.8B \
    --kv-transfer-config '{
        "kv_connector": "MaruKVConnector",
        "kv_connector_module_path": "maru_vllm",
        "kv_role": "kv_both",
        "kv_load_failure_policy": "recompute",
        "kv_connector_extra_config": {
            "maru_server_url": "tcp://localhost:5555",
            "maru_pool_size": "4G",
            "maru_async_load": true
        }
    }'
```

### What differs from a model with one group

- **Chunk size.** A Mamba-type group keeps its state only at block ends, so with such a group a chunk is one vLLM block (544 tokens for Qwen3.5-0.8B) and `maru_kv_chunk_tokens` is overridden with a warning. Without one, `maru_kv_chunk_tokens` works as before.
- **Hits** end at a chunk boundary: a 1,024-token gpt-oss prompt hits 768 tokens, where one group would hit 1,008. A Mamba-type group can resume only from a chunk where an earlier request's prefill step ended, because vLLM keeps the state only at step ends. For example, with `--max-num-batched-tokens 2048` a 2,300-token Qwen3.5-0.8B request running alone is prefilled in steps that end at 1,632, 2,176 and 2,300 tokens; only the first two are chunk ends. A later request that shares its first 1,700 tokens hits 1,632 tokens; one that shares its first 1,500 tokens hits nothing.
- **With a Mamba-type group, a repeated prompt can hit nothing.** A hit stops short of the prompt's last token. A prompt whose length is a multiple of the chunk and that was prefilled in one step keeps its only state at its last chunk, which the hit cannot include, so sending it again hits nothing. Benchmarks whose prompt length is a multiple of the chunk show this as stores without hits.
- **Stores** run right after the forward. Sliding-window and Mamba-type objects are always stored before the step ends, because vLLM frees those blocks while the request runs. `maru_async_store` defers only full-attention objects that use the `maru_kv_ops` kernel; objects of a group whose pages take per-layer copies (content that does not split into two heads, such as inline quantization scales) are stored before the step ends.
- **Loads.** `maru_overlap_load_with_compute` is turned off with a warning for any model with several groups: Mamba-type state must be complete before the forward, and per-layer overlap of the attention groups alone is not implemented.
- **CXL space.** All groups share one pool and one page size, that of the largest (chunk, group) object. A chunk takes one page per attention group, plus one page per Mamba-type group at chunks where a prefill step ended. For gpt-oss-20b that is two 12-layer pages instead of one 24-layer page, so `maru_pool_size` estimates stay about the same. For Qwen3.5-0.8B a step-end chunk takes four pages, because its three Gated DeltaNet groups hold three times the chunk's attention KV; other chunks take one.

(vllm-deepseek-v41)=

### DeepSeek-V4.1-Flash

Use vLLM 0.33.0. On SM120 GPUs such as the RTX PRO 6000, vLLM 0.33.0 cannot start the model without [vllm-project/vllm#65356](https://github.com/vllm-project/vllm/pull/65356).

vLLM splits the model's KV cache into several groups, how many depending on the GPU, and the connector handles them as follows:

- **The MLA group** holds the compressed KV and the indexer keys of four layers: eight KV caches of different sizes. Maru copies it block by block, keeping the layout vLLM gives each block rather than laying out each token's KV in its own format, so the stored objects follow the GPU's KV layout. Engines share them only when their layouts match: the object key names the block size, which differs between SM100 (128 tokens) and SM90 or SM120 (64), and a load of an object of another size, such as one stored with another KV cache dtype, fails and vLLM recomputes the request.
- **The sliding-window groups.** With SWA bounded replay (`--swa-bounded-replay`, the default on CUDA with vLLM's V2 model runner), vLLM keeps them out of its prefix cache and, after a hit, recomputes the hit's last 128 tokens to rebuild them; Maru does not store them. With bounded replay off (`--no-swa-bounded-replay`, the V1 model runner, or ROCm), vLLM prefix-caches them, and Maru stores for each chunk the window blocks that a hit at the chunk's end needs.
- **The KV compressor's circular buffer** is not stored, since vLLM does not prefix-cache it.

Both formats work on `cxl` and node-local stores; remote stores use chunkwise format. The model calls no per-layer connector method, so the layerwise format also stores after the forward and loads before it, without overlapping transfers with compute. With bounded replay on, a 256-token chunk takes one 467,712-byte page on SM120 in the chunkwise format, and about 2.9 times that in the layerwise format, which gives each KV cache and the `_DONE` marker a page of their own. With bounded replay off, each chunk also keeps the sliding windows' last blocks, several times the bytes of the MLA group's. Speculative decoding works with the DSpark draft layers in the model's checkpoint (`--speculative-config '{"method": "dspark", "num_speculative_tokens": 5}'`; vLLM 0.33.0 does not start without `num_speculative_tokens`); the connector refuses every other speculative decoding method. Each draft layer keeps a sliding window like the target's, and vLLM deals the draft windows into the target's sliding-window groups, splitting the windows into one more group, so Maru skips or stores them with the target's windows. The DSpark key digest includes this grouping, even for groups with equal-sized objects.

```bash
vllm serve deepseek-ai/DeepSeek-V4.1-Flash-1017 \
    --tensor-parallel-size 4 --enable-expert-parallel --language-model-only \
    --kv-transfer-config '{
        "kv_connector": "MaruKVConnector",
        "kv_connector_module_path": "maru_vllm",
        "kv_role": "kv_both",
        "kv_load_failure_policy": "recompute",
        "kv_connector_extra_config": {
            "maru_server_url": "tcp://localhost:5555",
            "maru_pool_size": "32G"
        }
    }'
```

(vllm-qwen38-flash-next)=
### Qwen3.8-Flash-Next

Use vLLM 0.32.0, the version it was tested with. vLLM splits the model's KV cache into several groups, and the connector handles them as follows:

- **The Gated DeltaNet groups and the PLE layer's group** are Mamba-type. Maru stores each layer's state at the chunks where a prefill step ended, as for Qwen3.5 (see "What differs from a model with one group" above).
- **The indexed-attention group** holds each attention layer's KV and the compressed keys of its indexer, one key per four tokens. vLLM gives the two one block table, so they are one group. Maru copies it block by block, keeping the layout vLLM gives each block, as it copies DeepSeek-V4.1's MLA group: the object key names the block size, and a load of an object of another size, such as one stored with another KV cache dtype, fails and vLLM recomputes the request. Keep vLLM's default KV cache layout for the model (BLNHC): with `VLLM_KV_CACHE_LAYOUT=BLHNC` a block holds the KV of its heads in another order under the same key, and the connector refuses to start at TP=1, where a rank holds both KV heads.
- **The indexer's raw-key ring**, which holds the keys of the four tokens being compressed, is not stored, since vLLM does not prefix-cache it. A hit ends at a block end, where no group of four is open.

With a Mamba-type group a chunk is one vLLM block: 1,568 tokens at TP=1 and TP=2 and 784 at TP=4, with `maru_kv_chunk_tokens` overridden. Each chunk takes one page for the indexed-attention group, 3,311,616 bytes per attention layer at TP=1, and a chunk where a prefill step ended also takes one page per Mamba-type group. The settings in "Required settings" apply: the chunkwise format only, and no speculative decoding, the MTP head in the model's checkpoint included.

vLLM's attention backend for the model declares that it does not support KV connectors (`supports_kv_connector()` returns false), but vLLM 0.32.0 does not act on it for this model, and the tests below found nothing wrong. A later vLLM may refuse the connector.

The model was tested with its own weights, all 48 layers, at TP=4 on four 96 GB GPUs. vLLM keeps the PLE embedding tables, 95 GiB of the checkpoint's 335 GiB, in pinned CPU memory by default, so each GPU held 60 GiB of weights. After a load, every block and state of the hit held, on every rank, the bytes the storing request had held there. The ranks held different Gated DeltaNet states, and of the two ranks that hold each KV head, one stored the head's blocks and the other loaded them. The next chunk computed on the loaded blocks matched a computation from scratch as closely as two computations from scratch match each other. vLLM's computation of this model is not bitwise repeatable: the same request with `temperature` 0, computed twice from scratch, can give different tokens after the first few. The output was therefore compared against that spread, over 54 prompts: the first generated token was that of a computation from scratch in 45 prompts with the prefix loaded, in 46 with the prefix computed again, and in 32 with another prefix.

It was also tested with its own weights at TP=2 on two 140 GiB GPUs (H200), with `--gpu-memory-utilization 0.95`: each GPU held 119 GiB of weights, which left 13 GiB per GPU for the KV cache, 379,562 tokens. Over 8 prompts every block and state of the hit was restored byte for byte on both ranks, and the first generated token was that of a computation from scratch in 6 prompts with the prefix loaded, in 6 with the prefix computed again, and in 3 with another prefix. The requests were computed one block per step (`--max-num-batched-tokens 1568`), like the TP=4 requests: the model's result also varies with the number of tokens a step computes, so a request that loads its prefix and one that computes the whole prompt in one step differ by more than two identical requests do.

The same TP=2 run was repeated on the node backend (`maru_node`) with a `dram` store on the GPU node, with the same result: 8 of 8 hits restored byte for byte on both ranks, and the first generated token that of a computation from scratch in 8 prompts with the prefix loaded, in 8 with the prefix computed again, and in none with another prefix. A `local_cxl` store and a remote memory node were not run. At TP=1 the node backend was run with the 8-layer model with randomly initialized weights described below: both prompts hit, and the restored blocks and states held the bytes that were stored.

It was also run at TP=1 and TP=2 with randomly initialized weights (`--load-format dummy`) and 8 of its 48 layers, which keep the model's pattern of three Gated DeltaNet layers and one indexed-attention layer, with the same check of the KV cache on the GPU.

```bash
vllm serve Qwen/Qwen3.8-Flash-Next \
    --kv-transfer-config '{
        "kv_connector": "MaruKVConnector",
        "kv_connector_module_path": "maru_vllm",
        "kv_role": "kv_both",
        "kv_load_failure_policy": "recompute",
        "kv_connector_extra_config": {
            "maru_server_url": "tcp://localhost:5555",
            "maru_pool_size": "32G"
        }
    }'
```

(vllm-load-failures)=

### Load failures

vLLM's `kv_load_failure_policy` decides what happens to a request whose KV load fails:

- `fail` (vLLM's default) ends the request with an error.
- `recompute` computes the request again; with several groups vLLM restarts it from the first token.

With several groups every load is async, and Maru reports a failed async load by its request. A sync load could be reported only by its blocks: vLLM 0.31 and later stop the engine on a block-level failure of a model with several groups, whatever the policy, since block ids are unique only within a group, and under `recompute` vLLM 0.30's V2 model runner resumes the recomputed request from the wrong position and can return wrong output ([vllm-project/vllm#49250](https://github.com/vllm-project/vllm/issues/49250)). The connector therefore turns `maru_async_load` on for such a model and refuses `maru_async_load=false`.

The scheduler remembers the keys its lookups found and asks only about the others. On `cxl` it remembers them until a load fails. On `dram` and `local_cxl` nodes, which keep their keys, it remembers them until a load fails, the namespace or stored format changes, or its MaruServer session or node connection changes. On `remote`, whose memory node evicts, it remembers them for one scheduling pass. Every worker read looks up its keys again, so a key deleted meanwhile ends as a failed load.

After a failure is reported, the scheduler checks keys with MaruServer again instead of trusting earlier lookups. When vLLM asks again about a request whose load failed, the request is computed without Maru, with every backend.

A CUDA error from a GPU copy of a load or a store, or from recording, waiting on or querying a stream or event queued after it (with `maru_log_timing`, the timing events too), stops the worker: such a copy may still be running, and vLLM would reuse the blocks it writes or reads. The connector call that met the error raises, or else the next one vLLM makes, and vLLM fails the engine. The load is not reported as failed. An error that is not a CUDA error, such as running out of GPU memory, a rejected cache layout or a miss, does not stop the worker. Depending on the path, a load is reported and recomputed or falls back to another way of loading, a store skips the chunk, or the error propagates out of the hook.

A load that fails after copies were queued is reported only after those copies end. Copies already ordered on the forward's stream can be reported immediately because recomputation follows them on that stream.

Once stopped by a CUDA error, a worker issues no new read, copy, store or hint, including during shutdown. It returns no resources that a copy may still use, even if a later wait succeeds. Store pages, read views or staging, GPU buffers and affected request blocks remain held until process exit. A synchronous store with unconfirmed copies publishes no objects and raises. Restart the complete vLLM instance and verify its old workers have exited.

A remote RDMA failure causes a load to miss or a store to skip its object. Persistent failures require the same full-instance restart. See {ref}`remote source pins, staging slots and write-domain fences <node-capacity-lifetimes>`.

(vllm-hybrid-one-group)=

### Running a hybrid model as one group

A model whose extra groups are sliding-window or chunked-local attention can run as one KV cache group with `--disable-hybrid-kv-cache-manager`; the connector's refusal messages suggest it. vLLM then keeps those layers' KV for every token, as for full attention, and Maru stores the model as it stores any one-group model. Mamba-type groups cannot be merged this way.

- If some layers use a sliding window and others do not, as in gpt-oss, FlashInfer (vLLM 0.30's choice for gpt-oss on Blackwell) refuses the single group. Add `--attention-backend TRITON_ATTN`.
- On vLLM 0.30 a one-group model stores misses layer by layer during the forward; several-group storage runs after the forward.

## Comparison with LMCache Path

| Aspect | Via LMCache | Direct (this connector) |
|--------|-------------|------------------------|
| Dependencies | vLLM + LMCache + maru | vLLM + maru |
| Middleware | LMCache Engine, StorageManager, MaruBackend | None |
| Data copies | With the [LMCache configuration](lmcache.md) (`max_local_cpu_size: 0`), MaruBackend is LMCache's allocator: its `MemoryObj`s are mapped CXL pages, and a store or load copies KV between GPU memory and the mapping with no extra host copy. A local CPU cache makes LMCache allocate from CPU memory and adds a CPU → CXL copy on store | GPU ↔ mapped memory on `cxl` and node `dram`/`local_cxl`, staging and RDMA on node `remote`; CUDA registration, cache layout and the available placement kernels determine the copy path |
| Prefix matching | LMCache CacheEngineKey hashing | vLLM token prefix hashing |
| Configuration | LMCACHE_CONFIG_FILE YAML | kv_connector_extra_config JSON |
| Storage backends | `cxl` | `cxl`, `maru_node` (`dram`, `local_cxl`, `remote`) |

## Troubleshooting

### MaruServer Connection Failure

```
ERROR: Failed to connect to MaruServer at tcp://localhost:5555
```

Verify MaruServer is running and accessible.

### CXL Memory Exhausted

```
Cannot allocate page: pool exhausted after expansion attempt
Cannot allocate page: pool exhausted and auto_expand is disabled
```

The instance has used its regions and could not add another. With `maru_auto_expand` off (the second message), it stays within its first region, `maru_pool_size` rounded up to what the Resource Manager grants: raise that or turn expansion back on. Otherwise the line logged just before says why no region was added: `Region expansion refused: ...` when the request came back without a region, with `Allocation failed` when MaruServer could not allocate one, the allocator's error such as `ALLOC -ENOMEM` for {ref}`FD regions <cxl-fd-setup>`, `Allocation queue full` when too many allocations are pending, and `timeout` when MaruServer did not answer in time; `RPC request_alloc failed during expand` when the request raised an error; or `Failed to init expanded region` when the new region could not be set up. `sudo maru-rm-ctl status` shows the pools the Resource Manager serves and `sudo maru-rm-ctl allocations` the live allocations; see [`maru-rm-ctl`](../api_reference/maru_rm_ctl.md).

### chunk_tokens Alignment Warning

```
WARNING: maru_kv_chunk_tokens 300 not aligned to 16-token blocks, adjusted to 288
```

Normal behavior. Automatically adjusted to a multiple of vLLM's block_size, and with several KV cache groups of every group's block size.

### BFloat16 Store Errors

```
TypeError: Got unsupported ScalarType BFloat16
# or
RuntimeError: can't convert bfloat16 to numpy
```

The connector serializes BFloat16 tensors with `torch.Tensor.contiguous()` and raw byte views because NumPy has no bfloat16 dtype.

### Garbage Output on Second Instance

KV cache data corruption usually means chunks were concatenated as 1D bytes instead of being injected per-chunk. Ensure per-chunk injection is used (the current connector handles this correctly).

For runnable examples, see [vLLM Examples](../getting_started/examples/vllm/index.md).

> **See also:** [Architecture Overview](../design_doc/architecture_overview.md), [MaruHandler Design](../design_doc/maru_handler.md), [LMCache](./lmcache.md)
