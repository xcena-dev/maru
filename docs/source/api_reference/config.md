# Configuration

The native vLLM connector uses the node backend (selected by `maru_node`) or the directly mapped `cxl` backend. Set node capacity, page size, the `server` address and RDMA settings in service JSON.

## Node services

| Process and command | Purpose | Defaults and options |
|---|---|---|
| MaruServer (`maru-server --backend node`) | Tracks node metadata | `--host 127.0.0.1`, `--port 5556`, `--log-level INFO` |
| GPU StorageService (`maru-storage --role gpu`) | Serves local workers (default role) | Requires `--config FILE`. `--check` prints resolved defaults. Log level defaults to `INFO`. |
| memory StorageService (`maru-storage --role memory`) | Serves a remote pool | Requires `--config FILE`. Same check and logging options. |

Options for the node MaruServer:

| Option | Default | Meaning |
|---|---|---|
| `--host`, `--port` | `127.0.0.1`, `5556` | Bind address and port |
| `--log-level` | `INFO` | `DEBUG`, `INFO`, `WARNING` or `ERROR` |
| `--session-ttl-s` | `30` | Positive node/worker session TTL; source pins do not expire with it |
| `--heartbeat-s` | Session TTL / 3 | Positive interval below the session TTL |
| `--node-give-up-s` | `600` | Positive time before an expired node's locations are removed |
| `--op-window` | `65536` | Unacknowledged operation results retained per origin |
| `--op-bytes-max` | `67108864` | Byte limit for those results |
| `--policy-file` | None | JSON preserve policy, reloaded on changes |

The command selects the role. JSON rejects `role`, unknown keys and duplicate keys. `--check` validates configuration and store support without allocating pools, loading the extension or starting RDMA. For the MaruServer address, `--check` only verifies a nonempty string. It does not check that a key file, device or endpoint can be used at runtime.

| Configuration | Required | Main optional settings |
|---|---|---|
| Common | `node_id`, `server`, `page_size`, exactly one `tiers` entry | `state_dir` (`/run/maru`), `budgets` |
| GPU service | Store `dram`, `local_cxl`, `remote` or `ssd` | `socket` (`/run/maru/node.sock`), `socket_group`, `local_pin` (only `false`) |
| Memory service | Store `dram`, `local_cxl` or `ssd` | `remote_server`, `region_extension` |
| `dram` | `size` | `hugepage` (`false`, ordinary memfd pages by default) |
| `local_cxl` | `size` to serve | `region_size` (fixed, default 1 GiB rounded down to whole configured pages, at least one page), `rm` (automatic, or specify `host:port` or `unix:/path`), `visibility` (`coherent` or `flush`), `dax_path` (any device; one path or a list, used in order) |
| `ssd` (both roles) | Absolute `path` and file `size` of at least two pages | `hugepage` (false), `io_threads` (8), `io_inflight_max_bytes` (4 pages per I/O thread), `timeout_s` (30) |
| GPU `ssd` | Worker staging | `staging_size` (derived at ATTACH at the file stride), `staging_max_bytes` (unlimited by default), `instance_inflight_max_bytes` (explicit staging cap or I/O budget) |
| Memory `ssd` | `remote_server` | `read_staging_size` (twice the I/O budget, rounded up to whole pages), `peer_read_max_bytes` (the I/O budget), `write_staging_size` (`min(32 GiB, MemTotal / 4)` rounded down to whole pages, subject to the minimum below) |
| `remote` | One `url`, `key_file` | `rdma_device` (empty), `timeout_s` (`30`), `staging_size`, `staging_max_bytes`, `quarantine_max`, `write_hints` (`false`), `write_wait_ms` (`50`) |
| `remote_server` | `listen`, `key_file` | `rdma_device`, `ssd_write_qualified` (`false`), `reserve_ttl_s` (`60`), `peer_quarantine_max`, `quarantine_max` |
| `region_extension` | `name`; memory `local_cxl` only | `config` (empty), `generation_poll_s` (`0.1`), `generation_grace_s` (`2.0`), `hint_requests_max` (`4096`) |

With `local_cxl.rm` omitted, StorageService selects the RM at startup as described under [Direct CXL configuration](#direct-cxl-configuration). A tier with `dax_path` skips selection and uses `127.0.0.1:9850` unless you specify `rm`. Automatic FD selection needs a StorageService that supports it and the same RM reporting `FD` at both default endpoints. For earlier FD-aware releases, multiple RMs or a different TCP or socket address, set `"rm": "unix:/absolute/path/to/rm.sock"` and omit `dax_path`. Workers receive the selected address with each pool. `--check` leaves an omitted `rm` out of its output.

At a configured or selected address, StorageService retries `NODE_CLAIM` while the RM is down, restarting or busy. A missing Unix socket stops automatic selection but is retried during `NODE_CLAIM`. Other failures, including a wrong socket type, denied access or an incompatible reply, stop startup with the address and cause.

GPU-local and memory-node DRAM and CXL prepare whole regions in the background at startup, up to the tier’s `size` and the limit of 4,096 owned regions per node. DRAM uses this memory from startup, and CXL requests it from the RM at startup. The first store for an object size takes a prepared region. Workers with that object size can share the pool. DRAM accepts an optional `region_size` and defaults to the smaller of its tier size and 1 GiB.

`high_watermark` (`0.9`) and `low_watermark` (`0.8`) apply only to DRAM and CXL memory stores.

For every GPU `remote` tier, including one backed by a memory-node SSD, ATTACH derives worker staging from the step estimate, load share and negotiated stride. Write-behind includes the longest prompt for packed full-attention groups. Without an estimate, sizing starts from the larger of 64 slots and 1 GiB rounded up to whole slots. Only workers without negotiated `grant_progress_v1` have an 8 GiB cap on this derived request, rounded down to whole slots. An explicit `staging_size` overrides the derived request. Dynamic pools round it down to whole strides and require at least two. Admission checks host and cgroup headroom and any node-wide `staging_max_bytes`.

GPU-local SSD uses the same per-worker cap and fallback at the file stride. With `hugepage` enabled, both sizes use whole huge pages as well. An explicit `staging_size` takes precedence.

For a memory-node SSD, the default write staging minimum is `4 × max(16, ceil(512 MiB / page_size))` pages. If `MemTotal` is unavailable in `/proc/meminfo`, the service logs a warning and uses this minimum. With `hugepage` enabled, staging must also contain whole huge pages. An explicit `write_staging_size` takes precedence.

The memory-node persist queue holds one write per page of `write_staging_size`. `io_inflight_max_bytes` sets the read queue capacity on both roles and the persist queue capacity on GPU nodes.

`credit_total_max_bytes` defaults to and is bounded by `write_staging_size`. The global `remote_server.quarantine_max` defaults to that same size. Set `remote_server.ssd_write_qualified` to `true` only after verifying that file I/O sees completed RDMA writes on this hardware and configuration. SSD writes also require a single RC path, relaxed ordering off on the SSD memory node and a listener bound to the physical netdev of the configured `rdma_device` port. With writes closed, read staging remains available and RESERVE grants zero credits.

See {doc}`../design_doc/node_storage_service` for every store and budget validation rule, derived defaults and complete JSON examples. See {doc}`../design_doc/read_hints` for extension hooks and memory generations.

(node-connector-settings)=

## vLLM node configuration

```json
{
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
}
```

| Connector key | Default | Meaning |
|---|---|---|
| `maru_node` | Required for node stores | GPU service socket path |
| `maru_engine_id` | Required | Engine identity; ranks share it |
| `maru_cache_namespace` | Required | Immutable target weights revision. The connector also identifies the stored KV format and geometry, weight and KV dtypes, quantization, dummy weights and any draft model. |
| `maru_kv_chunk_tokens` | `256` | Tokens per stored chunk, aligned to vLLM blocks |
| `maru_async_load` | `true` for `remote` and `ssd`, `false` for `dram` and `local_cxl` | Async load; required for async scheduling, TP > 1 or multiple KV groups |
| `maru_async_store` | `true` for `remote` when the memory node supports staged stores (required for memory-node SSD), `false` otherwise | Asynchronous store completion |
| `maru_lookup_timeout_ms` | `2000` | Foreground Catalog lookup timeout |
| `maru_credit_wait_ms` | `0` | Engine-thread credit wait per step for directly mapped stores |
| `maru_load_read_depth` | `2` | Maximum live chunk READ batches per loader across async loads (minimum `1`). Cancelled READs leave the window but keep their slots until completion. |
| `maru_read_hints` | `false` | Advisory scheduler read hints to remote extensions |
| `maru_read_hint_on_arrival` | `false` | Hint on request arrival with the compatible vLLM hook |
| `maru_read_batch_hints` | `false` | Workers hint each READ batch (`read_batch_hint`) to remote extensions that take it |

`kv_load_failure_policy` must be `recompute`. Remote and SSD stores reject `maru_use_layerwise` and `maru_overlap_load_with_compute`. Synchronous loads require TP=1, one KV group and async scheduling off. See {doc}`../integration/vllm` for transfer modes and model restrictions.

| Configuration | Keys the connector rejects with `maru_node` |
|---|---|
| Store capacity and order | `maru_pool_size`, `maru_cpu_pool_size`, `maru_cxl_pool_size`, `maru_auto_expand`, `maru_write_order`, `maru_read_order` |
| Page size and mapping | `maru_chunk_size`, `maru_pin_pools`, `maru_eager_map` |
| Server, identity and backend | `maru_server_url`, `maru_node_id`, `maru_instance_id`, `maru_storage_backend` |
| Remote credentials and write hints | `maru_remote_cxl_agent_key_file`, `maru_write_hints`, `maru_write_wait_ms` |
| Remote staging and RDMA | `maru_rdma_device`, `maru_rdma_staging_size`, `maru_rdma_timeout_s` |

A GPU-local SSD read frame misses if it does not complete within the GPU node SSD tier's `timeout_s` (30 s by default) from when the worker queues it. Both SSD paths advise async loads. A remote SSD synchronous load returns MISS before LOOKUP. One GPU remote timeout covers the async load, including its frames. Each memory-node read also observes the SSD I/O timeout.

ATTACH supplies the RDMA device, timeout and registered staging size. Remote workers stage the GPU copy before requesting destination pages in the background.

## MaruConfig

The Python client configuration is `maru_common.MaruConfig`:

```python
from maru import MaruConfig, MaruHandler

config = MaruConfig(
    maru_node="/run/maru/node.sock",
    engine_id="engine-1",
    cache_namespace="model-immutable-revision",
)
```

| Field | Default | Meaning |
|---|---|---|
| `maru_node` | `None` | Set to use a node service |
| `engine_id`, `cache_namespace` | `None` | Required when using a node service |
| `server_url` | `tcp://localhost:5555` | Address of MaruServer (`maru-server --backend cxl`) for directly mapped CXL. Node services supply their MaruServer address through `server`. |
| `instance_id` | Generated UUID | `cxl` client identity |
| `pool_size` | `100MiB` | Initial `cxl` region allocation |
| `chunk_size_bytes` | `1MiB` | Required object/page size on the Python interface |
| `auto_connect` | `True` | Connect on context-manager entry |
| `auto_expand` | `True` | Expand `cxl` allocation when full |
| `timeout_ms` | `2000` | Metadata socket timeout in ms. Only FD initial and expansion `REQUEST_ALLOC` replies wait `max(timeout_ms, 25000)`. This allows 10 seconds each for the RM request and its retry, plus 5 seconds for overhead. This limit applies per attempt. An FD server advertising `alloc_replay` allows one automatic retry after timeout, so the default total reply wait can reach 50 seconds. |
| `lookup_timeout_ms` | `2000` | Node foreground lookup timeout |
| `use_async_rpc` | `True` | Async DEALER client to the `cxl` MaruServer's ROUTER socket; `False` uses a blocking REQ client |
| `max_inflight` | `64` | Maximum in-flight async RPCs |
| `eager_map` | `True` | Premap shared `cxl` regions |
| `rm_address` | `127.0.0.1:9850` | DAX address (`host:port` or local `unix:/path`). For FD, the server supplies the Unix address. |
| `store_timeout_s` | `10` | Python store publication wait on node stores |
| `credit_wait_s` | `0` | Directly mapped store credit wait budget |
| `node_connect_timeout_s` | `30` | Initial node connection wait |
| `read_hints`, `read_promotes`, `read_batch_hints` | `False` | Advisory hints; see {doc}`plugins` and {doc}`../design_doc/read_hints` |

`MARU_EAGER_MAP` and `MARU_STAT` override eager mapping and handler statistics respectively. Boolean environment values accept `1/0`, `true/false`, `yes/no` and `on/off`.

## Direct CXL configuration

Running `maru-server` without `--backend` selects `cxl`. MaruServer accepts these options for `cxl`:

| Option | Default | Meaning |
|---|---|---|
| `--host` | `127.0.0.1` | Bind address |
| `--port` | `5555` | Bind port |
| `--log-level` | `INFO` | Logging level |
| `--rm-address` | Automatic | Resource Manager address as `host:port` or `unix:/path` |
| `--dax-path` | Any pool | Repeat for multiple DAX pools |

With no address, MaruServer queries `127.0.0.1:9850` and keeps TCP for DAX or an RM that omits the mode. For {ref}`single-host FD regions <cxl-fd-setup>`, it switches to `unix:/var/lib/maru-resourced/rm.sock`. Omit `--dax-path` for FD regions. If either endpoint differs or multiple RMs share the host, pass `--rm-address unix:/absolute/path/to/rm.sock`. Explicit addresses always disable selection, even `127.0.0.1:9850`. A malformed mode reply or a failed startup query stops MaruServer. StorageService repeats the query while the RM is down, restarting or busy, and stops on any other failure.

Before scanning devices or requesting memory, a data Handler needs a successful handshake. On timeout, transport error or an invalid or failed reply, it tries once more immediately. Each attempt uses `timeout_ms`. If both fail, `connect()` returns `False` without allocating.

Only a `cxl_fd` handshake selects the server's Unix address, even if the Handler has another local address. On a successful reply without this capability, including an older server reply with no capability list, a local Unix address takes priority. Otherwise the Handler accepts an advertised TCP address and warns and ignores an advertised Unix address. Multi-host CXL switches use DAX and local UUID resolution.

The native vLLM `cxl` configuration uses `maru_server_url` (`tcp://localhost:5555`), `maru_pool_size` (`1G`), `maru_chunk_size` (`4M` unless sized from the model), `maru_instance_id` (generated) and `maru_eager_map` (`true`). These are separate from service JSON. `maru_cache_namespace` names the weights in every `cxl` object key; it defaults to the model vLLM loads (`--model`, not `--served-model-name`) and is required when vLLM loads the weights, a `--hf-config-path` directory or a draft model from a local path outside the Hugging Face cache, or applies a callable `hf_overrides` (see {ref}`vllm-chunk-keys`).

For LMCache YAML settings, see {doc}`../integration/lmcache`.
