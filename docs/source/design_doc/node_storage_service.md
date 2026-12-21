# Node StorageService

The node backend (selected by `maru_node`) runs MaruServer (`maru-server --backend node`). MaruServer keeps the Catalog of the node backend: published keys, their locations and pins. The GPU StorageService (`maru-storage --role gpu`) serves one `dram`, `local_cxl` or `remote` store. The memory StorageService (`maru-storage --role memory`) owns one `dram` or `local_cxl` tier. The directly mapped `cxl` backend runs MaruServer (`maru-server --backend cxl`) with a separate key registry.

## Processes and data paths

| Process | Responsibility |
|---|---|
| MaruServer | Catalog, node and worker sessions, publication, pins and retirement |
| `maru-storage --role gpu` | GPU-node pools, worker attachment, credit and memory-node control |
| `maru-storage --role memory` | Memory-node pools, RDMA registrations, publication and shared LRU eviction |
| vLLM worker | GPU copies and, with `remote`, direct RDMA READ and WRITE |
| Resource Manager | CXL region ownership and holds; needed for `local_cxl` |

![Remote workers look up and pin keys in the Catalog, then transfer KV between their staging and the registered memory-node pool over RDMA. The GPU StorageService relays worker grants from the memory node. The memory StorageService commits keys and evicts eligible unpinned keys under capacity pressure.](../image/node_remote.png)

The figure shows `remote`. For `dram` and `local_cxl`, workers map the node-owned pool and copy directly between that mapping and GPU memory. With `remote`, the GPU service carries control messages; KV bytes move through each worker's own staging. Workers and their GPU service must share a PID namespace so the service can verify process identity and exit.

## Stores and reads

At ATTACH the GPU service recommends async loads for `remote`. It also recommends async stores if it negotiated staged stores with the memory node during HELLO. For `dram` and `local_cxl`, it recommends synchronous transfers. Set `maru_async_store` in the connector to override the store default.

Engines on the same GPU node can share local keys when their namespace and KV geometry match. To store a key, the worker obtains credit, fills its page and reports write completion. The service publishes the key through Catalog COMMIT after the payload write completes. A local read pins the Catalog location and uses the mapped page until its GPU copy completes.

A LOOKUP_AND_PIN names its namespace once and lists the keys. MaruServer answers by column: the pools of the HITs once, then one entry per key for the result, pool, offset, length, generation, allocation and pin. A worker refuses an answer whose columns do not fit together and treats its result as unknown. Worker and probe sessions open with protocol `ms4`, and MaruServer refuses any other version.

```mermaid
sequenceDiagram
    participant W as worker
    participant S as maru-storage
    participant C as MaruServer
    Note over W,C: local store (dram or local_cxl)
    W->>S: CREDIT
    S-->>W: pages in the node pool
    W->>W: GPU copy into the mapped page
    W->>S: WRITE_DONE
    S->>C: COMMIT (key becomes visible)
    Note over W,C: local read
    W->>C: LOOKUP_AND_PIN
    C-->>W: location, pin
    W->>W: GPU copy from the mapped page
    W->>C: UNPIN after the GPU copy
```

For a remote store, the worker first copies the object into its own registered staging slot. The engine can release the source blocks once their GPU copy completes. A background sender requests pages for its staged batch. The GPU service relays the count, stride and worker identity to the memory node in the instance’s write domain. For a new pool the sender first receives its range metadata with zero pages. The memory node grants pages from that registration once that worker confirms installation. The sender writes each granted prefix and requests the rest on a later pass. After a short grant, each remaining source can request space until its `store_timeout_s` deadline. A retired write domain also leaves the source available for another grant. If all free capacity is in excluded pools, the worker skips the store. The memory node publishes each key with Catalog COMMIT.

```mermaid
sequenceDiagram
    participant W as worker
    participant S as maru-storage
    participant M as maru-storage --role memory
    participant C as MaruServer
    W->>W: GPU copy into own staging
    W->>S: CREDIT for staged objects
    S->>M: RESERVE (count, instance write domain)
    M-->>W: Grant via GPU service
    W->>M: RDMA WRITE
    W->>S: WRITE_DONE
    S->>M: WRITE_DONE
    M->>C: COMMIT (key becomes visible)
    Note over M: worker exit, unknown write or lost link:<br/>revoke the domain registration, then reclaim
```

The GPU service reports its connected memory node's ID and epoch to MaruServer on each heartbeat, starting before workers attach. For both PROBE and LOOKUP_AND_PIN, a remote HIT requires a committed copy in an active pool of that memory-node run and live sessions on both nodes. If a key has several copies, MaruServer selects a readable location from the Catalog.

For a remote read, the worker performs LOOKUP_AND_PIN and validates the pool registration and generation. It issues RDMA READ directly into its staging, then copies the bytes to the GPU. Reads already in progress for the same location can be joined within one worker. Different workers use separate staging and READs. Read bytes are never published or retained as cached copies.

```mermaid
sequenceDiagram
    participant W as worker
    participant C as MaruServer
    participant M as maru-storage --role memory
    W->>C: LOOKUP_AND_PIN
    C-->>W: location, pin
    W->>M: RDMA READ into own staging
    W->>C: UNPIN (the bytes are in staging)
    W->>W: GPU copy, then return the staging slot
```

Unavailable keys, stale locations and failed READs produce a MISS and recomputation. The read path does not retry a failed read. A READ misses when it reaches the `timeout_s` of the GPU node's `remote` tier (30 s by default).

Synchronous loads use the same direct reader on the engine thread. A synchronous load with no free staging slot misses at once. After its READ is posted, the engine step waits for that READ until it completes or reaches its deadline.

Async loads run on the loader thread while vLLM keeps the request waiting. For chunk loads, `maru_load_read_depth` limits the number of READ batches in flight across requests on that thread. The loader consumes each request's results in batch order. When staging is short, it waits for an earlier READ to finish or reach its deadline, or for an earlier batch's GPU copies to free slots. It then reads as many chunks as fit. With no free slot, the load misses and vLLM recomputes the request.

If a batch fails, the loader cancels that load's later READs and vLLM recomputes from the first unconfirmed batch. Cancelling a posted READ removes it from the window. Its pin and staging slot stay held until the worker confirms a successful transfer.

For loads with multiple KV cache groups, the loader retrieves each batch and submits its copies before starting the next READ. It reports the load after its last copy event completes.

(node-capacity-lifetimes)=

## Capacity and lifetimes

Create tensors directly from the write handle's `buf` or the read lease's `view`. Never call `release()` on that memoryview or on a view from another buffer exporter backed by it. Release the read lease after the last read or GPU copy completes.

In remote worker staging, writes can hold up to the slot count minus the read reservation. Reads can use any free slot. A synchronous store skips that chunk when its write slots are full. Packed write-behind can retain a bounded GPU slab while its background thread waits for a staging slot.

| Store | Owner | Under capacity pressure |
|---|---|---|
| GPU `dram` | GPU node | Skip new stores; keep existing keys |
| GPU `local_cxl` | GPU node | Skip new stores; keep existing keys |
| GPU `remote` | Memory node | Shared memory-node LRU |
| Memory-node `dram` or `local_cxl` | Memory node | Shared memory-node LRU |

The memory node evicts eligible keys in LRU order across all writers. Pins and MaruServer's preserve policy protect keys. A reservation short of free pages wakes the eviction loop. The high and low watermarks govern eviction. The memory node can also evict below the high watermark to make space for the transfer reserve and one credit page.

A timed-out remote read immediately misses. A running worker continues tracking its transfer. A worker stopped by a CUDA error returns no resources.

| Resource | Release or reuse condition |
|---|---|
| Worker WRITE source slot | After D2H finishes, the worker releases the slot once it knows the WRITE was never posted or the transfer handle has finished, including a finished failure. An unfinished handle keeps its slot even after `UNKNOWN`. |
| Page awaiting COMMIT | Readers can see it as soon as the Catalog publishes it. An added result keeps it; a rejected or duplicate result frees it. If MaruServer cannot confirm the outcome, the page stays pending and the node run ends. |
| Memory-node write credit | Acceptance of WRITE_DONE releases the GPU node’s credit charge. The page stays PENDING with its COMMIT ticket. ADDED makes it READY. A confirmed duplicate or rejection releases the new page. Unused credit can be safely cancelled. `UNKNOWN` retires the write domain and quarantines its unsettled credit. Confirmed revocation of the domain's registration releases the quarantine. A failed revocation is not retried in the background. Pages whose revocation a later explicit fence or a clean shutdown cannot confirm stay held until the exit of the previous memory-node process is confirmed. |
| Catalog pin on the remote READ source | The worker unpins if no READ was posted or once it confirms a successful READ, including a late success after a MISS. A posted READ whose success remains unconfirmed keeps the pin. |
| Worker READ destination slot | A posted READ must succeed, all waiters must have taken or discarded their results, and all GPU consumers must finish. A late success permits release. If success remains unconfirmed, the slot stays held until process exit. |
| GPU-local credit of an ended worker | The node quarantines the worker's credited pages when it observes the process exit and frees them after a 5 s grace. The grace does not confirm that the worker's copies finished (see below). |
| Orphan source pin after a GPU-service run change | The old worker releases it, or its exit is verified and the 5 s GPU drain grace has passed. |
| CXL region hold | Its mapping or NIC registration is safely removed. |

On a GPU node with `dram` or `local_cxl`, the exit of a worker process quarantines its credited pages. After the 5 s grace, the node queues the worker's exit report, frees those pages and asks to clean up its region holds. Its Catalog pins go when MaruServer handles that exit. The RM's `--hold-grace` also defaults to 5 s but is configurable. The RM counts it from when it first confirms, on the same host, boot and PID namespace, that the process is gone, and drops holds confirmed against an earlier boot without a grace. The two timers are not guaranteed to expire together.

The grace does not confirm that the worker's D2H copies finished or that its write access ended. If an old D2H overwrites bytes after a new owner wrote them, the first COMMIT and later lookups can return wrong KV. Maru accepts this residual risk. A child forked after CUDA initialization without exec and CUDA MPS are deployments where this assumption has not been verified. An ended worker's H2D copies only into its own destination, which has no live consumer, so it does not damage shared sources. A live local reader keeps its pin and mapping until it releases the read; the grace is not a read lease. A time bound on a live reader follows a same-host monotonic deadline that is checked again after the copy, and a result past the deadline is discarded before it is handed over.

Each vLLM instance has a separate write domain within a GPU-node run. Ranks of that instance share the domain on that node. Before serving, the memory node prepares one spare write agent and registers its pools. A new domain takes that agent exclusively and the setup executor prepares its replacement in the background. If spare preparation fails, the node continues serving. A domain creates its own agent when no spare is available. All workers share a separate read registration.

A worker exit, stopped worker, uncertain write, lost control connection or `reserve_ttl_s` without a control request triggers revocation. While a write domain is being prepared, the memory node skips idle expiry for that GPU-node run. FENCE_DOMAIN revokes only the affected domain. Pages awaiting COMMIT stay with their tickets. A successful WRITE_DONE response follows the Catalog COMMIT result.

Time alone is not a fence. At `peer_quarantine_max` the memory node stops granting credit to that GPU node. The limit counts quarantined pages across all its runs. Failed service teardown retains mappings and prevents another run in that process.

A memory node accepts up to 64 worker NIXL agents per GPU node, with at most 1 MiB of metadata each, and up to 64 outstanding write registrations per GPU node, including registrations whose revocation failed.

When the GPU StorageService starts a new run, each worker closes admission to old READ locations before issuing new READs. After a persistent transfer failure or a CUDA error that stops a worker, restart the affected vLLM instance and verify that its old workers have exited.

A remote worker attaches once per GPU service run. If its connection ends during that run, the service fences its write domains and refuses further attachment by that worker. Remote loads and stores stop until the worker process restarts or the service starts a new run. A clean close unregisters and unmaps staging before DETACH, which releases its staging admission. An uncertain teardown keeps that admission until process exit. DRAM and `local_cxl` workers can reattach to the same run and keep their credit.

## Restarts and memory generations

At startup the StorageService reads the server epoch and the last node epoch for its node ID. MaruServer checks both when applying the initial `NODE_OPEN` (`ms3`). If MaruServer restarts during setup, the service repeats the handshake and retries the initial open only while the new server has no run registered for that node ID. An identical initial request returns the live session and memory peer. Dynamic runs query registrations by version and cursor. Renewal identifies the original manifest and the expired session’s epochs. The session negotiates its capabilities again. It preserves the run's pools, committed keys and pins. A closed or superseded run cannot renew.

A MaruServer restart loses the Catalog. Services and workers need new sessions, and engines recompute misses. A DRAM pool ends with its service run. After a conditional OPEN succeeds on the same MaruServer and host boot, the Catalog can adopt a listed `local_cxl` region with the same RM domain, region ID, capacity and page size. Earlier holds still govern page reuse.

A memory-node extension can report `memory_generation()`. A changed generation, or an unknown generation beyond the grace period, revokes registrations and ends the run, invalidating old locations. An unknown generation at startup prevents service. HELLO advertises the extension's supported actions, and unsupported actions are rejected. See {doc}`read_hints` for the extension contract.

## Configuration

`maru-storage --role gpu --config gpu.json --check` and `maru-storage --role memory --config memory.json --check` validate JSON and print resolved defaults without starting pools, RDMA or a NIXL agent. Start each service with the same command without `--check`. Select the service role with `--role` (default `gpu`). JSON has no `role` field. Unknown and duplicate keys are rejected.

Common keys:

| Key | Default | Rule |
|---|---|---|
| `node_id` | Required | Unique stable node name; starts with a letter or digit, followed by letters, digits, `.`, `_` or `-` |
| `server` | Required | One MaruServer URL per deployment. `--check` verifies only that the string is nonempty. |
| `page_size` | Required | Default budget unit and page stride for fixed-pool peers |
| `state_dir` | `/run/maru` | Writable service state and ownership-lock directory |
| `tiers` | Required | Exactly one store |
| `budgets` | Derived | Credit, pending-write and reserve limits |

GPU-only keys are `socket` (default `/run/maru/node.sock`), `socket_group` (default service group; a named group must exist) and `local_pin` (only `false` is supported). The socket mode is `0660`. Memory-only keys are `remote_server` and `region_extension`.

| Store key | Default | Rule |
|---|---|---|
| `dram.size` | Required | At least one page; capacity uses whole pages |
| `dram.hugepage` | `false` | Uses ordinary memfd pages by default. Set to `true` with huge pages reserved for the pool. |
| `local_cxl.size` | Required to serve | Maximum owned backing bytes across all page sizes, including alignment and quarantine. |
| `local_cxl.region_size` | 1 GiB rounded down to whole configured pages, at least one page | Fixed request size. Only whole pages fit in the aligned region. |
| `local_cxl.rm` | `127.0.0.1:9850` | Resource Manager address as `host:port` or `unix:/path`. Use `unix:/absolute/path/to/rm.sock` for FD regions. |
| `local_cxl.visibility` | `coherent` | Only `coherent` is accepted. The node does not write back or invalidate host caches. Handing a CXL region between different hosts is not supported. |
| `local_cxl.dax_path` | Any device the RM serves | A DAX device path, or a list of them. New regions come from the listed devices in order: the next one is used once a device has no room. Regions taken over from the previous run keep their device. |
| `high_watermark`, `low_watermark` | `0.9`, `0.8` | Memory nodes only; `0 < low < high <= 1` |

GPU-local and memory-node DRAM and CXL begin preparing whole regions in the background as soon as the service is available. DRAM allocates and maps up to the configured tier `size` from startup. CXL obtains this memory from the RM at startup. The node limits ownership to 4,096 regions, including unconfirmed allocations. A memory node registers each prepared range for READ. It registers a region for active WRITE domains and the spare writer when it assigns the region, before granting credit from it. A failed spare registration schedules a replacement.

When a store needs space for its object size, the node assigns a prepared region to that page size and publishes the pool to the Catalog and its peers or local workers. During preparation, a grant can be partial. GPUs relay versioned READ updates to their workers. Each worker acknowledges its mapping before receiving credit from the pool. A read with an incomplete mapping returns a miss.

The Catalog accepts OPEN inputs and returns registrations in pages of up to 1,024 rows. It adopts or removes previous pools once it has the complete manifest. A recovered region keeps its original capacity and stride. A live run registers an additional pool with `NODE_POOL_ADD`.

When a GPU node has no prepared region or capacity left for a page size, it takes back a region of another page size whose pages are all free and whose page size no attached writer uses: workers unmap it, MaruServer removes it with `NODE_POOL_REMOVE` (negotiated as `pool_reclaim_v1` and refused while the pool has Catalog entries), and the node registers it for the new page size. A region that a worker has not unmapped is not reused until it is.

A memory node takes back an all-free region of another page size the same way. When a store finds neither such a region nor a prepared one, nor a page of its own size to evict, the memory node refuses that store and drains the least recently used region of another page size in the background. A page size that would retire a page of its own for a store takes such a region instead when every READY page of the region was last used before that page: a store that came up short keeps the credit already granted and the rest of it is refused unless space of that size is already on its way, and after a granted store the next eviction pass compares before it retires pages of that size. A page to retire that was recovered at startup and not read since, a region holding a page that eviction skips, the region a pin kept at that page size's last attempt while it is not used or registered again, another hand-over in progress, or no peer row left keeps eviction on the page size's own pages. One region is handed over at a time: the node stops credit from the region and retires its pages, and if the Catalog keeps a page (pinned or preserved) the region returns to its page size; otherwise the node registers the same mapping again for the new page size and publishes it before granting credit from it, and ends the run if that publication fails. GPU nodes and workers negotiate `pool_reclaim_v1` to take the newer registration of a pool, so an earlier location misses, and each registration adds one peer row, up to 4,096 per run.

For allocator plugin FD regions, leave `local_cxl.dax_path` unset. If the allocator rounds up the region size, the full region counts against `local_cxl.size`. Workers use the RM Unix address from StorageService and map the fd from `NODE_HOLD` at offset 0. They use the default `cudaHostRegister` flags. If registration fails, GPU copies use the existing staging path for pageable buffers.

A memory node with `remote_server` maps its `local_cxl` FD regions and registers the mappings with NIXL before advertising the pools. The allocator must provide mappings the NIC can register. If a registration fails during startup, the node stops before publishing pools or answering HELLO as ready. It revokes earlier registrations and unmaps them before dropping their RM holds. If revocation fails, it keeps the mappings and holds.

`remote` is GPU-only and accepts these keys in its tier object:

| Key | Default | Rule |
|---|---|---|
| `url` | Required | One memory endpoint per GPU StorageService, `host:port`, optionally prefixed with `tcp://`; port 1–65535 |
| `key_file` | Required | Shared deployment key readable by the service |
| `rdma_device` | Empty | UCX chooses the NIC unless a device is specified |
| `timeout_s` | `30` | Positive transfer/control timeout in seconds |
| `writer_setup_timeout_s` | `30` | A new write domain gets the larger of this value and `timeout_s` for writer setup. The GPU adds the requested `WRITE_WAIT` time and one control RPC timeout for the reply. If setup exceeds its budget and misses the control deadline, the GPU node closes the connection and ends the run. Set the setup budget below the memory node's `reserve_ttl_s`. A connected origin's credit idle period restarts when setup completes. |
| `staging_size` | Derived at ATTACH | Per worker, at least two whole slots. Dynamic pools round an explicit size down to the negotiated stride. |
| `staging_max_bytes` | Unlimited | Optional node-wide admission cap, at least `staging_size` |
| `quarantine_max` | Half of `staging_size` | Clamped to one negotiated stride through the effective staging size in dynamic mode |
| `write_hints` | `false` | Send supported advisory write actions during reservation |
| `write_wait_ms` | `50` | Integer 0–10000. Zero disables preparation waits. The memory node grants credits immediately if its write-wait thread is busy or the wait reaches or exceeds the remaining credit TTL. Those grants still send write advice with no wait. |

The worker advertises its largest object and the number of objects it can store in a scheduler step. Write-behind includes the longest prompt for packed full-attention groups. Other groups and layerwise layouts use the step count. For a store count `N` and load fraction `f`, ATTACH requests `ceil(N / (1 - f))` slots. The connector reserves half for loads when asynchronous transfers are enabled.

Without an estimate, ATTACH starts with the larger of 64 slots and 1 GiB rounded up to whole slots. It raises the count as needed to cover two slots and any explicit `quarantine_max`. Only workers without negotiated `grant_progress_v1` have this derived request capped at 8 GiB rounded down to whole slots. An explicit `staging_size` overrides the derived request. Stores skip objects that do not fit.

Size an explicit `staging_max_bytes` for the number of simultaneous workers, including TP and DP ranks. Admission checks host and cgroup headroom as well as this node-wide cap. If a new staging allocation exceeds the available budget, a worker with `grant_progress_v1` can receive a smaller allocation of at least two whole slots. A worker with this capability confirms its registered bytes and write slots at READ_JOIN. A fixed-size worker needs room for the full request. Remote staging has no `hugepage` option.

`remote_server` accepts `listen` and `key_file` (both required), `rdma_device` (empty by default), `reserve_ttl_s` (positive, default `60`; how long a GPU node run may send no control request before its open write domains are fenced), `peer_quarantine_max` (positive bytes, default twice the **memory node's** derived `credit_max_bytes`) and `quarantine_max` (positive bytes, default `max(page_size, tier size / 8)` for dynamic pools). Configure it on a memory node to serve remote workers.

`region_extension` requires a memory-node `local_cxl` store. Its keys are `name` (required), `config` (empty string), `generation_poll_s` (`0.1`), `generation_grace_s` (`2.0`) and `hint_requests_max` (`4096`). Both intervals and the integer request limit must be positive.

### Budgets

| Budget | Sized local store default |
|---|---|
| `credit_total_max_bytes` | 25% of store size |
| `credit_max_bytes` | Node total rounded down to whole pages, at least one page |
| `credit_refill_high` | Smaller of the worker cap and `max(16 pages, 512MiB)`, rounded down to whole pages |
| `credit_refill_low` | 25% of high |
| `commit_pending_max_bytes` | Node total |

Workers with directly mapped GPU-node pools refill credit in advance. Remote workers use credit in advance when the worker, GPU service or memory node lacks `staged_store_v1`. The memory node advertises support in HELLO and the GPU service negotiates it with the worker at ATTACH. With `staged_store_v1`, the GPU service tracks the worker, write domain and operation for each remote grant. The memory node sets the destination capacity for all writers. Its shared credit budget, pending-write threshold, quarantine limits and eligible free pages above the transfer reserve govern grants. Each object uses one whole page at the negotiated stride, including TP slices smaller than that page. PENDING pages remain exclusively owned until the COMMIT result is known.

`transfer_reserve_bytes` defaults to zero and accepts a byte size or a map keyed by `dram` or `local_cxl`. Credit excludes these bytes. Memory nodes copy no KV data themselves; they retain this setting and evict as needed to make one credit page available beyond the reserve. Memory nodes reject the worker-only `credit_max_bytes`, `credit_refill_low` and `credit_refill_high` keys.

Validation requires `credit_refill_low <= credit_refill_high <= credit_max_bytes <= credit_total_max_bytes`, at least one page of worker credit, and, for a sized local store, total credit plus pending writes plus transfer reserve no greater than capacity. Sizes accept integer bytes or binary suffixes such as `M`, `MiB`, `G` and `GiB`.

### GPU DRAM

```json
{
  "node_id": "gpu-1",
  "server": "tcp://127.0.0.1:5556",
  "page_size": "32MiB",
  "tiers": [{"store": "dram", "size": "16GiB", "hugepage": false}]
}
```

### GPU local CXL

```json
{
  "node_id": "gpu-1",
  "server": "tcp://127.0.0.1:5556",
  "page_size": "32MiB",
  "tiers": [{"store": "local_cxl", "size": "16GiB", "region_size": "1GiB", "rm": "127.0.0.1:9850", "visibility": "coherent"}]
}
```

### GPU remote and memory node

GPU configuration for four workers with 2 GiB of staging each.

```json
{
  "node_id": "gpu-1",
  "server": "tcp://192.0.2.1:5556",
  "page_size": "32MiB",
  "tiers": [{"store": "remote", "url": "192.0.2.10:9871", "key_file": "/etc/maru/maru.key", "staging_size": "2GiB", "staging_max_bytes": "8GiB"}]
}
```

Memory-node configuration:

```json
{
  "node_id": "memory-1",
  "server": "tcp://192.0.2.1:5556",
  "page_size": "32MiB",
  "tiers": [{"store": "local_cxl", "size": "16GiB", "region_size": "1GiB", "rm": "127.0.0.1:9850"}],
  "remote_server": {"listen": "192.0.2.10:9871", "key_file": "/etc/maru/maru.key"}
}
```

Memory-node DRAM configuration:

```json
{
  "node_id": "memory-1",
  "state_dir": "/run/maru-memory-1",
  "server": "tcp://192.0.2.1:5556",
  "page_size": "32MiB",
  "tiers": [{"store": "dram", "size": "16GiB", "hugepage": true}],
  "remote_server": {
    "listen": "192.0.2.10:9871",
    "key_file": "/etc/maru/maru.key",
    "reserve_ttl_s": 60,
    "peer_quarantine_max": "1GiB"
  }
}
```

Use matching page sizes for the stores and workers. Run the same software release on MaruServer, services and workers. The memory-node endpoint checks the wire version and required capabilities. Use a shared key on GPU services and memory nodes; MaruServer does not need that key. Remote processes default to `UCX_TLS=rc,dc,cuda_copy` and `UCX_RCACHE_ENABLE=n`; explicit settings must preserve checked RC/DC transports and disable registration caching. See {doc}`../getting_started/installation` and {ref}`deployment key setup <quickstart-deployment-key>`.
