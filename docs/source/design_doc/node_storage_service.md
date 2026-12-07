# Node StorageService

The node backend (selected by `maru_node`) runs MaruServer (`maru-server --backend node`). MaruServer keeps the Catalog of the node backend: published keys, their locations and pins. The GPU StorageService (`maru-storage --role gpu`) serves one `dram`, `local_cxl`, `remote` or `ssd` store. The memory StorageService (`maru-storage --role memory`) owns one `dram` or `local_cxl` pool. The directly mapped `cxl` backend runs MaruServer (`maru-server --backend cxl`) with a separate key registry.

## Processes and data paths

| Process | Responsibility |
|---|---|
| MaruServer | Catalog, node and worker sessions, publication, pins and retirement |
| `maru-storage --role gpu` | GPU-node pools, worker attachment, credit, memory-node control and SSD direct I/O |
| `maru-storage --role memory` | Memory-node pools, RDMA registrations, publication and shared LRU eviction |
| vLLM worker | GPU copies and, with `remote`, direct RDMA READ and WRITE |
| Resource Manager | CXL region ownership and holds; needed for `local_cxl` |

![Remote workers look up and pin keys in the Catalog, then transfer KV between their staging and the registered memory-node pool over RDMA. The GPU StorageService manages credit. The memory StorageService commits keys and evicts eligible unpinned keys under capacity pressure.](../image/node_remote.png)

The figure shows `remote`. For `dram` and `local_cxl`, workers map the node-owned pool and copy directly between that mapping and GPU memory. With `remote`, the GPU service carries control messages; KV bytes move through each worker's own staging. Workers and their GPU service must share a PID namespace so the service can verify process identity and exit. With `ssd`, the GPU service reads and writes the SSD file directly to and from each worker's staging, and the worker copies between staging and GPU memory.

## Stores and reads

Engines on the same GPU node can share local keys when their namespace and KV geometry match. To store a key, the worker obtains credit, fills its page and reports write completion. The service publishes the key through Catalog COMMIT after the payload write completes. A local read pins the Catalog location and uses the mapped page until its GPU copy completes.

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

For a remote store, the GPU service reserves memory-node pages and obtains the instance's write registration for that GPU-node run. The worker copies GPU bytes into its registered staging, issues RDMA WRITE to those pages, and reports completion. The memory node publishes the key with Catalog COMMIT. The committed key belongs to the memory node and can outlive the storing GPU worker or its GPU StorageService.

```mermaid
sequenceDiagram
    participant W as worker
    participant S as maru-storage
    participant M as maru-storage --role memory
    participant C as MaruServer
    W->>S: CREDIT
    S->>M: RESERVE (instance write domain)
    W->>W: GPU copy into own staging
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

In remote worker staging, writes can hold up to the slot count minus the read reservation. Reads can use any free slot. A store skips the chunk when staging is full or writes already hold their share.

| Store | Owner | Under capacity pressure |
|---|---|---|
| GPU `dram` | GPU node | Skip new stores; keep existing keys |
| GPU `ssd` | Local GPU node through sealed staging | Skip new stores when full |
| GPU `local_cxl` | GPU node | Skip new stores; keep existing keys |
| GPU `remote` | Memory node | Shared memory-node LRU |
| Memory-node `dram` or `local_cxl` | Memory node | Shared memory-node LRU |

The memory node evicts eligible keys in LRU order across all writers. Pins and MaruServer's preserve policy protect keys. The high and low watermarks govern eviction. The memory node can also evict below the high watermark to make space for the transfer reserve and one credit page.

A timed-out remote read immediately misses. A running worker continues tracking its transfer. A worker stopped by a CUDA error returns no resources.

| Resource | Release or reuse condition |
|---|---|
| Worker WRITE source slot | After D2H finishes, the worker releases the slot once it knows the WRITE was never posted or the transfer handle has finished, including a finished failure. An unfinished handle keeps its slot even after `UNKNOWN`. |
| Memory-node write credit | A completed write passes to its COMMIT ticket. Unused credit can be safely cancelled. `UNKNOWN` retires the write domain. Its unconfirmed pages stay quarantined until registration revocation succeeds or a memory-node restart is verified. |
| Catalog pin on the remote READ source | The worker unpins if no READ was posted or once it confirms a successful READ, including a late success after a MISS. A posted READ whose success remains unconfirmed keeps the pin. |
| Worker READ destination slot | A posted READ must succeed, all waiters must have taken or discarded their results, and all GPU consumers must finish. A late success permits release. If success remains unconfirmed, the slot stays held until process exit. |
| Orphan source pin after a GPU-service run change | The old worker releases it or its exit is verified. |
| CXL region hold | Its mapping or NIC registration is safely removed. |

Each vLLM instance has a separate write domain within a GPU-node run. Ranks of that instance share the domain on that node. Each domain has its own write agent and registration. All workers share a separate read registration.

A worker exit, stopped worker, uncertain write, lost control connection or `reserve_ttl_s` without a control request triggers revocation. While a write domain is being prepared, the memory node skips idle expiry for that GPU-node run. FENCE_DOMAIN revokes only the affected domain. Pages awaiting COMMIT stay with their tickets. A successful WRITE_DONE response follows the Catalog COMMIT result.

Time alone is not a fence. At `peer_quarantine_max` the memory node stops granting credit to that GPU node. The limit counts quarantined pages across all its runs. Failed service teardown retains mappings and prevents another run in that process.

A memory node accepts up to 64 worker NIXL agents per GPU node, with at most 1 MiB of metadata each, and up to 64 outstanding write registrations per GPU node, including registrations whose revocation failed.

When the GPU StorageService starts a new run, each worker closes admission to old READ locations before issuing new READs. After a persistent transfer failure or a CUDA error that stops a worker, restart the affected vLLM instance and verify that its old workers have exited.

A remote worker attaches once per GPU service run. If its connection ends during that run, the service fences its write domains and refuses further attachment by that worker. Remote loads and stores stop until the worker process restarts or the service starts a new run. A clean close unregisters and unmaps staging before DETACH, which releases its staging admission. An uncertain teardown keeps that admission until process exit. DRAM and `local_cxl` workers can reattach to the same run and keep their credit.

## Restarts and memory generations

At startup the StorageService reads the server epoch and the last node epoch for its node ID. MaruServer checks both when applying the initial `NODE_OPEN` (`ms2`). If MaruServer restarts during setup, the service repeats the handshake and retries the initial open only while the new server has no run registered for that node ID. An identical initial request returns the live session with its pool registrations and memory peer. Renewal carries the original pool and RM registrations and the expired session's epochs. The session negotiates its capabilities again. It preserves the run's pools, committed keys and pins. A closed or superseded run cannot renew.

A MaruServer restart loses the Catalog. Services and workers need new sessions, and engines recompute misses. A DRAM pool ends with its service run. After a conditional OPEN succeeds on the same MaruServer and host boot, the Catalog can adopt a listed `local_cxl` region with the same RM domain, region ID, capacity and page size. Earlier holds still govern page reuse.

A memory-node extension can report `memory_generation()`. A changed generation, or an unknown generation beyond the grace period, revokes registrations and ends the run, invalidating old locations. An unknown generation at startup prevents service. HELLO advertises the extension's supported actions, and unsupported actions are rejected. See {doc}`read_hints` for the extension contract.

## Configuration

`maru-storage --role gpu --config gpu.json --check` and `maru-storage --role memory --config memory.json --check` validate JSON and print resolved defaults without starting pools, RDMA or a NIXL agent. Start each service with the same command without `--check`. Select the service role with `--role` (default `gpu`). JSON has no `role` field. Unknown and duplicate keys are rejected.

Common keys:

| Key | Default | Rule |
|---|---|---|
| `node_id` | Required | Unique stable node name; starts with a letter or digit, followed by letters, digits, `.`, `_` or `-` |
| `server` | Required | One MaruServer URL per deployment. `--check` verifies only that the string is nonempty. |
| `page_size` | Required | Positive byte size; must hold the largest stored object |
| `state_dir` | `/run/maru` | Writable service state and ownership-lock directory |
| `tiers` | Required | Exactly one store |
| `budgets` | Derived | Credit, pending-write and reserve limits |

GPU-only keys are `socket` (default `/run/maru/node.sock`), `socket_group` (default service group; a named group must exist) and `local_pin` (only `false` is supported). The socket mode is `0660`. Memory-only keys are `remote_server` and `region_extension`.

| Store key | Default | Rule |
|---|---|---|
| `dram.size` | Required | At least one page; capacity uses whole pages |
| `dram.hugepage` | `false` | Uses ordinary memfd pages by default. Set to `true` with huge pages reserved for the pool. |
| `local_cxl.size` | Required to serve | Store size limit, at least `region_size`. The service requests regions up to this size. Whole regions can take usable capacity above it. |
| `local_cxl.region_size` | `max(1GiB, ceil(size / 1024))`, rounded up to a multiple of `page_size` | At least one page and a multiple of `page_size` |
| `local_cxl.rm` | `127.0.0.1:9850` | Resource Manager address |
| `local_cxl.visibility` | `coherent` | `coherent` or `flush` |
| `local_cxl.dax_path` | Any device the RM serves | A DAX device path, or a list of them. New regions come from the listed devices in order: the next one is used once a device has no room. Regions taken over from the previous run keep their device. |
| `high_watermark`, `low_watermark` | `0.9`, `0.8` | Memory nodes only; `0 < low < high <= 1` |

Each usable `local_cxl` region is one pool. A node registers at most 1,024 pools. `NODE_OPEN` lists every pool in the current run. MaruServer uses this list to decide which pools from the previous run to adopt or remove.

`remote` is GPU-only and accepts these keys in its tier object:

| Key | Default | Rule |
|---|---|---|
| `url` | Required | One memory endpoint per GPU StorageService, `host:port`, optionally prefixed with `tcp://`; port 1–65535 |
| `key_file` | Required | Shared deployment key readable by the service |
| `rdma_device` | Empty | UCX chooses the NIC unless a device is specified |
| `timeout_s` | `30` | Positive transfer/control timeout in seconds |
| `writer_setup_timeout_s` | `30` | A new write domain gets the larger of this value and `timeout_s` for writer setup. The GPU adds the requested `WRITE_WAIT` time and one control RPC timeout for the reply. If setup exceeds its budget and misses the control deadline, the GPU node closes the connection and ends the run. Set the setup budget below the memory node's `reserve_ttl_s`. A connected origin's credit idle period restarts when setup completes. |
| `staging_size` | `max(1GiB, 64 * page_size)`, rounded up to a multiple of `page_size` | Per worker; at least two whole pages and a multiple of `page_size` |
| `staging_max_bytes` | `staging_size` | Node-wide admission cap; at least `staging_size` |
| `quarantine_max` | Half of `staging_size` | Between one page and `staging_size` |
| `write_hints` | `false` | Send supported advisory write actions during reservation |
| `write_wait_ms` | `50` | Integer 0–10000. Zero disables preparation waits. The memory node grants credits immediately if its write-wait thread is busy or the wait reaches or exceeds the remaining credit TTL. Those grants still send write advice with no wait. |

Set `staging_max_bytes` for the number of simultaneous workers, including TP and DP ranks. The service rejects attachment when another worker's staging would exceed this cap. Remote staging has no `hugepage` option.

`ssd` is GPU-only and accepts these keys in its tier object:

| Key | Default | Rule |
|---|---|---|
| `path` | Required | Absolute directory for `pool.data` on a supported local SSD (see {ref}`ssd-requirements`) |
| `size` | Required | At least two pages; capacity uses whole pages |
| `staging_size` | `max(1GiB, 64 * page_size)`, rounded up to a multiple of `page_size` | Per worker; at least two whole pages and a multiple of `page_size` |
| `staging_max_bytes` | `8 * staging_size` | Node-wide cap for live and retired staging; at least `staging_size` |
| `hugepage` | `false` | Back staging with default huge pages; `staging_size` must then hold whole huge pages |
| `io_threads` | `8` | Positive integer; service threads issuing direct reads and writes |
| `instance_inflight_max_bytes` | `staging_max_bytes` | At least one page; admitted SSD read and write bytes per vLLM instance, across its TP and DP workers. Each worker is also limited to its `staging_size`. |
| `io_inflight_max_bytes` | `4 * io_threads * page_size` | At least one page; SSD bytes queued or running on the I/O threads |
| `timeout_s` | `30` | Read deadline and maximum startup drain wait, in seconds. While an SSD write has been outstanding this long, the service grants no new credit. |

`remote_server` accepts `listen` and `key_file` (both required), `rdma_device` (empty by default), `reserve_ttl_s` (positive, default `60`; how long a GPU node run may send no control request before its open write domains are fenced), `peer_quarantine_max` (positive bytes, default twice the **memory node's** derived `credit_max_bytes`) and `quarantine_max` (positive bytes, default `max(page_size, registered capacity / 8)`). Configure it on a memory node to serve remote workers.

`region_extension` requires a memory-node `local_cxl` store. Its keys are `name` (required), `config` (empty string), `generation_poll_s` (`0.1`), `generation_grace_s` (`2.0`) and `hint_requests_max` (`4096`). Both intervals and the integer request limit must be positive.

### Budgets

| Budget | Sized local store | GPU `remote` store | GPU `ssd` store |
|---|---|---|---|
| `credit_total_max_bytes` (shared by writers) | 25% of store size | `max(16 pages, 512MiB)` | Smaller of `max(16 pages, 512MiB)` and 25% of store size, at least one page |
| `credit_max_bytes` (per worker) | Node total rounded down to whole pages, at least one page | Same | Same |
| `credit_refill_high` | Smaller of the worker cap and `max(16 pages, 512MiB)`, rounded down to whole pages | Same | Same |
| `credit_refill_low` | 25% of high | 50% of high | 25% of high |
| `commit_pending_max_bytes` | Node total | Node total | Node total |

With 32 MiB pages, one remote writer can keep 16 pages at hand. This covers a 4,096-token document when each 256-token chunk occupies one page. When unused credit drops below eight pages, the background refill requests the gap to 16 in one batched RESERVE, subject to available credit and the protocol batch limit. A worker can also request credit before a step's forward pass. The default engine-thread credit wait is zero. A store skips a chunk if the refill has yet to arrive and the worker has used its last credit.

Each stored chunk takes one whole page, also under tensor parallelism where a rank's share of the chunk is smaller. Size `credit_max_bytes` for one rank's page demand in a store step plus the pages it still holds until earlier writes settle, and `credit_total_max_bytes` for all ranks that store at the same time.

The memory node grants pages from its own shared credit budget and free pool space above the transfer reserve. Granted pages occupy pool capacity even while idle in a worker's credit cache. For simultaneous writers, size the GPU node's total for their combined demand and the memory node's credit budget for the GPU nodes it serves. Larger grants can leave more unconfirmed pages in quarantine after a failed fence. The memory node checks its per-peer and global quarantine thresholds before granting new reservations.

`transfer_reserve_bytes` defaults to 5% of each local memory store's size and accepts a byte size or a map keyed by `dram` or `local_cxl`. An `ssd` store has no transfer reserve and ignores this setting. Credit excludes these bytes. Memory nodes copy no KV data themselves; they retain this setting and evict as needed to make one credit page available beyond the reserve. Memory nodes reject the worker-only `credit_max_bytes`, `credit_refill_low` and `credit_refill_high` keys.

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

GPU configuration for four writers, each with 2 GiB of staging and up to 512 MiB of credit:

```json
{
  "node_id": "gpu-1",
  "server": "tcp://192.0.2.1:5556",
  "page_size": "32MiB",
  "budgets": {"credit_total_max_bytes": "2GiB", "credit_max_bytes": "512MiB"},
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

## Local SSD store

The GPU service registers a local SSD pool with `ssd_v1`. Each worker negotiates `ssd_stage_v1` and receives a new size-sealed staging memfd on each attachment. The service owns the only file descriptor for `pool.data`. It issues aligned direct reads and writes between the file and staging. A write becomes visible after the Catalog commits it. A read holds its staging page through the final service answer and any GPU copy.

Configure one GPU tier, for example `{"store":"ssd","path":"/mnt/nvme/maru","size":"1TiB","staging_size":"2GiB"}`. The service creates and preallocates `pool.data` and locks it for its lifetime. Keep this file in place while serving. To reinitialize, stop the service and retire its Catalog entries before replacing the file. A restart on the same boot and Catalog can adopt the same file at the next generation. Before registering its pools, a new run waits up to the SSD tier's `timeout_s` for the previous run's I/O to drain. If the deadline expires, the run serves without SSD and the Catalog drops the old SSD entries.

(ssd-requirements)=

### Requirements

The service checks the directory and `pool.data` when it starts and refuses to serve the store unless:

- The directory is on a local ext4 or XFS filesystem.
- That filesystem's block device is an NVMe namespace or one of its partitions. Device-mapper, MD RAID and loop devices are refused.
- The namespace's NVMe subsystem has exactly one controller, using the PCIe transport. NVMe over Fabrics and multipath subsystems are refused.
- `/sys/dev/block` and `/sys/class/nvme-subsystem` are readable, also inside a container.
- `pool.data` takes direct I/O with a known alignment, and `page_size` is a multiple of it. On ext4 this excludes `data=journal` mounts and encrypted, data-journaled, verity or inline-data files, including files created in encrypted or data-journaled directories.
- No other service holds `pool.data`, and `pool.data` is a regular file, not a symbolic link. A directory lock only serializes opening the file.
- An existing `pool.data` has the configured size, page size, node ID and direct I/O alignment.

### Sizing

Each stored object takes one page-sized slot, and I/O transfers only the object's length rounded up to the direct I/O alignment. Under tensor parallelism each rank stores its own share of a chunk, so set `page_size` close to the largest object one rank stores. A larger page leaves the rest of each slot unused and enlarges the default staging, which holds at least 64 pages per worker.

Allow node and cgroup memory for `staging_max_bytes`, including retired mappings. The default admits eight worker staging buffers. Each buffer must contain at least two whole pages. With `hugepage` enabled it must also contain whole default huge pages. A worker whose attachment exceeds the budget computes misses while it reconnects in the background.

### Loads and stores

An SSD node advises async loads. A STAGE misses when it reaches the SSD tier's `timeout_s` (30 s by default), measured from when the worker queues it. A synchronous load can block the engine until this deadline for a read it issued immediately. Background loads and stores can wait up to 2 ms for a staging lock, bounded by any read deadline. The engine tries the lock once. Unavailable staging pages or an expired read deadline produce a miss. Late I/O retains its page until the final response or connection retirement. SSD loads read chunkwise objects in leased batches, so SSD nodes reject layerwise format and overlapped loads at startup, as remote nodes do. Writes have no deadline. A write keeps its slot until its I/O ends. While the oldest SSD write has been outstanding for `timeout_s`, the service grants no new credit: workers still store with credit already at hand, and stores without credit skip.

ATTACH reports the maximum pages per SSD frame: the smallest of the staging pages, both in-flight caps in pages and the protocol batch limit. An async chunk load takes at most the staging pages divided by `maru_load_read_depth` + 1 chunks per batch, so its reads in flight and one copying batch fit in staging, and reduces its read depth to the number of batches that fit within the frame limit. An async group load, which reads one batch at a time, takes at most the staging pages divided by `maru_load_read_depth` per batch. For a batch larger than the frame limit, the worker issues each frame once, after the preceding frame's answer. Each frame has its own deadline from when it is queued. A frame still waiting for the preceding answer misses when that answer's deadline passes. A busy service can refuse a frame immediately.
