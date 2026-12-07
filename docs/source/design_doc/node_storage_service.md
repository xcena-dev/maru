# Node StorageService

The node backend (selected by `maru_node`) runs MaruServer (`maru-server --backend node`). MaruServer keeps the Catalog of the node backend: published keys, their locations and pins. The GPU StorageService (`maru-storage --role gpu`) serves one `dram`, `local_cxl`, `remote` or `ssd` store. The memory StorageService (`maru-storage --role memory`) owns one `dram`, `local_cxl` or `ssd` store. The directly mapped `cxl` backend runs MaruServer (`maru-server --backend cxl`) with a separate key registry.

## Processes and data paths

| Process | Responsibility |
|---|---|
| MaruServer | Catalog, node and worker sessions, publication, pins and retirement |
| `maru-storage --role gpu` | GPU-node pools, worker attachment, credit, memory-node control and SSD direct I/O |
| `maru-storage --role memory` | Pool and staging registrations, SSD I/O, publication and DRAM/CXL eviction |
| vLLM worker | GPU copies and, with `remote`, direct RDMA READ and WRITE |
| Resource Manager | CXL region ownership and holds; needed for `local_cxl` |

![Remote workers look up and pin keys in the Catalog, then transfer KV between their staging and the registered memory-node pool over RDMA. The GPU StorageService manages credit. The memory StorageService commits keys and evicts eligible unpinned keys under capacity pressure.](../image/node_remote.png)

The figure shows a remote DRAM or CXL store. A memory-node SSD uses separate read and write staging in the memory node's DRAM. In both cases the GPU service carries control messages and KV bytes move through each worker's own staging. Workers and their GPU service share a PID namespace so the service can verify process identity and exit. With GPU-local `dram` or `local_cxl`, workers map the pool and copy directly between that mapping and GPU memory. With GPU-local `ssd`, the GPU service transfers file bytes to and from each worker's staging.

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

For remote DRAM or CXL, the GPU service reserves memory-node pages and obtains the instance's write registration for that GPU-node run. The worker copies GPU bytes into its registered staging, issues RDMA WRITE to those pages, and reports completion. The memory node publishes the key with Catalog COMMIT. The committed key belongs to the memory node and can outlive the storing GPU worker or its GPU StorageService.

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

For a remote DRAM or CXL read, the worker performs LOOKUP_AND_PIN and validates the pool registration and generation. It issues RDMA READ directly into its staging, then copies the bytes to the GPU. Reads already in progress for the same location can be joined within one worker. Different workers use separate staging and READs. Read bytes are never published or retained as cached copies.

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

For a remote SSD read, the Catalog returns an SSD file location and pin. The GPU service relays STAGE to the memory node, which reads the file into its shared RDMA read region and returns READY with a lease and offset. After the frame answer the worker queues UNPIN once per pinned request. It validates the READY and session, then issues RDMA READ into worker staging. A successful transfer permits UNSTAGE(DONE). The worker checks the session and run again before handing the bytes to the GPU. Busy staging, a lost answer or an uncertain transfer produces a MISS.

Unavailable keys, stale locations and failed READs produce a MISS and recomputation. The read path does not retry a failed read. A READ misses when it reaches the `timeout_s` of the GPU node's `remote` tier (30 s by default).

A synchronous remote SSD load returns MISS before Catalog lookup. Enable async loading to read this peer. The loader uses the GPU remote tier’s timeout and worker slot count, and the frame limit advertised by the memory node. Synchronous remote DRAM and CXL loads use the direct reader on the engine thread. A synchronous load with no free staging slot misses at once. After its READ is posted, the engine step waits for that READ until it completes or reaches its deadline.

Async loads run on the loader thread while vLLM keeps the request waiting. For chunk loads, `maru_load_read_depth` limits the number of READ batches in flight across requests on that thread. The loader consumes each request's results in batch order. For direct DRAM and CXL reads, when staging is short it waits for an earlier READ to finish or reach its deadline, or for an earlier batch's GPU copies to free slots. It then reads as many chunks as fit. With no free slot, the load misses and vLLM recomputes the request.

If a batch fails, the loader cancels that load's later READs and vLLM recomputes from the first unconfirmed batch. Cancelling a posted READ removes it from the window. A direct DRAM/CXL READ retains its pin and destination slot until the worker confirms a successful transfer. An SSD READ retains its destination slot under the same rule. Its source pin covers the STAGE operation.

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
| GPU `remote` | Connected memory node | Uses the capacity policy of its store |
| Memory-node `dram` or `local_cxl` | Memory node | Shared memory-node LRU |
| Memory-node `ssd` | Memory node | Skip new stores when file slots or write staging run out |

A DRAM or CXL memory node evicts eligible keys in LRU order across all writers. Pins and MaruServer's preserve policy protect keys. The high and low watermarks govern eviction. The memory node can also evict below the high watermark to make space for the transfer reserve and one credit page.

A timed-out remote read immediately misses. A running worker continues tracking its transfer. A worker stopped by a CUDA error returns no resources.

| Resource | Release or reuse condition |
|---|---|
| Worker WRITE source slot | After D2H finishes, the worker releases the slot once it knows the WRITE was never posted or the transfer handle has finished, including a finished failure. An unfinished handle keeps its slot even after `UNKNOWN`. |
| Memory-node DRAM/CXL write credit | A completed write passes to its COMMIT ticket. Unused credit can be safely cancelled. `UNKNOWN` retires the write domain. Its unconfirmed pages stay quarantined until registration revocation succeeds or a memory-node restart is verified. |
| Catalog pin on a direct DRAM/CXL READ source | The worker unpins if no READ was posted or once it confirms a successful READ, including a late success after a MISS. A posted READ whose success remains unconfirmed keeps the pin. |
| SSD write credit and paired file slot | A credit reserves a write staging page through the domain's registration and one file slot. Known cancellation returns both. For a valid WRITE_DONE, insufficient capacity, a closed executor, or a definite persist failure returns both and lists the item index in `consumed`. Rejection for invalid fields, repeated credits in one request, or an ownership mismatch preserves the original ownership and omits those items from `consumed`. Persist completion releases staging. A successful write hands the file slot to COMMIT. An uncertain or fenced credit keeps its staging page until memory process restart and returns the paired file slot. |
| Catalog pin on a staged SSD read | The worker queues one UNPIN for the lookup epoch when STAGE ends, including a refusal or lost answer. |
| Memory-node SSD read staging | One shared read registration. The node reuses an exposed page after matching DONE or NOT_POSTED, verified reader exit, or memory process restart. A page still in file I/O stays charged until that I/O ends. |
| Worker READ destination slot | A posted READ must succeed, all waiters must have taken or discarded their results, and all GPU consumers must finish. A late success permits release. If success remains unconfirmed, the slot stays held until process exit. |
| Orphan source pin after a GPU-service run change | The old worker releases it or its exit is verified. |
| CXL region hold | Its mapping or NIC registration is safely removed. |

Each vLLM instance has a separate write domain within a GPU-node run. Ranks of that instance share the domain on that node. Each domain has its own write agent and registration. All workers share a separate read registration.

A worker exit, stopped worker, uncertain write, lost control connection or `reserve_ttl_s` without a control request triggers revocation. While a write domain is being prepared, the memory node skips idle expiry for that GPU-node run. FENCE_DOMAIN revokes only the affected domain. Pages awaiting COMMIT stay with their tickets. A successful WRITE_DONE response follows the Catalog COMMIT result.

Elapsed time supplies no proof of transfer completion. At `peer_quarantine_max` the memory node stops granting credit to that GPU node. For SSD, both reservation and grant count retained staging bytes across memory-node runs, against the per-GPU-node and global limits. Failed service teardown retains mappings and prevents another run in that process.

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

`ssd` accepts the following tier keys. Staging sizes count DRAM bytes.

| Key | Role | Default and rule |
|---|---|---|
| `path`, `size` | Both | Required. Use an absolute directory on a supported local SSD and at least two file pages. See {ref}`ssd-requirements`. |
| `io_threads` | Both | 8 direct I/O threads. Must be positive. |
| `io_inflight_max_bytes` | Both | `4 * io_threads * page_size`, at least one page. Bounds queued and running SSD I/O. |
| `timeout_s` | Both | 30 seconds. Bounds reads and the startup drain wait. An outstanding write older than this stops new credit grants. |
| `hugepage` | Both | `false`. When enabled, each staging region must contain whole default huge pages. |
| `staging_size` | GPU | Larger of 1 GiB and 64 pages, rounded up to whole pages. At least two whole pages per worker. |
| `staging_max_bytes` | GPU | `8 * staging_size`. Caps live and retired worker buffers. |
| `instance_inflight_max_bytes` | GPU | `staging_max_bytes`. At least one page, shared by a vLLM instance’s workers. Each worker is also limited by its staging size. |
| `read_staging_size` | Memory | `2 * io_inflight_max_bytes`, rounded up to whole pages. Must be a multiple of the page size and hold at least one read frame. |
| `peer_read_max_bytes` | Memory | `io_inflight_max_bytes`. Between one page and `read_staging_size`. Caps all read leases of one GPU node across its runs. |
| `write_staging_size` | Memory | Four times the larger of 16 pages and 512 MiB rounded up to whole pages. Must be a positive multiple of the page size. |

`remote_server` accepts `listen` and `key_file` (both required), `rdma_device` (empty by default), `reserve_ttl_s` (positive, default `60`; how long a GPU node run may send no control request before its open write domains are fenced), `peer_quarantine_max` (positive bytes, default twice the **memory node's** derived `credit_max_bytes`) and `quarantine_max` (positive bytes, default `write_staging_size` for SSD or `max(page_size, registered capacity / 8)` for DRAM/CXL). A memory-node SSD requires this section. Its boolean `ssd_write_qualified` defaults to `false`.

`region_extension` requires a memory-node `local_cxl` store. Its keys are `name` (required), `config` (empty string), `generation_poll_s` (`0.1`), `generation_grace_s` (`2.0`) and `hint_requests_max` (`4096`). Both intervals and the integer request limit must be positive.

### Budgets

| Budget | DRAM or CXL store | GPU `remote` store | GPU `ssd` store |
|---|---|---|---|
| `credit_total_max_bytes` (shared by writers) | 25% of store size | `max(16 pages, 512MiB)` | Smaller of `max(16 pages, 512MiB)` and 25% of store size, at least one page |
| `credit_max_bytes` (per worker) | Node total rounded down to whole pages, at least one page | Same | Same |
| `credit_refill_high` | Smaller of the worker cap and `max(16 pages, 512MiB)`, rounded down to whole pages | Same | Same |
| `credit_refill_low` | 25% of high | 50% of high | 25% of high |
| `commit_pending_max_bytes` | Node total | Node total | Node total |

For a memory-node SSD, `credit_total_max_bytes` defaults to `write_staging_size` and cannot exceed it. Actual grants require free staging and file slots. The pending-write cap defaults to the total credit budget.

With 32 MiB pages, one remote writer can keep 16 pages at hand. This covers a 4,096-token document when each 256-token chunk occupies one page. When unused credit drops below eight pages, the background refill requests the gap to 16 in one batched RESERVE, subject to available credit and the protocol batch limit. A worker can also request credit before a step's forward pass. The default engine-thread credit wait is zero. A store skips a chunk if the refill has yet to arrive and the worker has used its last credit.

Each stored chunk takes one whole page, also under tensor parallelism where a rank's share of the chunk is smaller. Size `credit_max_bytes` for one rank's page demand in a store step plus the pages it still holds until earlier writes settle, and `credit_total_max_bytes` for all ranks that store at the same time.

The memory node grants pages from its own shared credit budget and free pool space above the transfer reserve. Granted pages occupy pool capacity even while idle in a worker's credit cache. For simultaneous writers, size the GPU node's total for their combined demand and the memory node's credit budget for the GPU nodes it serves. Larger grants can leave more unconfirmed pages in quarantine after a failed fence. The memory node checks its per-peer and global quarantine thresholds before granting new reservations.

`transfer_reserve_bytes` defaults to 5% of each local memory store's size and accepts a byte size or a map keyed by `dram` or `local_cxl`. An `ssd` store has no transfer reserve and ignores this setting. Credit excludes these bytes. DRAM and CXL memory nodes expose their pools directly and evict as needed to leave one credit page beyond the reserve. An SSD memory node transfers KV bytes between its file and staging. Memory nodes reject the worker-only `credit_max_bytes`, `credit_refill_low` and `credit_refill_high` keys.

Validation requires `credit_refill_low <= credit_refill_high <= credit_max_bytes <= credit_total_max_bytes`, at least one page of worker credit, and, for GPU SSD and DRAM/CXL stores, total credit plus pending writes plus transfer reserve no greater than capacity. Sizes accept integer bytes or binary suffixes such as `M`, `MiB`, `G` and `GiB`.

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

Use matching page sizes for the stores and workers. Run the same software release on MaruServer, services and workers. The memory-node endpoint checks the wire version and required capabilities. GPU services and memory nodes share a deployment key. Remote processes default to `UCX_TLS=rc,dc,cuda_copy` and `UCX_RCACHE_ENABLE=n`. Explicit settings must use checked RC/DC transports with registration caching off. See {doc}`../getting_started/installation` and {ref}`deployment key setup <quickstart-deployment-key>`.

## Memory-node SSD

Configure the GPU service with the `remote` tier above. The memory service owns the SSD file and its two DRAM staging regions. Both services negotiate `ssd_remote_v1`, and a worker must advertise it at ATTACH. The GPU service relays control messages. KV bytes move between worker and memory-node staging over RDMA.

The memory node grants each write credit with a new generation. After the worker reports RDMA WRITE completion, the memory node accepts WRITE_DONE once, zeroes the direct-I/O padding, and persists the bytes to the paired file slot. Only a successful Catalog COMMIT publishes that location. A definite I/O failure returns the resources and fails the store. An unknown COMMIT outcome ends the run with the slot pending.

For reads, ATTACH supplies the shared staging registration and a frame limit in pages. The limit is the smallest of the protocol batch size, the SSD in-flight budget and the per-peer read budget. The async worker sends each frame after the preceding answer. Read staging is temporary. The node returns BUSY if a frame would exceed its read budget. Worker staging remains occupied through the last waiter and GPU copy.

A GPU service restart or fenced write domain leaves its outstanding write-credit pages held until the memory **process** restarts. At the per-peer quarantine threshold, RESERVE grants that GPU node zero new credits. At the global threshold, it grants zero to every GPU node. Credits already issued can take retained bytes above the per-peer threshold. The physical limit is `write_staging_size`. Live read leases also survive run replacement. A worker can return an old lease through a new GPU run using the original memory epoch, lease number and offset. Memory process restart creates fresh staging and can adopt committed file locations on the same boot and Catalog.

Set `remote_server.ssd_write_qualified` to `true` only after D1(w) verifies that subsequent SSD I/O sees the acknowledged RDMA WRITE bytes on this hardware and single RC path. Use `UCX_TLS=rc,cuda_copy` for the remote processes. The SSD memory node defaults `UCX_IB_PCI_RELAXED_ORDERING` to `no` for write staging and refuses to start with any other value. On the memory node, set `remote_server.rdma_device` to one physical device and port whose PCI function owns the IPv4 `listen` address. The service pins the TCP listener to that netdev with `SO_BINDTODEVICE` and uses the matching RDMA port. With the qualification key absent or `false`, RESERVE grants zero credits even on a pinned RC path. An unpinned path, failed socket binding or transport configuration allowing DC closes writes. RESERVE grants zero credits and staged reads remain available.

This configuration serves a qualified memory node with 32 MiB pages.

```json
{
  "node_id": "memory-ssd",
  "server": "tcp://192.0.2.1:5556",
  "page_size": "32MiB",
  "tiers": [{
    "store": "ssd",
    "path": "/mnt/nvme/maru",
    "size": "1TiB",
    "read_staging_size": "2GiB",
    "peer_read_max_bytes": "1GiB",
    "write_staging_size": "2GiB"
  }],
  "remote_server": {
    "listen": "192.0.2.10:9871",
    "key_file": "/etc/maru/maru.key",
    "rdma_device": "mlx5_0:1",
    "ssd_write_qualified": true
  }
}
```

The file and filesystem must meet the same {ref}`SSD requirements <ssd-requirements>` as a GPU-local SSD.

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
