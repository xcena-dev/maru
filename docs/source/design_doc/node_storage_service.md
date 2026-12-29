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

![Remote workers look up and pin keys in the Catalog, then transfer KV between their staging and the registered memory-node pool over RDMA. The GPU StorageService relays worker grants from the memory node. The memory StorageService commits keys and evicts eligible unpinned keys under capacity pressure.](../image/node_remote.png)

The figure shows a remote DRAM or CXL store. A memory-node SSD uses separate read and write staging in the memory node's DRAM. In both cases the GPU service carries control messages and KV bytes move through each worker's own staging. Workers and their GPU service share a PID namespace so the service can verify process identity and exit. With GPU-local `dram` or `local_cxl`, workers map the pool and copy directly between that mapping and GPU memory. With GPU-local `ssd`, the GPU service transfers file bytes to and from each worker's staging.

## Stores and reads

At ATTACH the GPU service recommends async loads for `remote`. It also recommends async stores if it negotiated staged stores with the memory node during HELLO. Memory-node SSD requires staged stores. For GPU-local `ssd`, it recommends async loads and synchronous stores. For `dram` and `local_cxl`, it recommends synchronous transfers. Set `maru_async_store` in the connector to override the store default.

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

The control rules between worker, GPU service and memory node are the same for DRAM, CXL and SSD memory nodes. The stores differ only in where the bytes rest. When the memory node cannot know a COMMIT result, or whether a persisted SSD write was published, it ends its run and closes the control connection without a reply. A reply the GPU service already received settles its operation. The GPU service ends a WRITE_DONE whose delivery or result is unknown with `UNKNOWN`, once. A WRITE_DONE of which no byte was sent, because the control connection had already closed or its send deadline passed first, is refused instead. A resend of that operation gets the same answer. The worker then fails the store without resending it or returning its credits. The worker connection stays open until the GPU run ends. Every memory node accepts WRITE_DONE items by one rule. It checks the owning domain, the whole credit, repeats and the length. A credit named twice in one request is neither consumed nor published. An `UNKNOWN` item fences its write domain and keeps the same credit's DONE unpublished, while other valid items still go on to COMMIT. Withdrawing a grant wait cancels only that negotiation's sequence, on the GPU service and on the memory node. Only a worker exit cancels all of that worker's waits, and only a lost link all of a GPU run's. A cancel ends when the memory node confirms it. If it stays unconfirmed, the GPU service closes the control connection and the loss cleanup ends the wait. Each staged source has a grant deadline of its submit time plus `store_timeout_s`. A source still unassigned at that deadline is reported skipped to its caller, whether it waits for the first CREDIT answer, a BUSY resend of the same sequence or GRANT_READY. The deadline ends only that wait. The request keeps the source's staging slot, its sequence and any credit until it is answered or its connection is lost. Each source is decided once, under the lock that hands credit to RDMA WRITE: written or skipped, by the clock even when its timer runs late. Only credit given to a waiting source is bound. A credit that arrives for a skipped source goes back on the connection that issued it and is never written. If the memory node does not take that return, the GPU service sends it once more. If it is still not taken, the GPU service closes the control connection so the loss cleanup reclaims it. Once every source of a request is skipped, a BUSY answer ends the request without another resend. A memory node keeps the live connection of a GPU run and refuses a second HELLO of that run with the `duplicate` reason and its own node ID. A new GPU run, or the same run after a lost connection, gets `not_ready` until the old connection's earlier control operations, its origin cleanup, any writer revocation already running for it and its agent removal have finished. The GPU service then starts a new run after a pause. A GOODBYE acknowledgement means the origin is retired and takes no new operation; requests after an accepted GOODBYE are not taken. A RESERVE that runs after its connection was lost grants nothing. A stopping memory node waits up to 30 s for this cleanup, including writer revocations still running. Past that its stop fails and keeps the registrations, and the memory process must be restarted. Its cleanup follows, and the next run's HELLO waits for it. An operation a memory node does not take, because its op window or an SSD node's control queue is full, gets `BUSY` before it reaches the operation ledger. RESERVE, WRITE_DONE, CANCEL and FENCE_DOMAIN carry the op-window reason. RESERVE and WRITE_DONE are sent again, a fenced domain stays withdrawn, and an agent update stays unapplied. On every remote worker connection the GPU service sends answers and notices in order through one bounded outbox. A worker that cannot keep up loses the connection. A worker closes the connection when it receives an answer to a request it never sent. The ATTACH answer is the first frame of a worker connection, and notices raised meanwhile, such as a peer withdrawal, follow it and count against the same outbox bound. A background attach keeps retrying after a refusal for now or a connection lost before the attach completes, which is also how a GPU service ends READ_JOIN when its memory node link fails. Only a permanent refusal, such as a local staging registration failure, stops it. HELLO and ATTACH negotiate protocol support only. The read path follows what a node exports: a direct row is read with RDMA READ and a valid stage descriptor goes through STAGE. A memory node serves SSD because its configured store is `ssd`, not because of an advertised bit. A worker needs `ssd_remote_v1` and `staged_store_v1` only when a staged location is present, so a worker without staged stores keeps the direct path. After a confirmed process exit the GPU service sends READER_EXIT to its memory node, also for a worker of an earlier GPU run that never attached again. The exit stays pending until the memory node answers OK, across GPU runs, and goes again on each new link to that memory node. A lost answer to it does not end the connection. A node without read leases answers OK to it and to UNSTAGE, and a node with read staging records the exit so that a late STAGE of that worker is refused. A FENCE success means the domain's writer registration is revoked on every memory node. Each resource still reuses pages on its own evidence, as the table below lists.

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

A synchronous remote SSD load returns MISS before Catalog lookup. Enable async loading to read this peer. The loader uses the GPU remote tier’s timeout and worker slot count, and the per-worker frame width the GPU service derives from the memory node’s limits. Synchronous remote DRAM and CXL loads use the direct reader on the engine thread. A synchronous load with no free staging slot misses at once. After its READ is posted, the engine step waits for that READ until it completes or reaches its deadline.

Async loads run on the loader thread while vLLM keeps the request waiting. For chunk loads, `maru_load_read_depth` limits the number of READ batches in flight across requests on that thread. The loader consumes each request's results in batch order. For direct DRAM and CXL reads, when staging is short, it waits for an earlier READ to finish or reach its deadline, or for an earlier batch's GPU copies to free slots. It then reads as many chunks as fit. With no free slot, the load misses and vLLM recomputes the request.

If a batch fails, the loader cancels that load's later READs and vLLM recomputes from the first unconfirmed batch. Cancelling a posted READ removes it from the window. A direct DRAM/CXL READ retains its pin and destination slot until the worker confirms a successful transfer. An SSD READ retains its destination slot under the same rule. Its source pin covers the STAGE operation.

For loads with multiple KV cache groups, the loader retrieves each batch and submits its copies before starting the next READ. It reports the load after its last copy event completes.

(node-capacity-lifetimes)=

## Capacity and lifetimes

Create tensors directly from the write handle's `buf` or the read lease's `view`. Never call `release()` on that memoryview or on a view from another buffer exporter backed by it. Release the read lease after the last read or GPU copy completes.

In remote worker staging, writes can hold up to the slot count minus the read reservation. Reads can use any free slot. A synchronous store skips that chunk when its write slots are full. Packed write-behind can retain a bounded GPU slab while its background thread waits for a staging slot.

| Store | Owner | Under capacity pressure |
|---|---|---|
| GPU `dram` | GPU node | Skip new stores; keep existing keys |
| GPU `ssd` | Local GPU node through sealed staging | Skip new stores when full |
| GPU `local_cxl` | GPU node | Skip new stores; keep existing keys |
| GPU `remote` | Connected memory node | Uses the capacity policy of its store |
| Memory-node `dram` or `local_cxl` | Memory node | Shared memory-node LRU |
| Memory-node `ssd` | Memory node | Skip new stores when file slots or write staging run out |

A DRAM or CXL memory node evicts eligible keys in LRU order across all writers. Pins and MaruServer's preserve policy protect keys. A reservation short of free pages wakes the eviction loop. The high and low watermarks govern eviction. The memory node can also evict below the high watermark to make space for the transfer reserve and one credit page.

A timed-out remote read immediately misses. A running worker continues tracking its transfer. A worker stopped by a CUDA error returns no resources.

| Resource | Release or reuse condition |
|---|---|
| Worker WRITE source slot | After D2H finishes, the worker releases the slot once it knows the WRITE was never posted or the transfer handle has finished, including a finished failure. An unfinished handle keeps its slot even after `UNKNOWN`. |
| Page awaiting COMMIT | Readers can see it as soon as the Catalog publishes it. An added result keeps it; a rejected or duplicate result frees it. If MaruServer cannot confirm the outcome, the page stays pending and the node run ends. |
| Memory-node DRAM/CXL write credit | Acceptance of WRITE_DONE releases the GPU node’s credit charge. The page stays PENDING with its COMMIT ticket. ADDED makes it READY. A confirmed duplicate or rejection releases the new page. Unused credit can be safely cancelled. `UNKNOWN` retires the write domain and quarantines its unsettled credit. Confirmed revocation of the domain's registration releases the quarantine. A failed revocation is not retried in the background. Pages whose revocation a later explicit fence or a clean shutdown cannot confirm stay held until the exit of the previous memory-node process is confirmed. |
| Catalog pin on the remote READ source | The worker unpins if no READ was posted or once it confirms a successful READ, including a late success after a MISS. A posted READ whose success remains unconfirmed keeps the pin. |
| SSD write credit and paired file slot | A grant reserves a write staging page, one file slot and one persist queue entry together. Known cancellation releases all three. For a valid WRITE_DONE, a closed executor or a definite persist failure releases the resources and lists the item index in `consumed`. Rejection for invalid fields, repeated credits in one request, or an ownership mismatch preserves the original ownership and omits those items from `consumed`. Persist completion releases staging. A successful write hands the file slot to COMMIT. An uncertain or fenced credit keeps its staging page until memory process restart and returns the paired file slot. |
| Catalog pin on a staged SSD read | The worker queues one UNPIN for the lookup epoch when STAGE ends, including a refusal or lost answer. |
| Memory-node SSD read staging | One shared read registration. The node reuses an exposed page after matching DONE, NOT_POSTED or NO_ANSWER, verified reader exit, or memory process restart. A page whose READY answer was never sent, because the connection ended before the answer went out, is reused at once. A page still in file I/O stays charged until that I/O ends. |
| Worker READ destination slot | A posted READ must succeed, all waiters must have taken or discarded their results, and all GPU consumers must finish. A late success permits release. If success remains unconfirmed, the slot stays held until process exit. |
| GPU-local credit of an ended worker | The node quarantines the worker's credited pages when it observes the process exit and frees them after a 5 s grace. The grace does not confirm that the worker's copies finished (see below). |
| Orphan source pin after a GPU-service run change | The old worker releases it, or its exit is verified and the 5 s GPU drain grace has passed. |
| CXL region hold | Its mapping or NIC registration is safely removed. |

On a GPU node with `dram` or `local_cxl`, the exit of a worker process quarantines its credited pages. After the 5 s grace, the node queues the worker's exit report, frees those pages and asks to clean up its region holds. Its Catalog pins go when MaruServer handles that exit. The RM's `--hold-grace` also defaults to 5 s but is configurable. The RM counts it from when it first confirms, on the same host, boot and PID namespace, that the process is gone, and drops holds confirmed against an earlier boot without a grace. The two timers are not guaranteed to expire together.

The grace does not confirm that the worker's D2H copies finished or that its write access ended. If an old D2H overwrites bytes after a new owner wrote them, the first COMMIT and later lookups can return wrong KV. Maru accepts this residual risk. A child forked after CUDA initialization without exec and CUDA MPS are deployments where this assumption has not been verified. An ended worker's H2D copies only into its own destination, which has no live consumer, so it does not damage shared sources. A live local reader keeps its pin and mapping until it releases the read; the grace is not a read lease. A time bound on a live reader follows a same-host monotonic deadline that is checked again after the copy, and a result past the deadline is discarded before it is handed over.

Each vLLM instance has a separate write domain within a GPU-node run. Ranks of that instance share the domain on that node. Before serving, the memory node prepares one spare write agent and registers its pools. A new domain takes that agent exclusively and the setup executor prepares its replacement in the background. If spare preparation fails, the node continues serving. A domain creates its own agent when no spare is available. All workers share a separate read registration.

A worker exit, stopped worker, uncertain write, lost control connection or `reserve_ttl_s` without a control request triggers revocation. While a write domain is being prepared, the memory node skips idle expiry for that GPU-node run. FENCE_DOMAIN revokes only the affected domain. Pages awaiting COMMIT stay with their tickets. A successful WRITE_DONE response follows the Catalog COMMIT result.

Elapsed time supplies no proof of transfer completion. At `peer_quarantine_max` the memory node stops granting credit to that GPU node. For SSD, both reservation and grant count retained staging bytes across memory-node runs, against the per-GPU-node and global limits. Failed service teardown retains mappings and prevents another run in that process.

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
| `local_cxl.rm` | Automatic | Set `host:port` or `unix:/path` to use only that address. For a custom FD socket, use `unix:/absolute/path/to/rm.sock`. |
| `local_cxl.visibility` | `coherent` | Only `coherent` is accepted. The node does not write back or invalidate host caches. Handing a CXL region between different hosts is not supported. |
| `local_cxl.dax_path` | Any device the RM serves | A DAX device path, or a list of them. New regions come from the listed devices in order: the next one is used once a device has no room. Regions taken over from the previous run keep their device. |
| `high_watermark`, `low_watermark` | `0.9`, `0.8` | DRAM and CXL memory stores only, `0 < low < high <= 1` |

GPU-local and memory-node DRAM and CXL begin preparing whole regions in the background as soon as the service is available. DRAM allocates and maps up to the configured tier `size` from startup. CXL obtains this memory from the RM at startup. The node limits ownership to 4,096 regions, including unconfirmed allocations. A memory node registers each prepared range for READ. It registers a region for active WRITE domains and the spare writer when it assigns the region, before granting credit from it. A failed spare registration schedules a replacement.

When a store needs space for its object size, the node assigns a prepared region to that page size and publishes the pool to the Catalog and its peers or local workers. During preparation, a grant can be partial. GPUs relay versioned READ updates to their workers. Each worker acknowledges its mapping before receiving credit from the pool. A read with an incomplete mapping returns a miss.

The Catalog accepts OPEN inputs and returns registrations in pages of up to 1,024 rows. It adopts or removes previous pools once it has the complete manifest. A recovered region keeps its original capacity and stride. A live run registers an additional pool with `NODE_POOL_ADD`.

When a GPU node has no prepared region or capacity left for a page size, it takes back a region of another page size whose pages are all free and whose page size no attached writer uses: workers unmap it, MaruServer removes it with `NODE_POOL_REMOVE` (negotiated as `pool_reclaim_v1` and refused while the pool has Catalog entries), and the node registers it for the new page size. A region that a worker has not unmapped is not reused until it is.

A memory node takes back an all-free region of another page size the same way. When a store finds neither such a region nor a prepared one, nor a page of its own size to evict, the memory node refuses that store and takes the least recently used region of another page size in the background. A page size that would retire a page of its own for a store takes such a region instead when every READY page of the region was last used before that page: a store that came up short keeps the credit already granted and the rest of it is refused unless space of that size is already on its way, and after a granted store the next eviction pass compares before it retires pages of that size. A page to retire that was recovered at startup and not read since, a region holding a page that eviction skips, a region that a held key kept from that page size while it is not used or registered again, another hand-over in progress, or no peer row left keeps eviction on the page size's own pages. One region is handed over at a time. The node stops credit from the region and asks MaruServer to remove it together with its keys in one `NODE_POOL_REMOVE`. MaruServer checks under the lock that lookups take: if a key in the region is pinned or preserved, nothing changes, the region returns to its page size with every key, and the node tries the next region for the same request. Otherwise no lookup finds the region any more, whatever its page count, and its old records are dropped in the background. The node then registers the same mapping again for the new page size and publishes it before granting credit from it, and ends the run if the removal or that publication fails. GPU nodes and workers negotiate `pool_reclaim_v1` to take the newer registration of a pool, so an earlier location misses, and each registration adds one peer row, up to 4,096 per run.

When `rm` is absent, StorageService queries `127.0.0.1:9850` before claiming regions. It keeps TCP for DAX or an older RM with no mode and switches to `unix:/var/lib/maru-resourced/rm.sock` for FD regions. A configured `dax_path` skips this query and keeps the default TCP address. An explicit `rm` always wins.

StorageService repeats the query while the RM is down, restarting or busy: the connection is refused or closed, the accept queue is full, or no reply arrives in time. Any other failure at either endpoint stops startup and names the endpoint and cause. Examples are a `STATS` reply with another protocol version or a malformed payload, an error reply, and a socket path that is missing, inaccessible, not a socket (`ENOTSOCK`) or in use by another socket type (`EPROTOTYPE`). A socket file without a listener looks like a stopped RM whatever its type, so StorageService keeps retrying it.

`NODE_CLAIM` uses the same connection retry rules for an explicit `rm`, the default TCP address with `dax_path`, and an automatically selected address. It also retries a missing Unix socket (`ENOENT`) because the RM may still be starting or restarting, and retries when the RM returns a retryable claim status. Other failures, including symlink loops, permission errors and malformed or incompatible replies, stop startup with the endpoint and cause.

Automatic FD selection requires a StorageService with this feature and the same RM reporting `FD` at both default endpoints. On earlier FD-aware releases, with multiple RMs or with a different TCP or socket address, set `rm` to the actual Unix address, for example `"rm": "unix:/var/lib/maru-resourced/rm.sock"`.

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

The SSD file uses the configured page stride and registers once in the opening manifest. Its worker link uses fixed geometry.

`ssd` accepts the following tier keys. Staging sizes count DRAM bytes.

| Key | Role | Default and rule |
|---|---|---|
| `path`, `size` | Both | Required. Use an absolute directory on a supported local SSD and at least two file pages. See {ref}`ssd-requirements`. |
| `io_threads` | Both | 8 direct I/O threads. Must be positive. |
| `io_inflight_max_bytes` | Both | `4 * io_threads * page_size`, at least one page. Sets the read queue capacity on both roles and the persist queue capacity on GPU nodes, in whole pages. The queues share the I/O threads. |
| `timeout_s` | Both | 30 seconds. Bounds reads and the startup drain wait. An outstanding write older than this stops new credit grants. |
| `hugepage` | Both | `false`. When enabled, each staging region must contain whole default huge pages. |
| `staging_size` | GPU | Derived at ATTACH from store and load slots at the file stride. Workers without a store estimate use the larger of 1 GiB and 64 pages rounded up to whole pages. At least two whole pages per worker. |
| `staging_max_bytes` | GPU | Unlimited by default. Caps live and retired worker buffers. |
| `instance_inflight_max_bytes` | GPU | Explicit `staging_max_bytes`, otherwise `io_inflight_max_bytes`. Read admission counts outstanding bytes across the instance’s workers. Each worker is also limited by its staging size. |
| `read_staging_size` | Memory | `2 * io_inflight_max_bytes`, rounded up to whole pages. Must be a multiple of the page size and be at least `peer_read_max_bytes`. |
| `peer_read_max_bytes` | Memory | `io_inflight_max_bytes`. Between one page and `read_staging_size`. Caps all read leases of one GPU node across its runs. |
| `write_staging_size` | Memory | `min(32 GiB, MemTotal / 4)` rounded down to whole pages (also whole huge pages when enabled), with the minimum described below. An explicit value must be a positive multiple of the page size. |

The default write staging minimum is `4 × max(16, ceil(512 MiB / page_size))` pages. If the memory node cannot read `MemTotal` from `/proc/meminfo`, it logs a warning and uses this minimum. An explicit `write_staging_size` takes precedence.

`remote_server` accepts `listen` and `key_file` (both required), `rdma_device` (empty by default), `reserve_ttl_s` (positive, default `60`; how long a GPU node run may send no control request before its open write domains are fenced), `peer_quarantine_max` (positive bytes, default twice the **memory node's** derived `credit_max_bytes`) and `quarantine_max` (positive bytes, default `write_staging_size` for SSD or `max(page_size, tier size / 8)` for DRAM/CXL). With SSD defaults the per-GPU-node threshold exceeds the global threshold. Set `peer_quarantine_max` below the global limit to cap individual GPU nodes. A memory-node SSD requires this section. Its boolean `ssd_write_qualified` defaults to `false`.

`region_extension` requires a memory-node `local_cxl` store. Its keys are `name` (required), `config` (empty string), `generation_poll_s` (`0.1`), `generation_grace_s` (`2.0`) and `hint_requests_max` (`4096`). Both intervals and the integer request limit must be positive.

### Budgets

| Budget | Sized local store default |
|---|---|
| `credit_total_max_bytes` | 25% of store size |
| `credit_max_bytes` | Node total rounded down to whole pages, at least one page |
| `credit_refill_high` | Smaller of the worker cap and `max(16 pages, 512MiB)`, rounded down to whole pages |
| `credit_refill_low` | 25% of high |
| `commit_pending_max_bytes` | Node total |

For a memory-node SSD, `credit_total_max_bytes` defaults to `write_staging_size` and cannot exceed it. Actual grants require free write staging, file slots and persist queue entries. A short grant reports `space_limited` to the background sender. The pending-write cap defaults to the total credit budget.

For a GPU SSD, the node credit total is one quarter of the file capacity, capped at the larger of 16 pages and 512 MiB and at `io_inflight_max_bytes`, with a minimum of one page. The pending-write cap defaults to this total before the `io_inflight_max_bytes` cap. An explicit total cannot exceed `io_inflight_max_bytes`, as a memory-node SSD total cannot exceed `write_staging_size`. Credit held on every persist slot then uses up the node credit total, so a waiting worker asks holders above their share to return unused credit.

Workers with directly mapped GPU-node pools refill credit in advance. Remote DRAM/CXL workers use credit in advance when the worker, GPU service or memory node lacks `staged_store_v1`. The memory node advertises support in HELLO and the GPU service negotiates it with the worker at ATTACH. With `staged_store_v1`, the GPU service tracks the worker, write domain and operation for each remote grant. The memory node sets the destination capacity for all writers. Its shared credit budget, pending-write threshold, quarantine limits and eligible free pages above the transfer reserve govern grants. Each object uses one whole page at the negotiated stride, including TP slices smaller than that page. PENDING pages remain exclusively owned until the COMMIT result is known.

`transfer_reserve_bytes` defaults to zero and accepts a byte size or a map keyed by `dram` or `local_cxl`. An `ssd` store has no transfer reserve and ignores this setting. Credit excludes these bytes. DRAM and CXL memory nodes expose their pools directly and evict as needed to leave one credit page beyond the reserve. An SSD memory node transfers KV bytes between its file and staging. Memory nodes reject the worker-only `credit_max_bytes`, `credit_refill_low` and `credit_refill_high` keys.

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
  "tiers": [{"store": "local_cxl", "size": "16GiB", "region_size": "1GiB", "visibility": "coherent"}]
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
  "tiers": [{"store": "local_cxl", "size": "16GiB", "region_size": "1GiB"}],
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

Remote SSD requires `staged_store_v1` at HELLO and worker ATTACH. The background sender requests destination slots only after the worker stages the source. It withdraws an outstanding grant wait at the source’s `store_timeout_s` deadline. A stalled pool refuses new grants immediately. The persist queue has one entry per page of `write_staging_size`. The memory node issues each credit with a new generation and reserves one queue entry, one staging page and one file slot together. After the worker reports RDMA WRITE completion, the memory node accepts WRITE_DONE once and queues the write. The I/O threads zero the direct-I/O padding and persist the bytes to the paired file slot. Only a successful Catalog COMMIT publishes that location. A definite I/O failure returns the resources and fails the store. An unknown COMMIT outcome ends the run with the slot pending.

HELLO advertises the wire frame limit, the per-GPU held-page limit, the shared read staging capacity and the read executor depth. At ATTACH the GPU service divides the available page budget among its connected workers and caps each share at the wire limit. An attach or disconnect updates the other workers’ widths. The relay forwards the current width with STAGE so concurrent loads of one worker also stay within its share. For example, two ranks sharing 32 pages each read 17 objects in frames of 16 and 1.

STAGE can carry DONE, NOT_POSTED and NO_ANSWER returns from this worker, including returns from an earlier load. The worker and GPU relay send outstanding returns separately with UNSTAGE. The GPU service answers a worker's UNSTAGE OK only after the memory node has taken its returns, and BUSY when they could not be relayed or the link ended first. A worker sends an UNSTAGE that the GPU service refuses with BUSY or leaves unanswered again after a pause that doubles up to 1 s, and one whose connection was lost on the next connection. A READY answer that is not sent in full, because the worker connection closed first, names leases the worker does not know. The GPU service returns those itself as NOT_POSTED. Like a READER_EXIT, that return stays pending until the memory node answers OK, across GPU runs, and goes again on each new link. A worker whose STAGE got no answer, because the memory node link or the GPU service ended first, returns it by its STAGE number as NO_ANSWER. The memory node then reuses every page that STAGE had made READY. The memory node applies the returns before reserving pages for the frame. When only a prefix fits, it stages that prefix and cancels the rest with `read_budget`. A full budget yields BUSY. One absolute deadline covers the entire load, including Catalog lookups and all its frames. Any item that is not READY ends the remaining reads. A single KV group keeps its confirmed prefix. Multi-group loads follow the scheduler’s reported HIT boundary. Worker slots remain occupied through the last waiter and GPU copy.

A GPU service restart or fenced write domain leaves its outstanding write-credit pages held until the memory **process** restarts. With a per-peer quarantine threshold below the global limit, reaching it stops new grants to that GPU node. At the global threshold, it grants zero to every GPU node. Credits already issued can take retained bytes above the per-peer threshold. The physical limit is `write_staging_size`. Live read leases also survive run replacement. A worker can return an old lease through a new GPU run using the original memory epoch, lease number and offset. Memory process restart creates fresh staging and can adopt committed file locations on the same boot and Catalog.

Set `remote_server.ssd_write_qualified` to `true` only after verifying that subsequent SSD I/O sees the acknowledged RDMA WRITE bytes on this hardware and single RC path. Use `UCX_TLS=rc,cuda_copy` for the remote processes. The SSD memory node defaults `UCX_IB_PCI_RELAXED_ORDERING` to `no` for write staging and refuses to start with any other value. On the memory node, set `remote_server.rdma_device` to one physical device and port whose PCI function owns the IPv4 `listen` address. The service pins the TCP listener to that netdev with `SO_BINDTODEVICE` and uses the matching RDMA port. With the qualification key absent or `false`, RESERVE grants zero credits even on a pinned RC path. An unpinned path, failed socket binding or transport configuration allowing DC closes writes. RESERVE grants zero credits and staged reads remain available.

This configuration serves a qualified memory node with 32 MiB pages. With 64 GiB of host memory it uses 16 GiB for write staging. With 256 GiB it uses 32 GiB.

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
    "peer_read_max_bytes": "1GiB"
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

Each stored object takes one page-sized slot, and I/O transfers only the object's length rounded up to the direct I/O alignment. Under tensor parallelism each rank stores its own share of a chunk, so set `page_size` close to the largest object one rank stores. A larger page leaves the rest of each slot unused and increases the staging bytes needed for each worker slot.

ATTACH sizes local SSD staging from the worker’s store and load slots at the file stride. The per-worker cap is 8 GiB rounded down to whole pages, or the no-estimate fallback if larger. The fallback is the larger of 64 pages and 1 GiB rounded up to whole pages. With `hugepage` enabled, sizing also respects the default huge-page alignment. An explicit `staging_size` takes precedence.

An explicit `staging_max_bytes` caps the sum of live and retired mappings. A clean close lists in DETACH the mappings the worker has unmapped; each stops counting once the service has released its side too. A mapping a view still exports counts until the worker process exits. By default workers may attach while host and cgroup memory allow. Each buffer must contain at least two whole pages. With `hugepage` enabled it must also contain whole default huge pages. A worker whose attachment exceeds the budget computes misses while it reconnects in the background.

### Loads and stores

An SSD node advises async loads. A STAGE misses when it reaches the SSD tier's `timeout_s` (30 s by default), measured from when the worker queues it. A synchronous load can block the engine until this deadline for a read it issued immediately. Background loads and stores can wait up to 2 ms for a staging lock, bounded by any read deadline. The engine tries the lock once. Unavailable staging pages or an expired read deadline produce a miss. Late I/O retains its page until the final response or connection retirement. SSD loads read chunkwise objects in leased batches, so SSD nodes reject layerwise format and overlapped loads at startup, as remote nodes do. Each write credit reserves a file slot and a persist queue entry before the worker copies data. The entry becomes available when the credit is returned or its pwrite finishes. A worker short of entries because of the node credit total or credit others hold is owed its share of the total, and a worker holding more than its share is asked to return unused credit. Writes in flight keep their entries and free them by themselves, so a shortfall they cause is not owed. While the oldest SSD write has been outstanding for `timeout_s`, the service grants no new credit: workers still store with credit already at hand, and stores without credit skip.

ATTACH reports the maximum pages per SSD frame: the smallest of the staging pages, both in-flight caps in pages and the protocol batch limit. An async chunk load takes at most the staging pages divided by `maru_load_read_depth` + 1 chunks per batch, so its reads in flight and one copying batch fit in staging, and reduces its read depth to the number of batches that fit within the frame limit. An async group load, which reads one batch at a time, takes at most the staging pages divided by `maru_load_read_depth` per batch. For a batch larger than the frame limit, the worker issues each frame once, after the preceding frame's answer. Each frame has its own deadline from when it is queued. A frame still waiting for the preceding answer misses when that answer's deadline passes. A busy service can refuse a frame immediately.
