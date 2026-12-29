# MaruResourceManager Architecture

The `MaruResourceManager` is a server that manages physical CXL DAX device pools for the Maru system. It provides memory allocation, deallocation, and region handle issuance to clients over TCP or a Unix socket. It handles two device types — DEV_DAX (character devices) and FS_DAX (filesystem-backed DAX mounts) — and ensures durability through write-ahead logging and periodic checkpoints. A background reaper automatically reclaims leaked allocations from terminated client processes.

## 1. Component Architecture

```mermaid
flowchart TB
    subgraph RM["Maru Resource Manager"]
        Main["Main<br/>CLI parsing<br/>Signal handling"]
        TCP["TcpServer<br/>TCP :9850<br/>Binary IPC protocol"]
        RH["RequestHandler<br/>Business logic<br/>Alloc / Free / Stats"]
        PM["PoolManager<br/>Pool management<br/>Free list tracking"]
        Reaper["Reaper<br/>Dead process detection<br/>Auto-cleanup"]
        Meta["MetadataStore<br/>Checkpoint save/load<br/>CRC32 verification"]
        WAL["WalStore<br/>Write-ahead log<br/>Crash recovery"]
    end

    Main --> TCP
    Main --> PM
    Main --> Reaper
    TCP --> RH
    RH --> PM
    PM --> Meta
    PM --> WAL

    subgraph Clients["Python Clients (maru_shm)"]
        C1["MaruShmClient #1"]
        C2["MaruShmClient #2"]
    end

    C1 <-->|"TCP"| TCP
    C2 <-->|"TCP"| TCP

    subgraph Storage["CXL Memory"]
        D1["/dev/dax0.0<br/>(DEV_DAX)"]
        D2["/mnt/pmem0/<br/>(FS_DAX)"]
    end

    PM -.->|"sysfs scan"| Storage
```

`PoolManager` is the central component that owns all shared state — pool metadata, allocation maps, and free lists. It performs device discovery by scanning sysfs for DEV_DAX and FS_DAX devices, and supports hot-plug via `SIGHUP`-triggered rescans (`kill -HUP $(pidof maru-resource-manager)`).

`TcpServer` accepts TCP client connections and dispatches requests to `RequestHandler`. It handles transport concerns including client identity parsing from the `client_id` field in requests.

`RequestHandler` contains all business logic — allocation, deallocation, access info lookup, and stats queries. It depends only on `PoolManager` and has no transport code.

`Reaper` runs a background thread that periodically detects terminated client processes and reclaims their leaked allocations through `PoolManager`.

`MetadataStore` persists the global allocation map (the checkpoint) and one identity record per pool (device UUID and layout), with integrity verification. `WalStore` provides crash recovery by recording every allocation and free operation to a write-ahead log before modifying in-memory state.

---

## 2. IPC Protocol

> **Note:** This section describes the Resource Manager's binary IPC protocol. MaruServer (`maru-server --backend cxl`) uses a separate RPC protocol over ZMQ (port 5555) — see the MaruServer documentation for details.

All messages use a fixed-size binary header (12 bytes) containing protocol magic, version (v2), message type, and payload length, followed by a type-specific payload. The RM listens on TCP. Its optional client Unix socket speaks the same protocol and opens when `--socket PATH` is given or an allocator plugin is selected. `MaruShmClient` uses the Unix socket for an address `unix:/path`.

For a same-host `MaruHandler` using the `cxl` backend, set `MaruConfig.rm_address` locally to opt in to the Unix socket. MaruServer's network handshake can select a TCP address. A node worker gets its pool descriptions from the StorageService socket selected by its local `maru_node` setting.

| Type | Direction | Description |
|------|-----------|-------------|
| `ALLOC_REQ` / `ALLOC_RESP` | client ↔ server | Allocate shared memory; response includes handle + device path |
| `FREE_REQ` / `FREE_RESP` | client ↔ server | Free allocation (requires valid auth token) |
| `GET_ACCESS_REQ` / `GET_ACCESS_RESP` | client ↔ server | Request device path + offset + length for an existing allocation |
| `HOLD_REQ` / `HOLD_RESP` | client ↔ server | Get access and record a hold for a named holder and instance |
| `NODE_HOLD_REQ` / `NODE_HOLD_RESP` | client ↔ server | Get access for a node service or worker and record its process identity and current node run (§5) |
| `MAP_HOLD_REQ` / `MAP_HOLD_RESP` | client ↔ server | Get access and record the mapping client's process identity (§5) |
| `UNHOLD_REQ` / `UNHOLD_RESP` | client ↔ server | Drop the holder's hold after deregistration or unmapping (requires the handle) |
| `RESET_HOLDS_REQ` / `RESET_HOLDS_RESP` | client ↔ server | A restarted holder drops the holds of its earlier process |
| `STATS_REQ` / `STATS_RESP` | client ↔ server | Query per-pool statistics and optionally the allocation mode |
| `ERROR_RESP` | server → client | Error with status code and message |

Every allocation returns a **Handle** containing a region ID unique within this Resource Manager, mmap offset, allocation length and an auth token. Independent RMs can issue the same numeric ID; keep the RM/pool identity with it. Clients present the handle for free and access operations.

### Memory access via device path

For a path-backed region, the server returns a **device path string** in `ALLOC_RESP` and `GET_ACCESS_RESP`. The client opens the path with `open()` and maps it at the handle's offset.

| DAX type | Device path example | Offset | Length |
|----------|-------------------|--------|--------|
| DEV_DAX | `/dev/dax0.0` | Real byte offset within device | Aligned allocation size |
| FS_DAX | `/mnt/pmem0/maru_42.dat` | 0 (file per allocation) | File size |

### Region fds

**Ordinary owners.** Before sending `kFdRequired`, a client that requires an fd must confirm `FD` through the [extended `STATS` request](#pool-statistics-and-allocation-mode). Older RMs omit the mode. An older DAX RM ignores the flag and can allocate a path-backed region, while an older plugin RM returns `-ENODEV` for ordinary allocations. Check `ALLOC_RESP.accessType` on every successful allocation before mapping. If it is `LOCAL`, immediately `FREE` the returned handle and report the mismatch. Never open the returned path as a fallback.

For FD allocations, use the RM's Unix socket, set bit 0 (`kFdRequired`) of `AllocReq.reserved` and leave the device path empty. Leave both reserved fields zero for DAX. An RM that supports the flag checks well-formed `ALLOC` requests in this order before consulting the response cache.

1. Unknown bits return `-EINVAL`.
2. A DAX RM rejects the FD flag with `-EOPNOTSUPP`. In plugin mode, TCP or a missing FD flag now returns `-EOPNOTSUPP` instead of `-ENODEV`.
3. An FD request that passes those checks but includes a device path returns `-EINVAL`.

`ALLOC_RESP` carries `FD` (2), the handle, the requested byte count and empty path and UUID fields. The handle's offset is zero and its length is the full grant, which may exceed the request. The RM keeps the original fd. The allocating process owns the region and can pass the handle to other processes on the same host.

Each mapper sets bit 0 of `MapHoldReq.reserved` and sends `MAP_HOLD` to the same Unix socket. The RM checks the handle and owner type, duplicates the fd and records a durable process hold before sending one fd with `SCM_RIGHTS`. The `MAP_HOLD_RESP` payload has an empty path and UUID, offset zero and the full grant length. Repeating the request with the same holder returns another fd under one hold. Map with `MAP_SHARED` and close each received fd after the mapping attempt. Unregister and unmap before `UNHOLD`. If the response is lost, the hold may already exist.

TCP or unflagged `MAP_HOLD`, `GET_ACCESS` and `HOLD` cannot obtain a plugin region and return `-EOPNOTSUPP`. A missing or draining region returns `-ENOENT` and a bad token returns `-EACCES`. A path on another host refers to that host's socket. An independent RM has no matching allocation or token. Multi-host direct mappings over a CXL switch still require DAX mode.

**Node owners.**

A node region from an allocator plugin has no device path. `NODE_ALLOC_RESP`, and each region of `NODE_CLAIM_RESP` and `NODE_HOLDS_RESP`, mark it with access type `FD` (2; `NodeRegionInfo.accessType`, formerly a reserved zero) and an empty path. A process maps it through the fd that a successful `NODE_HOLD_RESP` carries (`SCM_RIGHTS`) on the Unix socket. Over TCP, `NODE_HOLD` of such a region answers `-EOPNOTSUPP` and records no hold, and `GET_ACCESS`, `HOLD` and `MAP_HOLD` answer `-EOPNOTSUPP` on either socket.

StorageService and workers map `local_cxl` FD regions read-write at offset 0 and close each received fd after the mapping attempt. Workers use the RM address from the pool descriptor. For a second mapping under the same hold, the worker sends `NODE_HOLD` again with the same holder to receive a fresh fd. It drops the hold after the last mapping has been unregistered and unmapped.

When StorageService restarts while the RM stays up, it can claim those FD regions again and offer them for Catalog adoption, subject to the same previous-run hold checks as path-backed regions.

### Client identity

Requests that require owner tracking (`ALLOC_REQ`, `FREE_REQ`) include a `client_id` field in the payload (`hostname:pid` format). The server extracts the PID for allocation ownership and Reaper tracking.

### Pool statistics and allocation mode

An empty `STATS_REQ` keeps the original response layout. To discover the allocation mode without allocating, send the little-endian uint32 value `1` (`kStatsIncludeAccessType`) as the request body. The RM appends one uint32 after all pool entries, `LOCAL` (0) for DAX or `FD` (2) for a selected allocator plugin, even if its backing allocator is down. Other nonempty request bodies return `-EINVAL`.

Only ordinary FD `ALLOC` requires `FD` in the extended `STATS` response. Older RMs ignore the option and omit the field. If the field is missing, clients that require an fd must stop before sending ordinary `ALLOC`. Path-based clients can still use a DAX RM. An empty pool list alone does not distinguish plugin mode from a DAX host with no available pools.

Node clients use the access type in `NODE_ALLOC_RESP`, `NODE_CLAIM_RESP` and `NODE_HOLDS_RESP` directly. Older RMs that support plugin-backed node regions already serve `NODE_ALLOC` and pass fds with `NODE_HOLD` over Unix sockets even when `STATS` omits the mode.

The response starts with a uint32 pool count. Each pool entry contains these fields, followed by the device path bytes.

| Field | Type | Description |
|-------|------|-------------|
| `devPathLen` | uint32 | Byte length of the device path |
| `dax_type` | enum | `DEV_DAX` (character device) or `FS_DAX` (filesystem DAX) |
| `total_size` | uint64 | Total pool capacity in bytes |
| `free_size` | uint64 | Currently available space in bytes |
| `align_bytes` | uint64 | Alignment requirement in bytes |

Stats can be queried via `MaruShmClient.stats()` in Python or the `maru_test_client stats` CLI tool.

---

## 3. Memory Management

Each discovered CXL device becomes a **pool** with a sorted free list of extents (offset + length pairs). The allocation algorithm uses **first-fit with alignment**: it scans the free list for the first extent that can accommodate the aligned request size, splits the extent into residual fragments if needed, and returns a Handle pointing to the allocated region.

For **DEV_DAX** pools, a single character device (`/dev/daxX.Y`) is shared by all allocations. The Handle's offset field contains the real byte offset within the device. For **FS_DAX** pools, each allocation creates a dedicated file (`<mountpoint>/maru_<regionId>.dat`) of the requested size, and the Handle's offset is always zero. The file is unlinked on free.

All allocation sizes are rounded up to the pool's alignment boundary. For DEV_DAX, the alignment is read from the sysfs `align` attribute (typically 2 MiB). For FS_DAX, it is determined from the block device's logical block size, with a 2 MiB minimum.

(allocator-plugin-deployment)=
### Allocator plugins

On some hosts another allocator already keeps the ledger of who owns which bytes of the CXL memory, for example a host service that other runtimes allocate from too. If the RM split the same devices by itself, each ledger would hand out bytes the other one had already given away. When the RM selects an allocator plugin, it skips DAX discovery and gets both ordinary and node regions from the plugin. It opens `<state-dir>/rm.sock` by default for FD mapping, or the path set by `--socket`.

The *backing allocator* is the allocator outside Maru that owns the memory. An *allocator plugin* is the `.so` the RM loads to get chunks from it. The RM stays the broker for Maru processes: node runs, holds and the cleanup after dead processes stay in the RM, and the plugin only grants chunks and takes them back.

**Loading.**
- At startup the RM looks for `.so` files in `<libdir>/maru/allocator-plugins/`. CMake sets `<libdir>` from the install prefix and library directory at build time. For a custom install location, set `CMAKE_INSTALL_PREFIX` or `CMAKE_INSTALL_LIBDIR` when configuring the build.
- The plugin runs inside the RM with the RM's privileges. The RM opens each directory in the path and each candidate relative to a checked directory fd, with `O_NOFOLLOW`. It checks ownership with `fstat` and accepts root or the RM's user. The plugin directory and regular files must have group and other write permission disabled. A writable ancestor must have the sticky bit set and the next directory must exist and pass the checks. The RM loads the checked file through `/proc/self/fd/N`.
- The packaged systemd service runs as root by default, so each directory in the plugin search path must be owned by root. If discovery reports an unsafe directory, fix the reported ownership or permissions before retrying.
- Each plugin exports `maru_allocator_plugin_v1()`; see `maru_resource_manager/include/maru/allocator_plugin.h`. After checking the ABI and required callbacks, the RM calls `probe()` for each candidate. It reports whether the backing allocator is installed on this host (`1` or `0`) or returns `-errno` if the check fails. It checks installation independently of whether the allocator is running.
- If exactly one plugin reports an installed allocator, the RM selects it. With no match or a missing plugin directory, the RM uses DAX. Multiple matches, an unsafe or unreadable directory, a candidate that fails to load, or a failed probe stop startup. The RM fails closed here because falling back to DAX could let two allocators hand out the same memory. Handler plugins supply optional hooks and can soft-fail.
- `--allocator-plugin=NAME` checks only `NAME.so` and requires its `probe()` to report an installed allocator. `--allocator-plugin=none` skips discovery and forces DAX mode.
- Only the selected plugin gets an `open()` call. With no `--allocator-plugin-config` override, the plugin uses its own settings. `probe()` and `open()` leave connecting to `allocate()`, so the RM can start while its allocator is still starting or restarting. Until the plugin reaches it, eligible `ALLOC` and `NODE_ALLOC` requests return `-EAGAIN`.

**Deployment.**
- Deploy the RM's Unix socket and plugin support first. Upgrade StorageService and workers to a release with FD mapping support before installing the allocator plugin package.
- Open the RM's client Unix socket before installing the plugin on a `local_cxl` host. In DAX mode the RM opens it only with `--socket`. Use the absolute path of `<state-dir>/rm.sock` when the state directory meets the requirements in §7. Otherwise, use a client socket directory that meets those requirements and keep the same `--socket` after installing the plugin.
- The client socket defaults to mode `0600`, which gives access to the RM account. If StorageService or workers run under other accounts, set `--socket-group GROUP` on the RM to give a trusted group access with mode `0660`. Include all local StorageService and worker accounts in that group. Give them search (execute) permission on every directory leading to the socket, and keep the socket's immediate parent free of group and other write permission.
- After setting the socket options, restart the RM to apply them. For the packaged systemd service, set the options in the `ExecStart` override described in §7 and run `sudo systemctl restart maru-resource-manager`. Start new login sessions or restart client services after changing their groups. Check that each client account can connect before switching the tier.
- Remove `dax_path` from the tier. Omit `local_cxl.rm` only with a StorageService release that supports automatic RM selection and an RM that reports `FD` in `STATS` at both default endpoints. With earlier FD-aware releases of either component, specify `"rm": "unix:/var/lib/maru-resourced/rm.sock"`. Also specify the actual Unix address if either endpoint differs.
- Restart StorageService. It advertises the selected RM address to the worker with each pool. A client that sends `NODE_HOLD` for an FD region over TCP gets `-EOPNOTSUPP`, and the RM records no hold.
- Before installing the plugin package, stop StorageService, its workers, and any other clients using DAX regions. With the RM still in DAX mode, use `maru-rm-ctl allocations` to find remaining regions and holds. Run `maru-rm-ctl release-node NODE --confirm` for each stopped StorageService node that owns DAX regions. Use `maru-rm-ctl release REGION --confirm` for allocations from other stopped clients. Once a holder is gone for good, clear its remaining holds with `maru-rm-ctl drop-holds HOLDER --confirm`.
- Check that `maru-rm-ctl allocations` shows no DAX regions before switching the RM to the plugin. Plugin mode refuses to start while a DAX region remains, including a freed region with an outstanding hold. If that happens, restart the RM with `--allocator-plugin=none` and finish returning the regions. Keep StorageService and its workers stopped until the RM has restarted with the plugin selected.
- The plugin package must declare a dependency on a Maru release that includes FD support in both StorageService and the worker. The version requirement must block installation with older Maru releases.
- On a host where another allocator owns the CXL memory, name the plugin with `--allocator-plugin=NAME`. If the plugin package is missing, the RM then stops at startup. Automatic discovery would use DAX instead, and the RM writes its header to a DAX device that has none, over bytes the other allocator may have given away.
- On hosts where the RM owns the DAX devices, use `--allocator-plugin=none` to skip the plugin path checks and keep serving path-backed clients. Automatic discovery can also use DAX when the path checks pass and there is no plugin match. Configure `<libdir>` with a path that has no symlink components when using automatic discovery.

**Device commands.** In plugin mode, the plugin manages the devices. The RM refuses `exclude`, `include`, `discard`, and `wipe` with `EOPNOTSUPP` before touching the devices or the excluded device list, and `maru-rm-ctl` prints the refusal and exits with status 1. `status` and `allocations` remain available.

**Regions.**
- A flagged `ALLOC` on the Unix socket or a `NODE_ALLOC` without a device path asks the plugin for one chunk and makes it an FD region.
- Overlapping retries of the same FD `ALLOC` with the same client ID and nonzero request ID share one result. A timeout leaves the outcome unknown. Retry with the same ID and unchanged payload. The RM caches up to 1,024 replies for up to 60 seconds. After eviction or an RM restart, a retry can allocate another region.
- The reply cache and the allocation have separate lifetimes for both ordinary FD and DAX `ALLOC`. After the owner's last connection closes, the reaper can reclaim the region once the disconnect grace period expires (30 seconds by default). A retry can still replay a successful reply with the old handle. If `MAP_HOLD` on that handle returns `-ENOENT`, treat the allocation as lost. Discard the handle and send `ALLOC` with a new request ID.
- Both `ALLOC` and `NODE_ALLOC` return the plugin's errors unchanged. After an explicit `-EAGAIN`, retry the same request with the same nonzero request ID once the allocator is ready. The RM does not cache that error.

  | Error | Meaning |
  |---|---|
  | `-EAGAIN` | nothing ready, or the allocator cannot be reached |
  | `-ENOMEM` | no capacity left |
  | `-EINVAL` | the size or another condition of the request cannot be met |
  | `-ENODEV` | no pool to allocate from |
  | `-EIO` | any other failure |

- The RM keeps each chunk's fd for as long as the region lives and hands a copy to each successful `MAP_HOLD` or `NODE_HOLD` on the Unix socket.
- Ordinary owners use `FREE` and the usual reaper rules. Owner exit, PID reuse or grace expiry after the last connection closes can reclaim a live chunk. A held region drains until the last `UNHOLD` or the reaper removes the last dead mapper's hold. Node leases apply only to node owners.
- Once a region is freed and its last hold dropped, the RM closes its fd and calls `release()` before the next plugin allocation or on the reaper's next pass, whichever comes first.
- The RM relies on three guarantees from the plugin, specified in `allocator_plugin.h`:
  - A chunk's bytes stay valid, and go to no one else, while any fd or mapping of it exists, even after the plugin loses its connection to the backing allocator or the allocator restarts. A worker that has not unmapped yet keeps valid memory.
  - A chunk ID is never reused while the plugin's context is open, so a `release()` of a chunk granted over an ended connection never touches a chunk granted since.
  - `allocate()`, `status()` and `max_chunks()` return within `MARU_ALLOCATOR_PLUGIN_MAX_CALL_SECONDS` (5 s), also when the allocator does not answer. The RM makes one call at a time per plugin, so a stuck `allocate()` would hold up the reaper's `release()` calls. For `NODE_ALLOC`, StorageService's `MaruShmClient` raises an exception on the first error without retrying. If the RM does not reply, the client times out after 10 s. A chunk the allocator granted to a request the plugin gave up on must not stay charged.

**Open files.** Each live chunk region, and each chunk waiting for release, keeps one open fd in the RM. At start the RM raises its soft open file limit to the hard one. It warns if that is below `max_chunks()` plus `--max-clients`; under systemd, raise `LimitNOFILE` then.

**Restarts (ABI version 1).**
- ABI v1 cannot reattach chunks. On restart the RM drops ordinary and node chunk records and their holds. The allocator keeps the bytes reserved until all previous fds and mappings are gone. Ordinary clients must allocate again.
- The ledger still records chunk regions in the WAL, so their region IDs are never issued again. At the next start the RM drops their records and ends the current run of each node that still owned a chunk region. If all of a node's lost chunk regions were already freed and waiting for their last holds to drop, its current run continues.
- The StorageService of an ended run gets `-EKEYEXPIRED` at its next `NODE_RENEW` and claims the node again with a new run. The node's `local_cxl` KV is then a miss.
- A StorageService restart keeps the regions, as for DAX regions.
- The ABI keeps room (`reserved`) for re-attaching chunks after an RM restart.

**Status.** `maru-rm-ctl status` prints `allocator_plugin=PATH` and then the plugin's `status()` lines. `allocations` prints `device=plugin chunk=<id>` for each chunk region. The RM logs a warning for any `allocate()`, `status()` or `max_chunks()` call that takes longer than `MARU_ALLOCATOR_PLUGIN_MAX_CALL_SECONDS`.

**Testing.** `maru_resource_manager/tests/memfd_allocator_plugin.cpp` is a plugin over memfd chunks, built with the tests. Its config sets the capacity, makes the release of a mapped chunk wait as a real allocator would, makes the allocator unreachable while a given file is absent, and delays `allocate()`, `status()` or `max_chunks()` (`delay_ms`, `slow`).

---

## 4. Persistence & Recovery

The **allocation ledger** is the only authority on which ranges are in use: the global checkpoint (`global.meta`) plus the write-ahead log (WAL) since it. Every allocation and free is appended to the WAL (and synced) before it is acknowledged. A **checkpoint** writes the whole ledger, including pools whose device is absent or refused, to `global.meta` and retires the WAL. Free lists are not persisted: a pool's free list is its device's data range minus its live allocations.

Each pool also has a record, `pool_N.meta` (version 7), holding the device's UUID and the layout it was served with (type, data range, alignment). It is written before the pool is first served and whenever the pool starts over; checkpoints do not write it. Records of version 6, written by earlier resource managers, hold a free list only and are migrated (see below).

**Startup.** The resource manager reads the excluded device list, `global.meta` and the WAL, and builds the ledger for every pool. It then judges each device on its own:

| The device | Outcome |
|---|---|
| Carries the recorded UUID, its layout matches the record and its identity tags, and its allocations fit | Served as recorded |
| Has no header and no history | New pool: a fresh UUID header and record |
| Lost its header, or its layout changed (e.g. re-provisioned to another size), and no allocation on it may still be in use | Starts over (reset): the pool is rebuilt from the device; the previous record is kept as `pool_N.meta.reset-<time>` |
| As above, but an allocation's owner may still be running (a remote owner, or a local process that is alive) | Refused: not served, nothing written; the rest of the resource manager keeps running |
| Holds another pool's UUID, an unknown header version, a record from a newer resource manager, or a UUID another device also holds | Refused |
| Formatted by ROOF, excluded, or not answering, or the pool records cannot be listed | Skipped (excluded devices are never opened) |

An owner counts as gone only when it is a local process whose PID no longer exists, or one recorded in an earlier boot (the `boot_id=` line of `rm.conf`). Remote owners are never assumed gone by recovery. Ledger recovery stops startup when it cannot trust the ledger or write the state directory: an unreadable `global.meta`, WAL or excluded device list; pool records without `global.meta` (unless the WAL reaches back to region 1); one region ID claimed by two different records (possible only in a WAL in which a resource manager before #91 reused region IDs; stop every client, move the WAL aside and restart); a missing secret with live allocations. Devices are rejudged at every rescan (every 10 s and on SIGHUP), so a refused device whose last local owner exits starts over automatically.

**Identity tags.** The reserved area after the 32-byte header holds, every 256 bytes up to 2 MiB, a tag with the device UUID and its own offset. A region whose interleave members were swapped, reordered or reset keeps its header but no longer has consistent tags, and is treated as a changed layout.

**Migration.** `global.meta` and the WAL keep their format, so the ledger carries over as it is. A version 6 record holds only a free list, which the ledger makes redundant, so it is treated like a missing record: a device with its header and allocations that fit is served and recorded as version 7; a device without its header starts over or is refused as in the table above. A version 6 device whose layout changed while its header survived is therefore served once at the upgrade; the identity tags written then catch later changes.

**Checkpoint.** A checkpoint writes `global.meta` (tmp, fsync, rename), syncs the directory and then removes the WAL. If a crash loses the removal, the WAL is applied again onto the checkpoint that already holds it, with the same result: this resource manager never reuses a region ID, an ALLOC already in `global.meta` is skipped, and a FREE of a region not in it does nothing. The exception is a WAL in which a resource manager before #91 reused a region ID; startup then exits as above. When `global.meta` is missing at startup, an empty one is created and the WAL is kept.

**Operator commands**: [`maru-rm-ctl`](../api_reference/maru_rm_ctl.md) shows why a device is not served and resolves it (`include` with `--reinit`, `--adopt` or `--restore-header`; `discard`; `release`).

**Downgrade** is forward-only: an earlier resource manager exits on a version 7 record, and cannot serve a pool with allocations without a version 6 free list. To go back, stop all clients, check that `maru-rm-ctl allocations` is empty, stop the resource manager, move `pool_*.meta` aside, and start the earlier version.

**Deployment assumptions** (shared with the reaper, §5): host names are unique in the cluster, and local clients and the resource manager share the host PID namespace. `rm.conf` belongs to the resource manager: do not manage it with configuration tools or restore it from a backup.

---

## 5. Reaper

The Reaper periodically checks the liveness of each allocation's owner process. When the process exits, the RM reclaims its allocations. A held allocation drains before its extent returns to the free list.

To defend against **PID reuse**, the server reads the owner's process start time when it starts handling an allocation request and records it with the allocation. If the PID is alive but its current start time differs from the recorded one, the owner has exited and another process has its PID, so the reaper reclaims that allocation. Allocations made by the new process record its own start time and stay.

Start times are kept in memory only. An allocation restored after an RM restart has none, and neither does one whose owner's start time could not be read. If the PID of such an allocation's owner is reused, the RM keeps the allocation until that PID is gone or the disconnect grace period of its `client_id` expires.

Allocations of a pool that is not served (absent, refused or excluded device) are reclaimed only when a local owner is gone; the grace period below does not apply to them, because a remote owner cut off by the network may still be running.

The server tracks both TCP and Unix socket connections. For a **remote client** (different hostname), connection state is the only liveness signal. The grace period starts when the last connection that named a process's `client_id` closes (`--grace-period`, default 30 seconds). A new connection that sends the same `client_id` during that period cancels the timer. Otherwise the reaper can reclaim the allocations even if the local owner is still running.

Local vs. remote is determined by comparing the client's hostname (from `client_id`) against the server's hostname. TCP keepalive (idle 10s, interval 5s, count 3) detects dead connections in ~25 seconds, after which the grace period starts — so a crashed remote client's allocations are reclaimed after ~55 seconds total.

The RM also closes a connection, TCP or Unix, when it cannot send a reply for 30 seconds. Usually the client has left so many replies unread that the socket buffers are full. If it was the client's last connection, the grace period starts.

**Held regions.** A node service or worker holds CXL regions while mappings or NIC registrations can access them. Returning an allocation does not override a hold: the region becomes *draining*, `GET_ACCESS` refuses it, and its range stays out of the free list until the final hold ends. Services remove NIC registrations before releasing their holds, so late RDMA writes cannot target reused ranges. Node ownership and process identity protect restart adoption; a live old worker can keep an earlier run's range held. Holds survive Resource Manager restart. If a holder is gone permanently, `maru-rm-ctl drop-holds HOLDER --confirm` removes its holds. See {doc}`node_storage_service` for source pins and write-domain fencing.

**Mapped regions.** A `cxl` Handler can still access a region after MaruServer returns it. `MaruShmClient.mmap()` takes a durable `MAP_HOLD` before opening the device. Each client in a process has its own holder name (`mmap:<host>:<pid>:<id>`). `munmap()`, `free()` and `close()` drop the hold after the mapping closes. If exported buffers prevent closure, the hold stays until process exit. A Handler keeps mappings it opened to read other instances' regions until it closes. A forked child inherits the mapping, but its protection ends when the parent's hold ends. A child needs its own client for new mappings.

A map hold records the host, boot ID, PID, process start time and PID namespace. On the same boot, the reaper drops a local process's hold after confirming exit and observing `--hold-grace` (default 5 s). A container must share the RM's hostname and PID namespace for this check. The RM also recognizes holds from an earlier local boot. For a process the RM cannot check, use the holder name from `maru-rm-ctl allocations` with `drop-holds` once the process is gone. A client retries an unconfirmed drop when it communicates with the RM again and when it closes.

With an RM that predates `MAP_HOLD`, the client logs a warning and maps without a hold. When opening a new mapping, it checks for support at most once every 60 s. Once an upgraded RM accepts a map hold, the client also requests holds for its existing unprotected mappings. A client that only reuses cached mappings stays unprotected until it opens a new mapping or restarts.

---

## 6. Security

Every allocation receives a **cryptographic auth token** derived from the Handle fields and a server-side secret. Free and access requests must present a valid token; invalid tokens are rejected.

The secret is generated on first start and persisted to the state directory. On restart, if allocations exist from a previous run, the secret is loaded; if it is missing, startup is aborted to prevent token verification failures.

**Owner verification** ensures that clients can only free their own allocations — the `client_id` (`hostname:pid`) is recorded at allocation time and must match the freeing client's identity. Note that `client_id` is self-reported by the client; it provides ownership tracking rather than authentication. The auth token is cryptographically bound to the `client_id`, so forging a valid token requires knowing both the Handle fields and the server-side secret.

**PID reuse tracking.** The reaper checks local process start times. The disconnect grace period applies to both local and remote owners. Metadata services or readers may still hold handles. NIC registrations and mappings have the separate RM hold/draining lifetime described in §5.

**Device permissions:** For path-backed DAX regions, clients open device paths directly and need read/write access to the CXL device files. Configure via `chmod` or group-based permissions.

**Client Unix socket.** When enabled, the socket is mode 0600. With `--socket-group GROUP`, it is mode 0660 and owned by that group. The RM creates it privately and publishes it with the final permissions. A denied client gets an error naming `--socket-group`. Clients need search permission on the directories leading to the socket.

- *Region fds.* In plugin mode, the RM gives clients chunk fds and controls access to the memory. Any process that can connect to the Unix socket can claim a node and receive its regions' read/write fds. The socket is therefore mode 0600 unless `--socket-group GROUP` names the group allowed in; it is then mode 0660 and owned by that group.
- *Plugins.* Plugins run with the RM's privileges. See "Loading" above for the checks.

---

## 7. Server Configuration

The server is configured via CLI arguments. On startup, the resource manager writes host, port, and log level to `rm.conf` in the state directory (atomic tmp+rename) for reference. It records the client socket path when that socket is enabled. The same file holds the `boot_id=` line used by recovery (§4).

| Option | Default | Description |
|--------|---------|-------------|
| `--host`, `-H` | `127.0.0.1` | TCP bind address (use `0.0.0.0` for remote access — see security note below) |
| `--port`, `-p` | `9850` | TCP port |
| `--state-dir`, `-d` | `/var/lib/maru-resourced` | State directory for WAL and checkpoints |
| `--log-level`, `-l` | `info` | Log level: `debug`, `info`, `warn`, `error` |
| `--num-workers`, `-w` | `32` | Worker thread pool size |
| `--grace-period`, `-g` | `30` | Seconds to wait after a local or remote owner's last connection closes before reaping its allocations |
| `--max-clients`, `-m` | `256` | Maximum concurrent client connections |
| `--socket` | Off in DAX mode. `<state-dir>/rm.sock` in plugin mode. | Enable the client Unix socket at this absolute path. Mode 0600 by default. |
| `--socket-group` | (none) | Set the enabled client socket's group (name or gid) and mode 0660. With the socket off, the RM logs a warning. |
| `--allocator-plugin` | Automatic discovery | Select `NAME.so` by name, or use `none` to force DAX |
| `--allocator-plugin-config` | Plugin settings | Pass an override string to the selected plugin's `open()` |

TCP and the admin socket start in both modes. With a selected plugin, the client socket defaults to `<state-dir>/rm.sock`. In DAX mode, including `--allocator-plugin=none`, the client socket opens only when `--socket PATH` is given. Startup fails if an enabled client socket cannot be opened. The `--socket` path must be absolute. Socket paths cannot contain line breaks.

Use an existing client socket parent directory owned by root or the RM user with no group or other write permission. The RM needs write and search permission on that directory and keeps a private `.maru-socket-locks` directory there. The state directory holds `admin.sock` and needs read permission for recovery. The RM binds and listens on `admin.sock` before plugin discovery and starts serving admin requests after pool recovery.

All RMs that share a client socket parent must run under the same effective UID. To change the user of just one RM, give its client socket a separate parent if it shares one. Use `--socket` to move a client socket. The admin socket follows the state directory, so move the existing state and set `--state-dir` if the admin socket also needs a separate parent. Update the service and client settings below before restarting.

Stop every RM using the affected socket parents before moving them or changing ownership. As an administrator, make sure the state directory and socket parents meet the permission requirements for the new user, and verify that the new service account can access the devices the RM serves. Transfer ownership of existing RM state files to the new user and keep their modes. Set the owner of each existing `.maru-socket-locks` directory used by the new user to that user and its mode to 0700. If a stopped RM left any of its socket files behind, remove them before restarting the service.

When using `--socket-group`, check that the new service process can assign the configured group. For an unprivileged RM, use its effective group or one of its supplementary groups. Check the groups set by the service manager as well as the account's group memberships. If needed, change `--socket-group` or the service's group configuration before restarting.

### Daemon mode (production)

The recommended way to run the resource manager is as a systemd service:

```bash
sudo systemctl start maru-resource-manager
```

To customize options, use `sudo systemctl edit maru-resource-manager` and override `ExecStart`.

When moving the state directory, create the new directory, move the state while the service is stopped, and update both `ExecStart` and `ReadWritePaths` in the unit drop-in. This example moves state to `/var/lib/maru-rm` and enables the client socket in the same directory.

```ini
[Service]
ExecStart=
ExecStart=/usr/local/bin/maru-resource-manager --state-dir /var/lib/maru-rm --socket /var/lib/maru-rm/rm.sock
ReadWritePaths=
ReadWritePaths=/var/lib/maru-rm
```

The empty assignments clear the old executable command and writable path list. Preserve any other RM arguments and include the parent of a custom `--socket` in the writable path list. Create those directories before starting the service. Use paths outside `/home`, `/root`, and `/run/user`, which the packaged unit hides, and outside `/tmp` and `/var/tmp`, which the unit sees privately. Set `User=` if changing the service account, and set `Group=` or `SupplementaryGroups=` if needed for `--socket-group`. [systemd.service](https://www.freedesktop.org/software/systemd/man/latest/systemd.service.html), [systemd.exec](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html)

### Direct mode (development/debugging)

```bash
maru-resource-manager --host 127.0.0.1 --port 9850 \
                      --state-dir /var/lib/maru \
                      --log-level debug
```

> **Security note:** The default bind address is `127.0.0.1` (local-only). When binding to `0.0.0.0` for multi-node deployments, auth tokens and device paths are transmitted in plaintext. Use an encrypted tunnel (WireGuard, SSH tunnel, IPsec) to protect the traffic.

### RM address propagation

On one host, omit `maru-server --rm-address` or the StorageService tier's `local_cxl.rm` to query `127.0.0.1:9850` with extended `STATS`. A `LOCAL` reply or a missing mode keeps the TCP connection. An `FD` reply selects `unix:/var/lib/maru-resourced/rm.sock`. The service checks that the socket also reports `FD` before using it. MaruServer exits if either query fails. StorageService repeats the query while the RM is down, restarting or busy, and stops on any other failure. A tier with `dax_path` skips discovery and defaults to TCP.

Both default endpoints must belong to the same RM. `STATS` reports the mode but carries no RM identifier. If several RMs run on the host or either endpoint differs, specify the intended RM directly. Explicit addresses disable selection. For FD regions, pass `--rm-address unix:/absolute/path/to/rm.sock` or set `local_cxl.rm` to that address. MaruServer sends the FD address in its handshake. StorageService sends the selected address with each pool.

StorageService retries `NODE_CLAIM` at the configured or selected address while the RM is down, restarting or busy. A missing Unix socket stops the `STATS` query during selection but allows a retry during `NODE_CLAIM`. A wrong socket type, denied access or a malformed reply stops startup at either step.

For multi-host DAX, specify a TCP address reachable from every host.

```bash
maru-server --port 5555 --rm-address 192.168.1.100:9850
```

MaruHandler takes the address from MaruServer's handshake. For FD regions it always uses the server's `unix:/path`. In DAX mode it uses `MaruConfig.rm_address` instead when that is a `unix:/path` address, or when the server sends a `unix:/path` address or none. `connect()` fails if the handshake fails twice.

When a client socket moves, update every affected `unix:/path` address before restarting those clients. Check `maru-server --rm-address`, local `MaruConfig.rm_address`, addresses passed directly to `MaruShmClient`, and the StorageService tier's `local_cxl.rm` setting. Recreate clients or restart the affected services and workers so they use the new address. When the state directory moves, use `maru-rm-ctl --state-dir` with the new directory or pass the new admin socket path with `--socket`.
