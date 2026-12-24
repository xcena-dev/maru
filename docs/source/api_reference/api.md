# Python API

## MaruHandler

MaruHandler stores and retrieves shared KV objects. MaruServer manages metadata for the selected backend (`maru-server --backend cxl` or `maru-server --backend node`). The backend determines where allocation and read buffers live.

```python
from maru import MaruConfig, MaruHandler
```

### Usage

This example and the `AllocHandle`/`MemoryInfo` descriptions below use the default **`cxl` backend**. A returned memoryview points into a directly mapped CXL region. On the node backend (selected by `maru_node`), the StorageService owns the pool. A remote worker reads directly into its registered staging and returns a result that must stay owned through the final GPU copy. See {doc}`../design_doc/node_storage_service`.

```python
config = MaruConfig(server_url="tcp://localhost:5555", pool_size=1024 * 1024 * 100)

with MaruHandler(config) as handler:
    data = b"hello world"

    # Store: alloc → write → register
    handle = handler.alloc(size=len(data))
    handle.buf[: len(data)] = data
    handler.store(key="example-key", handle=handle)

    # Retrieve (zero-copy memoryview into CXL memory)
    result = handler.retrieve(key="example-key")

    # Check existence
    handler.exists(key="example-key")

    # Delete
    handler.delete(key="example-key")
```

### Key Behaviors

The following behaviors describe the default `cxl` backend:

- **Context-manager connection**: Entering `with MaruHandler(config)` connects when `auto_connect=True` (default). Construction alone does not connect; outside a context manager call `connect()` explicitly.
- **Failed connection**: If a required step fails (handshake, initial region, or statistics when enabled), `connect()` logs the cause, tries to release what that attempt set up and returns `False`. `connected` stays `False`, and the same Handler can call `connect()` again. `False` does not confirm that the region was returned: if MaruServer does not confirm it, a warning names the region ID, and the region may stay allocated there.
    - A shared region that cannot be mapped eagerly only logs a warning, and `connect()` goes on.
    - An interrupt such as `KeyboardInterrupt` is raised again after the same cleanup.
    - Entering the context manager does not raise when `connect()` returns `False`, so check `handler.connected` before using the Handler.
- **Auto-expand**: Automatically allocates new memory regions when current ones are full
- **Deduplication**: A single `store()` skips registration if the key exists. If the existence check times out, fails or returns an invalid reply, `store()` returns `False` and keeps the original page. It frees the unused new page. Only a confirmed miss lets it replace the original page.
- **Zero-copy retrieve**: Returns memoryview pointing directly into mmap region
- **Concurrency**: The `cxl` write lock serializes store/delete. Reads can still perform RPC, mapping and synchronization; this is not a promise of lock-free execution. With a Handler that maps data (not `metadata_only`), a `close()` during `connect()` on another thread waits for it and then closes.

For node reads, retain each result until its final CPU read or GPU copy completes, then call `handler.release_retrieved([result])`.

### Local FD regions

For {ref}`an allocator plugin on one host <cxl-fd-setup>`, the same Handler calls work with an fd from the RM. Each mapping holds the region until unmap. Release exported views before closing the Handler. `get_region_dax_path()` returns `None` for FD regions.

On initial failure, `connect()` logs the cause and returns `False`. If expansion fails, `alloc()` raises `ValueError`. Failed shared mappings are skipped during eager mapping or return a miss on retrieval. The Handler tries to return its own failed allocation. `RequestAllocResponse.error` preserves FD failures such as `ALLOC -EAGAIN` and `ALLOC -ENOMEM`.

If the RM socket is missing or inaccessible before the server sends an allocation, the error is `ALLOC -ENOENT` or `ALLOC -EACCES`. If a complete request was sent and the server cannot determine its result after retrying, the error includes `(outcome unknown)`. The allocation may have succeeded even if the Handler timed out.

For initial and expansion allocations the Handler generates a request ID. An FD server advertising `alloc_replay` lets the Handler retry a timeout once automatically with that ID. After another timeout, retrying `connect()` or the next expansion on the same Handler reuses the outstanding ID. A fresh Handler cannot resume it. An explicit allocator refusal ends the request.

Direct RPC callers can pass the same keyword-only `request_id` to `request_alloc()` or `request_alloc_async()` when retrying with the same instance and size. Use a fresh nonempty string of at most 64 characters for each new allocation. Omitting the ID makes each call independent. The nonblocking call leaves the wait and retries to its caller. Older servers may ignore the ID. Check for `alloc_replay` before retrying automatically.

At the RM client level, `MaruShmClient.allocation_mode()` returns `AccessType.FD`, `AccessType.LOCAL` or `None` for an older RM. `stats()` still returns pool statistics. `MaruShmClient(address, *, fd_required=True)` requires a local Unix socket and checks the mode before ordinary allocation. The keyword defaults to `False`. With it enabled, `mmap()` maps only an fd from `MAP_HOLD` and closes the received descriptor even if mapping fails.

For both FD and DAX, a cached mapping belongs to the full handle. If a different token, offset or length arrives for the same region ID, `mmap()` and `munmap()` raise a `RuntimeError` with `-EACCES` and leave the original mapping intact. Handler retrieval treats the conflicting entry as a miss.

### Backend-specific operations

| Operation | `cxl` | node |
|---|---|---|
| `alloc`, `store`, `retrieve`, `exists` and batch forms | Directly mapped CXL | Service credit, Catalog operations on keys, and a mapped pool or worker RDMA |
| `delete`, `pin`, `unpin` and batch pin/unpin | Key-registry operations | Handler raises `NotImplementedError`; Catalog source pins are managed by the read path |
| DAX mapping accessors | Handler's CXL mappings | Do not expose a remote DAX mapping |
| `release_retrieved` | No result ownership to release | Release results after the final read or GPU copy |

`healthcheck()` checks the metadata connection/heartbeat. It does not establish that RDMA, a DAX payload read or a GPU restore completed successfully.

### Methods

```{eval-rst}
.. autoclass:: maru_handler.MaruHandler
   :members:
   :no-undoc-members:
   :class-doc-from: init
```

---

## AllocHandle

With `cxl`, `alloc()` returns a writable memoryview into a mapped CXL page. The caller fills `buf`, then passes the handle to `store()` to register the key without an additional payload copy. Filling `buf` from an existing byte array or GPU tensor still copies bytes. Node allocations use service credit; remote node allocations expose worker staging and storing transfers those bytes with direct RDMA WRITE.

```python
# 1. Allocate a page
handle = handler.alloc(size=1024 * 1024)

# 2. Copy the payload into the mapped CXL page (cxl backend)
handle.buf[: len(data)] = data

# 3. Register the key (only metadata is sent)
handler.store(key="example-key", handle=handle)
```

| Property | Type | Description |
|----------|------|-------------|
| `buf` | `memoryview` | Writable view into the allocated CXL memory page |
| `size` | `int` | Requested allocation size in bytes |
| `region_id` | `int` | Region ID of the allocated page |
| `page_index` | `int` | Page index within the region |

```{eval-rst}
.. autoclass:: maru_handler.memory.AllocHandle
   :members:
   :no-undoc-members:
   :class-doc-from: init
```

---

## MemoryInfo

A `cxl` read result from `retrieve()`, with a memoryview pointing directly into an mmap'd CXL region. Obtaining the view adds no payload copy; converting the view to `bytes`, as below, does. A remote node read returns an owned result over a worker staging slot populated by RDMA READ.

`MemoryInfo` describes the `cxl` mapping. Keep the key and region valid through the last CPU read or GPU copy; the view object alone does not pin the registered key.

```python
result = handler.retrieve(key="example-key")
if result is not None:
    # result.view is a memoryview into CXL shared memory
    data = bytes(result.view)
    length = len(result.view)
```

| Property | Type | Description |
|----------|------|-------------|
| `view` | `memoryview` | Zero-copy view into the CXL memory region (read-only for cross-instance retrieves) |

```{eval-rst}
.. autoclass:: maru_handler.memory.MemoryInfo
   :members:
   :no-undoc-members:
   :class-doc-from: init
```
