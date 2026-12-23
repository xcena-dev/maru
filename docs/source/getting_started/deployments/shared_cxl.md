# Shared CXL

On one host, the `cxl` backend can map regions from an {ref}`allocator plugin <cxl-fd-setup>`. For the DAX setups below, engines on nodes attached to the same CXL memory map one shared pool through their local DAX devices. Start the services, check sharing with two Python processes, then run two vLLM engines that share KV.

| Setup | Required environment | Where the engines run |
|-------|----------------------|-----------------------|
| {ref}`Single node <quickstart-single-host>` | One x86 node with a CXL DEV_DAX device and two NVIDIA GPUs | Both on the same node |
| {ref}`Multiple nodes <quickstart-multi-host>` | Two x86 nodes connected to shared CXL memory through a CXL switch/fabric, each with an NVIDIA GPU | Engine 1 on Node A, engine 2 on Node B |

For DAX, complete {doc}`../bios_setup`. On each GPU node, install vLLM 0.16 to 0.33 for async loads before installing Maru. The connector does not run on vLLM 0.34 or later yet ([#199](https://github.com/xcena-dev/maru/issues/199)). See the {ref}`vLLM prerequisites <vllm-prerequisites>` and {doc}`../installation`. Activate the Maru environment in each terminal. Install one Resource Manager on the node that owns the shared CXL pool. In DAX mode, both clients reach that Resource Manager on port `9850` and MaruServer (`maru-server --backend cxl`) on port `5555`.

## 1. Start the services

Choose one setup below. Keep the services running for the Python check and the vLLM engines.

(cxl-fd-setup)=

### Allocator plugin on one host

Install an FD-aware Resource Manager (RM), MaruServer and MaruHandler. Run all three on one host in the same PID namespace. Start the RM with its {doc}`allocator plugin <../../design_doc/maru_resource_manager>`. Give MaruServer and the data workers access to the same Unix socket at the same absolute path.

**Use the RM's hostname for every worker.** Before checking whether a worker's PID has exited, the RM compares the hostname in the worker's client ID with its own. A container in a separate UTS namespace can report a different hostname even when it shares the PID namespace and socket. If the names differ and the worker crashes, the RM cannot automatically drop its holds. Freed regions can stay in the draining state and later allocations can fail with `ALLOC -ENOMEM`.

```bash
maru-server --backend cxl
```

Without `--rm-address`, MaruServer asks the RM at `127.0.0.1:9850` for its mode with `STATS`. It keeps TCP for DAX or an older RM that omits the mode. For FD regions it checks `unix:/var/lib/maru-resourced/rm.sock` and logs the switch. Omit `--dax-path`.

Both endpoints must belong to the same RM and report `FD`. If multiple RMs share the host or the RM uses another state directory, `--socket` path or TCP endpoint, pass `--rm-address unix:/absolute/path/to/rm.sock` for FD regions. An explicit address disables automatic selection, even `127.0.0.1:9850`.

Only connect to a trusted MaruServer. It advertises `cxl_fd` and the socket address for FD regions. Each data worker receives its own fd over that socket. Leave engine settings unchanged and continue to {ref}`the Python check <quickstart-clients>`.

| Symptom | What to check |
|---|---|
| `MaruServer handshake failed` or two failed handshake attempts | Check server reachability and the server version. The data worker stops before scanning DAX or requesting a region. |
| Startup rejects the address or device option | Remove explicit TCP and `--dax-path` options for FD regions. TCP cannot carry an fd. |
| Cannot reach `127.0.0.1:9850` | Check the RM listener. If it uses a different endpoint, specify the RM address directly. |
| `Invalid STATS reply from` an endpoint | Something other than a compatible RM answers there. Check which process owns the endpoint and that the RM and its clients come from compatible releases. |
| `ENOENT` at the default socket | Check the RM's `--state-dir` and `--socket`. Pass `--rm-address unix:/absolute/path/to/rm.sock` and make that path visible to every worker. |
| `EPROTOTYPE`, `ENOTSOCK` or `ELOOP` at the default socket | The path is not a stream socket, or its symbolic links form a loop. Check what created it and the RM's `--socket` path. |
| `EACCES` at the socket | Run as the RM user or add MaruServer and worker accounts to the group set by `--socket-group`. Check directory search permissions and restart the clients. |
| `ALLOC -EAGAIN` or `ALLOC -ENOMEM` | Retry after the allocator becomes available for `EAGAIN`. Check free capacity for `ENOMEM`. |
| `ALLOC -ETIMEDOUT` before MaruServer sends a complete `ALLOC` | The RM received no complete allocation request. Retry the allocation. |
| Any error ending in `(outcome unknown)`, including `ALLOC -ETIMEDOUT (outcome unknown)` or `STATS -EOPNOTSUPP (outcome unknown)` after reconnecting | The RM may have allocated the region. After a lost reply, MaruServer rechecks the RM mode before retrying `ALLOC` once with the same request ID and payload. If `MAP_HOLD` on the replayed handle returns `-ENOENT`, MaruServer discards that handle and tries once with a new request ID. Check the RM's live allocations with the command below. |
| Handler logs `Initial allocation failed: timeout` or `Region expansion refused: timeout` | With `alloc_replay`, the Handler already retried once with the same ID. Retry on the same Handler and running MaruServer to recover that grant. A new Handler, an older server or a server restart can lose that protection. Before starting a fresh request, wait for in-flight work to finish and check both MaruServer (`LIST_ALLOCATIONS`) and the RM's live allocations. A region may be visible at the RM first. |
| `MAP_HOLD -ENOENT` or `MAP_HOLD -EACCES` | Check that the server and worker use the same local RM. A region may have gone away, or the token may belong to another RM. |

For an RM running as a system service, check live allocations with `sudo maru-rm-ctl --state-dir <RM state dir> allocations`. Replace `<RM state dir>` with the service's state directory. The command uses the admin socket in that directory (default `/var/lib/maru-resourced/admin.sock`, mode `0600`). Only root or the user running the RM can access this socket.

After an RM restart, restart MaruServer and the workers and refill the cache. The RM cannot recover the plugin's previous fds. Keep **CXL switch deployments in DAX mode**. An fd cannot cross hosts even when both hosts can access the same memory.

(single-host)=
(quickstart-single-host)=

### Single node

For a local DAX pool, start the Resource Manager as a systemd service.

```bash
sudo systemctl start maru-resource-manager
```

Alternatively, with the service stopped, run it in a dedicated terminal:

```bash
sudo maru-resource-manager --host 127.0.0.1 --port 9850
```

Wait for `ready — listening on 127.0.0.1:9850` in the Resource Manager log. For the systemd service, use `journalctl -u maru-resource-manager`. Run the following command on the node running the Resource Manager. Confirm that the intended device shows `state=active` and has space for both engines' `maru_pool_size` allocations (4 GiB each here).

```bash
sudo maru-rm-ctl status
```

Start MaruServer in another terminal.

```bash
maru-server --backend cxl
```

Continue to {ref}`the GPU-free check <quickstart-clients>`.

(multi-host)=
(quickstart-multi-host)=

### Multiple nodes

This example runs both services and engine 1 on **Node A**, with engine 2 on **Node B**:

```mermaid
flowchart TB
    subgraph A["Node A · 192.0.2.10"]
        P["vLLM engine 1<br/>MaruHandler"]
        Services["MaruServer: 5555<br/>Resource Manager: 9850"]
        P -.-> Services
    end
    subgraph B["Node B"]
        C["vLLM engine 2<br/>MaruHandler"]
    end

    C -.-> Services
    P --- Switch["CXL switch / fabric"]
    C --- Switch
    Switch --- Memory[("Shared CXL memory")]
```

Dashed lines are TCP connections to the services on Node A. Solid lines show each node's direct access to the shared memory through its local DEV_DAX device and the CXL fabric.

Both nodes must have read/write access to the **same physical CXL memory at matching device offsets**. Install Maru with `./install.sh` on Node A and `./install.sh --no-rm` on Node B.

Replace `192.0.2.10` with Node A's reachable IP. Node B must be able to reach Node A on TCP ports `5555` and `9850`.

Run one Resource Manager for the shared pool on **Node A**. Only one process can lock its state directory. Stop the systemd service before starting the foreground Resource Manager in a dedicated terminal.

```bash
sudo systemctl stop maru-resource-manager
sudo maru-resource-manager --host 192.0.2.10 --port 9850
```

To run it as the systemd service instead, see the {ref}`multi-node configuration <installation-multi-node-config>`.

Wait for `ready — listening on 192.0.2.10:9850`. Run the following command on the node running the Resource Manager. Confirm that the intended device shows `state=active` and has space for both engines' `maru_pool_size` allocations (4 GiB each here).

```bash
sudo maru-rm-ctl status
```

Start MaruServer in another terminal on **Node A**.

```bash
maru-server --backend cxl --host 192.0.2.10 --port 5555 \
    --rm-address 192.0.2.10:9850 \
    --dax-path /dev/dax0.0
```

Replace `/dev/dax0.0` with the shared device's path on Node A. Local device names may differ on Node B; Maru resolves them by UUID. The advertised `--rm-address` must be reachable from Node B, so use Node A's IP here.

Continue to {ref}`the GPU-free check <quickstart-clients>`.

(quickstart-clients)=

## 2. Check without a GPU

A Python producer and consumer can check the shared pool through `MaruHandler` without a GPU or inference engine. Run this optional check while the services from step 1 are running. Set the MaruServer address in both client terminals. Use `tcp://127.0.0.1:5555` on a single node or `tcp://192.0.2.10:5555` on both nodes in the two-node setup.

```bash
export MARU_SERVER_URL=tcp://127.0.0.1:5555
```

With two nodes, run the producer on Node A and the consumer on Node B.

### Producer: write and store

Run this first and keep it running until the consumer finishes:

```python
import os

from maru import MaruConfig, MaruHandler
from maru_shm._cxl_flush import HAVE_CLFLUSH, flush_range

assert HAVE_CLFLUSH, "This CPU example requires x86 cache-flush support"

config = MaruConfig(
    server_url=os.environ["MARU_SERVER_URL"],
    instance_id="producer",
    pool_size=100 * 1024 * 1024,
)

with MaruHandler(config) as handler:
    data = b"A" * (1024 * 1024)
    handle = handler.alloc(size=len(data))
    handle.buf[:] = data
    flush_range(handle.buf)  # Make the CPU write visible before publishing.
    handler.store(key="quickstart-demo", handle=handle)

    print("Stored 1 MiB. Run the consumer.")
    input("Press Enter after the consumer finishes...")
```

### Consumer: retrieve and verify

Run this in the other client terminal:

```python
import os

from maru import MaruConfig, MaruHandler
from maru_shm._cxl_flush import HAVE_CLFLUSH, flush_range

assert HAVE_CLFLUSH, "This CPU example requires x86 cache-flush support"

config = MaruConfig(
    server_url=os.environ["MARU_SERVER_URL"],
    instance_id="consumer",
    pool_size=100 * 1024 * 1024,
)

with MaruHandler(config) as handler:
    result = handler.retrieve(key="quickstart-demo")
    assert result is not None, "Run the producer first"
    flush_range(result.view)  # Discard local cached copies before reading.
    assert bytes(result.view) == b"A" * (1024 * 1024)
    print("Success: read the producer's data from shared CXL memory")
```

The consumer should print `Success: read the producer's data from shared CXL memory`. The `flush_range` calls make CPU writes and reads visible across nodes and are used in both setups. They require Maru's x86 cache-flush extension; if the import fails, see {ref}`verifying the installation <installation-verify>`. See {doc}`../../design_doc/consistency_and_safety` for the write-back and invalidation pattern.

Press Enter in the producer terminal after the consumer exits, then continue to {ref}`the vLLM engines <quickstart-cxl-engines>`.

(quickstart-cxl-engines)=

## 3. Start two engines

Start two engines in separate terminals. Each engine maps `maru_pool_size` of the shared pool for the KV it stores. On a single node, run both engines alongside the services:

```bash
CUDA_VISIBLE_DEVICES=0 vllm serve Qwen/Qwen3-0.6B --port 8000 --kv-transfer-config '{
  "kv_connector": "MaruKVConnector",
  "kv_connector_module_path": "maru_vllm",
  "kv_role": "kv_both",
  "kv_load_failure_policy": "recompute",
  "kv_connector_extra_config": {
    "maru_server_url": "tcp://127.0.0.1:5555",
    "maru_pool_size": "4G",
    "maru_async_load": true,
    "maru_log_timing": true
  }
}'
```

```bash
CUDA_VISIBLE_DEVICES=1 vllm serve Qwen/Qwen3-0.6B --port 8001 --kv-transfer-config '{
  "kv_connector": "MaruKVConnector",
  "kv_connector_module_path": "maru_vllm",
  "kv_role": "kv_both",
  "kv_load_failure_policy": "recompute",
  "kv_connector_extra_config": {
    "maru_server_url": "tcp://127.0.0.1:5555",
    "maru_pool_size": "4G",
    "maru_async_load": true,
    "maru_log_timing": true
  }
}'
```

With two nodes, run engine 1 on Node A and engine 2 on Node B. On nodes with one GPU each, set `CUDA_VISIBLE_DEVICES=0` on both. Point both engines at `"maru_server_url": "tcp://192.0.2.10:5555"` and keep port `8001` for engine 2.

With `kv_load_failure_policy` set to `recompute`, vLLM computes a request again when its load fails; vLLM's default, `fail`, ends the request with an error. `maru_log_timing` makes the worker write a line when an async load finishes, which step 4 checks.

### When the pool is full

Each engine takes `maru_pool_size` of CXL memory at startup and another allocation of that size when it fills. When the device has no space left, the connector logs `Maru store failed: <key>` and does not store the chunk. Keys already in the pool stay readable. The `cxl` backend does not evict keys, and KV stays in the pool after the engine that stored it exits.

To empty the pool, stop every engine, restart MaruServer, then start the engines. Restarting only MaruServer loses the keys but does not free the memory: the Resource Manager keeps a region out of use while an engine maps it.

(quickstart-cxl-verify)=

## 4. Verify sharing

Save this client as `send.py`. It sends the same prompt to each engine.

```python
import json
import sys
import urllib.request

prompt = " ".join(
    f"Line {i}: Maru shares KV cache between engines." for i in range(200)
)
body = {
    "model": "Qwen/Qwen3-0.6B",
    "prompt": prompt,
    "max_tokens": 16,
    "temperature": 0,
}
request = urllib.request.Request(
    f"{sys.argv[1]}/v1/completions",
    data=json.dumps(body).encode(),
    headers={"Content-Type": "application/json"},
)
with urllib.request.urlopen(request) as response:
    print(json.load(response)["choices"][0]["text"])
```

From the client node, check that both engines are ready. For the two-node setup, replace each loopback address with the IP address of the node running that engine.

```bash
engine_a=http://127.0.0.1:8000
engine_b=http://127.0.0.1:8001
curl -fsS "$engine_a/health" && curl -fsS "$engine_b/health"
```

Once both health checks succeed, send the same prompt to each engine. Keep engine B idle between samples so the counter changes belong to this request.

```bash
metrics() {
    curl -fsS "$engine_b/metrics" | grep -E '^vllm:(external_prefix_cache_hits_total|prompt_tokens_by_source_total[{][^}]*source="external_kv_transfer")'
}
python3 send.py "$engine_a"
metrics
python3 send.py "$engine_b"
metrics
```

A rise in `vllm:external_prefix_cache_hits_total` counts tokens matched by the lookup. Check that `vllm:prompt_tokens_by_source_total{source="external_kv_transfer"}` also increases. Then check engine B's log for a `REQ-TRACE recv_reported` line with `success=1`, which the worker writes when the load has finished. If the hit counter stays at zero, check the Resource Manager pool's state and free capacity first.

## 5. Stop

Press Ctrl+C in the engine terminals, then stop MaruServer, then the Resource Manager if you started it for this example. Use Ctrl+C for foreground processes, or `sudo systemctl stop maru-resource-manager` for the systemd service.

## Next steps

- {doc}`../examples/vllm/index` — More vLLM serving examples
- {doc}`../examples/dynamo/index` — Run Dynamo with Maru-backed vLLM workers
- {doc}`../examples/lmcache/index` — Use Maru as a shared KV cache backend for LMCache
- {doc}`../../design_doc/architecture_overview` — System architecture and component interactions
- {doc}`../../api_reference/api` — Python API
- {doc}`../../api_reference/config` — Configuration options
