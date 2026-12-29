# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""A worker process for tests: one MaruHandler on maru_node, driven by JSON lines
on stdin (bytes as hex).

    python ms_worker_agent.py <socket> <engine_id> <namespace> <chunk_bytes>
"""

import json
import logging
import os
import sys
import traceback


def main() -> int:
    socket_path, engine, namespace, chunk = sys.argv[1:5]
    logging.basicConfig(level=logging.INFO, stream=sys.stderr)

    import maru_handler
    from maru_common.config import MaruConfig
    from maru_handler import MaruHandler

    if os.environ.get("AGENT_CXL_PATHS"):
        _map_cxl_from(json.loads(os.environ["AGENT_CXL_PATHS"]))

    handler = MaruHandler(
        MaruConfig(
            maru_node=socket_path,
            engine_id=engine,
            cache_namespace=namespace,
            chunk_size_bytes=int(chunk),
            pool_size=int(chunk),
            pin_pools=False,
            timeout_ms=int(os.environ.get("AGENT_TIMEOUT_MS", "500")),
            store_timeout_s=float(os.environ.get("AGENT_STORE_TIMEOUT_S", "10")),
            auto_connect=False,
        )
    )
    client = handler._cpu
    if os.environ.get("AGENT_READ_ONLY") == "1":
        client._refill_once = lambda: False  # a rank that never stores
    reads = {}
    held = {}
    exports = {}
    for line in sys.stdin:
        command = json.loads(line)
        op = command.pop("op")
        try:
            if op == "connect":
                handler.connect()
                result = {
                    "incarnation": client.identity.incarnation,
                    "pid": os.getpid(),
                    "node_epoch": client.node_epoch,
                    "module": maru_handler.__file__,
                }
            elif op == "store":
                value = bytes.fromhex(command["value"])
                handle = handler.alloc(len(value))
                handle.buf[: len(value)] = value
                result = handler.store(command["key"], handle)
            elif op == "store_many":
                keys, handles = [], []
                for key, value in command["items"]:
                    value = bytes.fromhex(value)
                    try:
                        handle = handler.alloc(len(value))
                    except ValueError:
                        break
                    handle.buf[: len(value)] = value
                    keys.append(key)
                    handles.append(handle)
                result = [len(keys), handler.batch_store(keys, handles)]
            elif op == "retrieve":
                read = handler.retrieve(command["key"])
                if read is None:
                    result = None
                else:
                    if command.get("hold", True):
                        reads[command["key"]] = read
                        result = bytes(read.view).hex()
                    else:
                        result = bytes(read.view).hex()
                        handler.release_retrieved([read])
            elif op == "hold_export":
                lease = handler.retrieve(command["key"])
                exports[command["key"]] = lease.view
                lease.release()
                result = bytes(exports[command["key"]]).hex()
            elif op == "drop_export":
                exports.pop(command["key"])
                result = True
            elif op == "held":
                result = bytes(reads[command["key"]].view).hex()
            elif op == "release":
                handler.release_retrieved([reads.pop(command["key"])])
                result = True
            elif op == "alloc_hold":
                handle = handler.alloc(command["size"])
                handle.buf[: command["size"]] = b"\xab" * command["size"]
                held[command["name"]] = handle
                result = True
            elif op == "free_held":
                handler.free(held.pop(command["name"]))
                result = True
            elif op == "store_held":
                result = handler.store(command["key"], held.pop(command["name"]))
            elif op == "exists":
                result = handler.batch_exists(command["keys"])
            elif op == "state":
                result = {
                    "node_epoch": client.node_epoch,
                    "session_node_epoch": client.server_conn.session_node_epoch
                    if client.server_conn
                    else None,
                    "storage_connected": client.storage_connected,
                    "unused_credit": client.credits.unused_bytes,
                    "report_seq": client._report_seq,
                    "generation": client._ssd.desc.pool_generation
                    if client._ssd
                    else None,
                    "staging": client._ssd.desc.staging_id if client._ssd else None,
                    "pools": client.pools.pool_ids(),
                    "stats": dict(client.stats),
                    "off": None if client.off is None else str(client.off),
                    "server_epoch": client.server_conn.server_epoch
                    if client.server_conn
                    else None,
                }
            elif op == "wait_credit":
                import time

                deadline = time.monotonic() + command.get("wait_s", 10)
                while client.credits.unused_bytes < command["bytes"]:
                    if time.monotonic() > deadline:
                        raise TimeoutError("no credit")
                    time.sleep(0.01)
                result = client.credits.unused_bytes
            elif op == "ssd_fork":
                result = _fork_check(handler)
            elif op == "ssd_fork_window":
                result = _fork_window(handler, client, command["where"])
            elif op == "ssd_fork_survivor":
                result = _fork_survivor(handler, command["directory"])
            elif op == "ssd_reconnect":
                old = client._ssd
                old.conn._fail("test connection loss")
                result = old.desc.staging_id
            elif op == "ssd_pin":
                from maru_common.storage_types import Key

                result = bool(
                    client.server_conn.lookup_and_pin([Key(namespace, command["key"])])[
                        0
                    ][0].pin_id
                )
            elif op == "ssd_stop":
                ssd = client._ssd
                client.stop()
                handler.release_retrieved(list(reads.values()))
                for handle in held.values():
                    handler.free(handle)
                result = [
                    len(ssd._writing),
                    sum(len(f.consumers) for f in ssd._flights),
                    ssd.unmapped.is_set(),
                ]
            elif op == "close":
                handler.release_retrieved(list(reads.values()))
                reads.clear()
                handler.close()
                result = True
            elif op == "close_holding":
                handler.close()  # reads stay held
                result = True
            elif op == "exit":
                print(json.dumps({"ok": True, "result": True}), flush=True)
                return 0
            else:
                raise ValueError(f"unknown op {op}")
            answer = {"ok": True, "result": result}
        except Exception as e:
            traceback.print_exc()
            answer = {"ok": False, "error": f"{type(e).__name__}: {e}"}
        print(json.dumps(answer), flush=True)
    return 0


def _fork_check(handler, released=None):
    child = os.fork()
    if child == 0:
        try:
            from maru_common.storage_types import StorageUnavailableError

            assert released is None or released.is_set()
            with open("/proc/self/maps") as maps:
                assert "maru-staging-" not in maps.read()
            for name in os.listdir("/proc/self/fd"):
                try:
                    target = os.readlink("/proc/self/fd/" + name)
                except FileNotFoundError:
                    continue
                assert "maru-staging-" not in target
            try:
                handler.batch_retrieve(["fork"])
            except StorageUnavailableError:
                os._exit(0)
        except BaseException:
            traceback.print_exc()
        os._exit(1)
    return os.waitpid(child, 0)[1] == 0


def _fork_window(handler, client, where):
    import threading
    from unittest.mock import patch

    from maru_handler.client import storage_conn
    from maru_handler.storage import staging

    entered, release = threading.Event(), threading.Event()
    module, name = (
        (storage_conn, "recv_frame_payload")
        if where == "recv"
        else (staging._libc, "madvise")
    )
    original = getattr(module, name)

    def pause(*args, **kwargs):
        if threading.current_thread().name == "maru-storage-keeper":
            entered.set()
            assert release.wait(5)
        return original(*args, **kwargs)

    with patch.object(module, name, pause):
        client._ssd.conn._fail("reconnect for fork")
        assert entered.wait(8)
        if where == "recv":
            try:
                return _fork_check(handler)
            finally:
                release.set()
        timer = threading.Timer(0.1, release.set)
        timer.start()
        try:
            return _fork_check(handler, release)
        finally:
            release.set()
            timer.join()


def _fork_survivor(handler, directory):
    import time
    from dataclasses import replace
    from pathlib import Path

    from maru_handler import MaruHandler

    path = Path(directory)
    pid = os.fork()
    if pid:
        return pid
    try:
        limit = time.monotonic() + 15
        while not (path / "parent-ended").exists():
            assert time.monotonic() < limit
            time.sleep(0.01)
        fresh = MaruHandler(replace(handler._config, engine_id="fork-child"))
        fresh.connect(wait=False)
        assert fresh.wait_connected(10)
        read = fresh.retrieve("fork-key")
        value = bytes(read.view).hex()
        fresh.release_retrieved([read])
        fresh.close()
    except BaseException:
        value = traceback.format_exc()
    (path / "child-result.tmp").write_text(value)
    (path / "child-result.tmp").rename(path / "child-result")
    os._exit(0)


def _map_cxl_from(paths: dict[str, str]) -> None:
    """Map each CXL region from the file standing in for its device, by
    region id, instead of holding it in an RM."""
    import mmap

    from maru_handler.client import pool_maps
    from maru_handler.storage.cpu import CpuPool

    def stand_in(info, dax, who):
        path = paths.get(str(dax.handle.region_id))
        if path is None:
            raise OSError(f"no stand-in for region {dax.handle.region_id}")
        fd = os.open(path, os.O_RDWR)
        try:
            mapping = mmap.mmap(
                fd,
                info.capacity,
                flags=mmap.MAP_SHARED,
                prot=mmap.PROT_READ | mmap.PROT_WRITE,
            )
        finally:
            os.close(fd)
        return CpuPool(
            info.pool_id,
            info.capacity,
            info.page_size,
            medium="cxl",
            mapping=mapping,
            shared=True,
        )

    pool_maps.CxlRegionMapping = stand_in


if __name__ == "__main__":
    sys.exit(main())
