# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""RpcServer - ZeroMQ-based RPC server for MaruServer."""

import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from queue import SimpleQueue
from typing import TYPE_CHECKING

import zmq

from maru_common import MessageHeader, MessageType, Serializer

from .rpc_handler_mixin import RpcHandlerMixin

if TYPE_CHECKING:
    from .server import MaruServer

logger = logging.getLogger(__name__)

_MAX_PENDING_ALLOCS = 128


class RpcServer(RpcHandlerMixin):
    """
    ZeroMQ-based RPC server for MaruServer.

    Handles incoming requests and dispatches them to the appropriate
    MaruServer methods. Uses binary protocol (MessagePack).
    """

    def __init__(self, server: "MaruServer", host: str = "127.0.0.1", port: int = 5555):
        self._server = server
        self._host = host
        self._port = port
        self._loop_thread: threading.Thread | None = None
        self._bound = False
        self._stop_requested = False
        self._stopped_event = threading.Event()
        self._serializer = Serializer()

    @property
    def address(self) -> str:
        """Return the server address."""
        return f"tcp://{self._host}:{self._port}"

    @property
    def _running(self) -> bool:
        return self._bound and not self._stop_requested

    def start(self) -> None:
        """Start the RPC server."""
        self._stop_requested = False
        self._stopped_event.clear()
        self._loop_thread = threading.current_thread()
        try:
            with zmq.Context() as context, context.socket(zmq.ROUTER) as socket:
                socket.setsockopt(zmq.LINGER, 0)
                socket.bind(self.address)
                self._get_handlers()
                self._bound = True
                if not self._running:
                    return
                logger.info("RPC Server started on %s", self.address)
                self._serve(socket)
        finally:
            self._bound = False
            self._loop_thread = None
            self._stopped_event.set()

    def _serve(self, socket: zmq.Socket) -> None:
        pending = 0
        completed = SimpleQueue()
        worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="maru-alloc")
        try:
            while self._running:
                header = None
                route = []
                try:
                    if not completed.empty():
                        job, route, header = completed.get()
                        pending -= 1
                        response = self._alloc_reply(job)
                    else:
                        if not socket.poll(5 if pending else 100):
                            continue
                        *route, raw = socket.recv_multipart()
                        header, request = self._serializer.decode_request(raw)
                        if header.msg_type == MessageType.REQUEST_ALLOC:
                            try:
                                if pending >= _MAX_PENDING_ALLOCS:
                                    raise ValueError("Allocation queue full")
                                job = self._submit_alloc(request, worker)
                            except ValueError as exc:
                                response = {"success": False, "error": str(exc)}
                            else:
                                pending += 1
                                job.add_done_callback(
                                    lambda done, r=route, h=header: completed.put(
                                        (done, r, h)
                                    )
                                )
                                continue
                        else:
                            response = self._handle_message(header.msg_type, request)
                    data = self._serializer.encode_response(header, response)
                    socket.send_multipart([*route, data])
                except zmq.ZMQError as exc:
                    if exc.errno != zmq.EAGAIN and self._running:
                        logger.error("ZMQ error: %s", exc)
                except Exception:
                    logger.error("Error handling message", exc_info=True)
                    if route:
                        try:
                            data = self._serializer.encode_response(
                                header or MessageHeader(msg_type=0),
                                {"error": "internal server error"},
                            )
                            socket.send_multipart([*route, data])
                        except Exception:
                            logger.debug("Failed to send error response", exc_info=True)
        finally:
            worker.shutdown(wait=True, cancel_futures=True)

    def stop(self) -> None:
        """Stop accepting requests and wait for the active allocation to finish."""
        self._stop_requested = True
        if self._loop_thread not in (None, threading.current_thread()):
            self._stopped_event.wait()
