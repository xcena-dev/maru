# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Address selection without any connection to a host RM."""

import errno
import shutil
import socket
import struct
import threading
from contextlib import closing, contextmanager
from functools import partial
from pathlib import Path
from unittest.mock import Mock, call, patch

import pytest

from maru_server import MaruServer
from maru_shm import DEFAULT_ADDRESS, AccessType
from maru_shm import client as shm
from maru_shm.client import MaruShmClient as RealShmClient
from maru_shm.ipc import (
    HEADER_SIZE,
    ErrorResp,
    MsgHeader,
    MsgType,
    NodeClaimResp,
    StatsResp,
)
from maru_shm.types import MaruPoolInfo
from maru_shm.uds_helpers import read_full
from maru_storage_service.cli import config_to_dict
from maru_storage_service.config import parse_node_config
from maru_storage_service.drivers import cxl
from tests.unit.ms_node_helpers import FakeRm, short_tmpdir


@pytest.mark.parametrize("mode", [AccessType.LOCAL, None])
def test_dax_and_legacy_keep_the_tcp_connection(mode, refused_address, tmp_path):
    with (
        patch.object(shm, "MaruShmClient") as factory,
        patch.object(shm.logger, "info") as log,
    ):
        tcp = factory.return_value
        tcp.allocation_mode.return_value = mode
        selected = shm.select_local_rm(refused_address, str(tmp_path / "unused"))
        assert selected == (refused_address, tcp)
        factory.assert_called_once_with(address=refused_address)
        tcp.allocation_mode.assert_called_once_with()
        tcp.close.assert_not_called()
        log.assert_not_called()


def test_fd_switches_once_and_logs_both_addresses(refused_address, tmp_path):
    path = str(tmp_path / "rm.sock")
    address = f"unix:{path}"
    tcp, unix = Mock(), Mock()
    tcp.allocation_mode.return_value = unix.allocation_mode.return_value = AccessType.FD
    with (
        patch.object(shm, "MaruShmClient", side_effect=[tcp, unix]) as factory,
        patch.object(shm.logger, "info") as log,
    ):
        assert shm.select_local_rm(refused_address, path) == (address, unix)
        assert factory.call_args_list == [
            call(address=refused_address),
            call(address=address, fd_required=True),
        ]
        tcp.close.assert_called_once_with()
        unix.allocation_mode.assert_called_once_with()
        log.assert_called_once()
        message, *args = log.call_args.args
        line = message % tuple(args)
        assert refused_address in line and address in line and "allocator" in line


@pytest.mark.parametrize("code", [errno.ENOENT, errno.EACCES])
def test_fd_socket_error_stops_node_with_remedy(code, tmp_path, refused_address):
    path = str(tmp_path / "rm.sock")
    tcp, unix = Mock(), Mock()
    tcp.allocation_mode.return_value = AccessType.FD
    unix.allocation_mode.side_effect = ConnectionError(code, "connect failed")
    select = partial(shm.select_local_rm, refused_address, path)
    with (
        patch.object(shm, "select_local_rm", select),
        patch.object(shm, "MaruShmClient", side_effect=[tcp, unix]),
        closing(_tier()) as tier,
        pytest.raises(cxl.CxlTierError) as caught,
    ):
        tier.claim(retry_s=0)
    for text in (
        path,
        errno.errorcode[code],
        "group",
        "--rm-address unix:",
        "local_cxl.rm",
        "--state-dir",
        "--socket",
    ):
        assert text in str(caught.value)
    unix.node_claim.assert_not_called()


def test_fd_socket_must_also_report_fd(refused_address, tmp_path):
    tcp, unix = Mock(), Mock()
    tcp.allocation_mode.return_value = AccessType.FD
    unix.allocation_mode.return_value = AccessType.LOCAL
    with (
        patch.object(shm, "MaruShmClient", side_effect=[tcp, unix]),
        pytest.raises(RuntimeError, match="FD mode"),
    ):
        shm.select_local_rm(refused_address, str(tmp_path / "rm.sock"))
    unix.close.assert_called_once_with()


def test_tcp_failure_preserves_server_error_and_node_retry():
    down = ConnectionError(errno.ECONNREFUSED, "RM unavailable")
    tcp = Mock(wraps=FakeRm(), close=Mock())
    tcp.allocation_mode = Mock(side_effect=[down, down, AccessType.LOCAL])
    with patch.object(shm, "MaruShmClient", return_value=tcp) as factory:
        with pytest.raises(ConnectionError) as caught:
            MaruServer()
        assert caught.value.__cause__ is down
        with closing(_tier()) as tier:
            tier.claim(retry_s=0)
            assert tier.tier.rm == DEFAULT_ADDRESS
            tcp.node_claim.assert_called_once()
    assert factory.call_args_list == [call(address=DEFAULT_ADDRESS)] * 3


def test_node_retries_a_lost_unix_stats_reply_at_the_default_addresses():
    tcp, busy = Mock(), Mock()
    ready = Mock(wraps=FakeRm(), close=Mock())
    tcp.allocation_mode.return_value = AccessType.FD
    busy.allocation_mode.side_effect = TimeoutError("lost STATS reply")
    ready.allocation_mode = Mock(return_value=AccessType.FD)
    with (
        patch.object(
            shm, "MaruShmClient", side_effect=[tcp, busy, tcp, ready]
        ) as factory,
        closing(_tier()) as tier,
    ):
        tier.claim(retry_s=0)
        address = "unix:/var/lib/maru-resourced/rm.sock"
        assert (
            factory.call_args_list
            == [
                call(address="127.0.0.1:9850"),
                call(address=address, fd_required=True),
            ]
            * 2
        )
        assert tier.pools[0].rm_address == address
        ready.node_claim.assert_called_once()
        busy.node_claim.assert_not_called()


@pytest.mark.parametrize(
    "header", [{"magic": 0}, {"version": 0}, pytest.param({}, id="empty-payload")]
)
def test_node_stops_on_invalid_unix_stats(header, tmp_path, refused_address):
    path = str(tmp_path / "rm.sock")
    select = partial(shm.select_local_rm, refused_address, path)
    tcp = Mock()
    tcp.allocation_mode.return_value = AccessType.FD
    unix = RealShmClient(address=f"unix:{path}", fd_required=True)
    sock, peer = socket.socketpair()
    with (
        sock,
        peer,
        patch.object(shm, "select_local_rm", select),
        patch.object(shm, "_connect_unix", return_value=sock),
        patch.object(
            shm, "MaruShmClient", side_effect=[tcp, unix, AssertionError("retried")]
        ),
        closing(_tier()) as tier,
    ):
        peer.sendall(MsgHeader(msg_type=MsgType.STATS_RESP, **header).pack())
        with pytest.raises(cxl.CxlTierError, match="Invalid STATS") as caught:
            tier.claim(retry_s=0)
        assert path in str(caught.value)
        assert sock.fileno() == -1


class _StopAtRetry(threading.Event):
    """Ends claim() where it would wait to retry: set means it retried."""

    def wait(self, timeout=None):
        self.set()
        return True


def _reply(payload=b"", **header):
    fields = {"msg_type": MsgType.STATS_RESP, "payload_len": len(payload), **header}
    return MsgHeader(**fields).pack() + payload


_FD_REPLY = _reply(StatsResp(access_type=AccessType.FD).pack())


@contextmanager
def _endpoint(reply, path=None, *, fd_offset=None):
    """Reply with bytes or the result of a callable. None leaves the peer waiting."""
    family = socket.AF_INET if path is None else socket.AF_UNIX
    with socket.socket(family, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0) if path is None else path)
        listener.listen()

        def serve():
            while True:
                try:
                    conn, _ = listener.accept()
                except OSError:
                    return
                with conn:
                    request = MsgHeader.unpack(read_full(conn, HEADER_SIZE))
                    payload = read_full(conn, request.payload_len)
                    if reply is None:
                        conn.recv(1)
                    elif callable(reply):
                        conn.sendall(reply(request.msg_type, payload))
                    elif fd_offset is not None:
                        conn.sendall(reply[:fd_offset])
                        socket.send_fds(conn, [reply[fd_offset:]], [conn.fileno()])
                    else:
                        conn.sendall(reply)

        thread = threading.Thread(target=serve)
        thread.start()
        try:
            if path is None:
                yield f"127.0.0.1:{listener.getsockname()[1]}"
            else:
                yield f"unix:{path}"
        finally:
            listener.shutdown(socket.SHUT_RDWR)
            thread.join()


@pytest.fixture
def socket_path():
    root = short_tmpdir()
    yield f"{root}/rm.sock"
    shutil.rmtree(root)


@contextmanager
def _discovery(tcp, path):
    """Automatic selection with real clients of these endpoints."""
    select = partial(shm.select_local_rm, tcp, path)
    with (
        patch.object(shm, "MaruShmClient", RealShmClient),
        patch.object(shm, "select_local_rm", select),
    ):
        yield


def _claim_retries(tcp, path):
    """Whether claim() retries. An error that stops the node is raised."""
    with _discovery(tcp, path):
        return _node_claim_retries()


@pytest.mark.parametrize(
    "reply",
    [
        pytest.param(_reply(magic=0), id="magic"),
        pytest.param(_reply(version=0), id="version"),
        pytest.param(_reply(), id="empty-payload"),
        pytest.param(_reply(struct.pack("<I", 1)), id="missing-pool"),
        pytest.param(_reply(struct.pack("<II", 0, 9)), id="unknown-mode"),
    ],
)
def test_invalid_tcp_stats_stops_node_and_server(reply, socket_path):
    with _endpoint(reply) as tcp:
        with pytest.raises(cxl.CxlTierError, match="Invalid STATS") as caught:
            assert not _claim_retries(tcp, socket_path), "retried an incompatible RM"
        assert tcp in str(caught.value)
        with (
            _discovery(tcp, socket_path),
            pytest.raises(RuntimeError, match=f"Invalid STATS reply from {tcp}"),
        ):
            MaruServer()


def test_legacy_tcp_stats_without_a_mode_keeps_tcp(socket_path):
    legacy = StatsResp(pools=[MaruPoolInfo(dax_path="/dev/dax9.0")]).pack()
    with _endpoint(_reply(legacy)) as tcp, _discovery(tcp, socket_path):
        address, client = shm.select_local_rm()
        client.close()
        assert address == tcp


@pytest.fixture(params=["EPROTOTYPE", "ENOTSOCK", "ELOOP"])
def unusable_socket(request, socket_path):
    reason = request.param
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as datagram:
        if reason == "EPROTOTYPE":
            datagram.bind(socket_path)
        elif reason == "ENOTSOCK":
            Path(socket_path).touch()
        else:
            Path(socket_path).symlink_to(socket_path)
        yield reason


def test_node_stops_on_an_unusable_socket_path(unusable_socket, socket_path):
    with (
        _endpoint(_FD_REPLY) as tcp,
        pytest.raises(cxl.CxlTierError, match=unusable_socket) as caught,
    ):
        assert not _claim_retries(tcp, socket_path), "retried a wrong path"
    assert f"STATS on unix:{socket_path}" in str(caught.value)


def test_node_retries_the_socket_a_stopped_rm_left(socket_path):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stopped:
        stopped.bind(socket_path)
    with _endpoint(_FD_REPLY) as tcp:
        assert _claim_retries(tcp, socket_path)


_RETRIED = [
    errno.ECONNREFUSED,
    errno.ECONNRESET,
    errno.ECONNABORTED,
    errno.EPIPE,
    errno.ENOTCONN,
    errno.EAGAIN,
    errno.ETIMEDOUT,
]
_STOPPED = [
    errno.EACCES,
    errno.EPERM,
    errno.ENOENT,
    errno.ENOTDIR,
    errno.ENAMETOOLONG,
    errno.ENETUNREACH,
    errno.EMFILE,
]


@pytest.mark.parametrize("step", ["tcp", "unix"])
@pytest.mark.parametrize("code", _RETRIED + _STOPPED, ids=errno.errorcode.get)
def test_only_listed_connect_errors_are_retried(step, code, socket_path, monkeypatch):
    connect = socket.socket.connect
    family = socket.AF_UNIX if step == "unix" else socket.AF_INET

    def fail(sock, address):
        if sock.family == family:
            raise OSError(code, "connect failed")
        connect(sock, address)

    monkeypatch.setattr(socket.socket, "connect", fail)
    with _endpoint(_FD_REPLY) as tcp:
        address = f"unix:{socket_path}" if step == "unix" else tcp
        if code in _RETRIED:
            assert _claim_retries(tcp, socket_path)
            return
        with pytest.raises(cxl.CxlTierError, match=errno.errorcode[code]) as caught:
            assert not _claim_retries(tcp, socket_path), "retried a permanent error"
        assert f"STATS on {address}" in str(caught.value)


@pytest.mark.parametrize("step", ["tcp", "unix"])
@pytest.mark.parametrize(
    "reply",
    [
        pytest.param(None, id="timeout"),
        pytest.param(b"", id="closed"),
        pytest.param(_FD_REPLY[:5], id="partial-header"),
        pytest.param(_FD_REPLY[:-1], id="partial-payload"),
    ],
)
def test_node_retries_a_lost_stats_reply(step, reply, socket_path, monkeypatch):
    monkeypatch.setattr(shm, "RM_RPC_TIMEOUT_S", 0.05 if reply is None else 10)
    first = _FD_REPLY if step == "unix" else reply
    with _endpoint(first) as tcp, _endpoint(reply, socket_path):
        assert _claim_retries(tcp, socket_path)


@pytest.mark.parametrize("step", ["tcp", "unix"])
def test_a_refused_query_names_the_endpoint(step, socket_path):
    error = ErrorResp(status=-errno.EINVAL).pack()
    refusal = _reply(error, msg_type=MsgType.ERROR_RESP)
    first = _FD_REPLY if step == "unix" else refusal
    with _endpoint(first) as tcp, _endpoint(refusal, socket_path) as unix:
        with pytest.raises(cxl.CxlTierError) as caught:
            _claim_retries(tcp, socket_path)
        address = unix if step == "unix" else tcp
        assert str(caught.value) == f"RM {address}: STATS -EINVAL"


@pytest.mark.parametrize("step", ["tcp", "unix"])
def test_a_retried_query_logs_the_endpoint_and_stats(step, socket_path):
    first = _FD_REPLY if step == "unix" else b""
    with (
        _endpoint(first) as tcp,
        _endpoint(b"", socket_path) as unix,
        patch.object(cxl.logger, "warning") as log,
    ):
        assert _claim_retries(tcp, socket_path)
        address = unix if step == "unix" else tcp
    message, *args = log.call_args.args
    line = message % tuple(args)
    assert f"RM {address} not answering STATS" in line
    assert "retrying" in line and "NODE_CLAIM" not in line


def test_node_claim_failure_names_the_selected_endpoint(refused_address):
    rm = FakeRm()
    rm.unreachable = 1
    with (
        patch.object(
            shm,
            "select_local_rm",
            return_value=(refused_address, Mock(wraps=rm, close=Mock())),
        ) as select,
        patch.object(cxl.logger, "warning") as log,
        closing(_tier()) as tier,
    ):
        tier.claim(retry_s=0)
        select.assert_called_once_with()
    message, *args = log.call_args.args
    assert f"RM {refused_address} not answering NODE_CLAIM" in message % tuple(args)


def _node_claim_retries(**options):
    stopped = _StopAtRetry()
    with closing(_tier(**options)) as tier:
        tier.claim(stopped)
    return stopped.is_set()


def test_node_claim_stops_on_an_unusable_socket_path(unusable_socket, socket_path):
    address = f"unix:{socket_path}"
    with pytest.raises(cxl.CxlTierError, match=unusable_socket) as caught:
        assert not _node_claim_retries(rm=address)
    assert address in str(caught.value)


def test_node_claim_retries_a_missing_or_stopped_socket(socket_path, refused_address):
    address = f"unix:{socket_path}"
    assert _node_claim_retries(rm=address)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stopped:
        stopped.bind(socket_path)
    assert _node_claim_retries(rm=address)
    assert _node_claim_retries(rm=refused_address)


@pytest.mark.parametrize("missing", [True, False])
def test_node_claim_after_selection_uses_the_selected_socket(missing, socket_path):
    address = f"unix:{socket_path}"
    with patch.object(
        shm, "select_local_rm", return_value=(address, RealShmClient(address))
    ) as select:
        if missing:
            assert _node_claim_retries()
        else:
            Path(socket_path).touch()
            with pytest.raises(cxl.CxlTierError, match="ENOTSOCK") as caught:
                assert not _node_claim_retries()
            assert address in str(caught.value)
        select.assert_called_once_with()


@pytest.mark.parametrize("code", _RETRIED + _STOPPED, ids=errno.errorcode.get)
def test_node_claim_tcp_connect_errors(code, refused_address, monkeypatch):
    def fail(sock, address):
        raise OSError(code, "connect failed")

    monkeypatch.setattr(socket.socket, "connect", fail)
    if code in _RETRIED:
        assert _node_claim_retries(rm=refused_address)
    else:
        with pytest.raises(cxl.CxlTierError, match=errno.errorcode[code]) as caught:
            assert not _node_claim_retries(rm=refused_address)
        assert refused_address in str(caught.value)


@pytest.mark.parametrize(
    "error",
    [OSError("unknown failure"), socket.gaierror(socket.EAI_NONAME, "unknown host")],
)
def test_node_claim_keeps_the_tcp_connect_cause(error, refused_address):
    with (
        patch.object(socket.socket, "connect", side_effect=error),
        pytest.raises(cxl.CxlTierError) as caught,
    ):
        assert not _node_claim_retries(rm=refused_address)
    assert refused_address in str(caught.value)
    assert str(error) in str(caught.value)


def test_node_claim_retries_a_timeout_without_errno(refused_address):
    with patch.object(socket.socket, "connect", side_effect=TimeoutError("timeout")):
        assert _node_claim_retries(rm=refused_address)


def _claim_reply(payload=b"", **header):
    return _reply(payload, msg_type=MsgType.NODE_CLAIM_RESP, **header)


@pytest.mark.parametrize(
    "reply, reason",
    [
        (_claim_reply(magic=0), "magic=0x00000000"),
        (_claim_reply(version=0), "version=0"),
        (_claim_reply(), "NodeClaimResp too short"),
        (_claim_reply(NodeClaimResp(rm_domain="rm").pack()[:-1]), "truncated"),
        (_reply(NodeClaimResp(status=-errno.EAGAIN).pack()), "response type"),
        (_reply(msg_type=MsgType.ERROR_RESP), "ErrorResp too short"),
    ],
    ids=["magic", "version", "empty", "truncated", "wrong-type", "short-error"],
)
def test_node_claim_stops_on_invalid_tcp_reply(reply, reason):
    with (
        _endpoint(reply) as address,
        patch.object(
            RealShmClient,
            "_exchange",
            autospec=True,
            side_effect=RealShmClient._exchange,
        ) as exchange,
        pytest.raises(cxl.CxlTierError, match=reason) as caught,
    ):
        assert not _node_claim_retries(rm=address)
    assert address in str(caught.value)
    assert exchange.call_count == 1


def test_node_claim_with_dax_path_stops_on_invalid_default_tcp_reply(monkeypatch):
    with _endpoint(_claim_reply(version=0)) as address:
        monkeypatch.setattr(cxl, "DEFAULT_RM", address)
        with pytest.raises(cxl.CxlTierError, match="version=0") as caught:
            assert not _node_claim_retries(dax_path="/dev/dax9.0")
        assert address in str(caught.value)


@pytest.mark.parametrize("offset", [0, HEADER_SIZE], ids=["header", "body"])
def test_node_claim_stops_on_unexpected_fd(socket_path, offset):
    reply = _claim_reply(NodeClaimResp(status=-errno.EAGAIN).pack())
    with (
        _endpoint(reply, socket_path, fd_offset=offset) as address,
        pytest.raises(cxl.CxlTierError, match="unexpected fd") as caught,
    ):
        assert not _node_claim_retries(rm=address)
    assert address in str(caught.value)


@pytest.mark.parametrize(
    "reply",
    [b"", _claim_reply()[:5], _claim_reply(NodeClaimResp(status=-errno.EAGAIN).pack())],
    ids=["closed", "partial-header", "busy"],
)
def test_node_claim_retries_a_lost_reply_or_busy_rm(reply, socket_path):
    with _endpoint(reply, socket_path) as address:
        assert _node_claim_retries(rm=address)


def test_node_claim_recovers_a_lost_reply_before_the_tier_waits():
    reply = _claim_reply(NodeClaimResp(rm_domain="rm", lease_ms=60000).pack())
    replies = Mock(side_effect=[b"", reply])
    stopped = _StopAtRetry()
    with _endpoint(replies) as address, closing(_tier(rm=address)) as tier:
        tier.previous = {}
        tier.claim(stopped)
        assert not stopped.is_set()
        first, second = replies.call_args_list
        assert first == second
        kind, payload = first.args
        assert kind == MsgType.NODE_CLAIM_REQ
        assert int.from_bytes(payload[-8:], "little") != 0
        assert tier.rm_domain == "rm"


def test_stop_during_discovery_does_not_claim_a_node():
    stopped = threading.Event()
    tcp = Mock(wraps=FakeRm(), close=Mock())
    tcp.allocation_mode = Mock(side_effect=stopped.set)
    with patch.object(shm, "MaruShmClient", return_value=tcp), closing(_tier()) as tier:
        tier.claim(stopped)
        assert stopped.is_set()
        tcp.node_claim.assert_not_called()
    tcp.close.assert_called_once_with()


def _tier(**options):
    config = parse_node_config(
        {
            "node_id": "node",
            "page_size": "32MiB",
            "server": "tcp://catalog:5556",
            "tiers": [{"store": "local_cxl", "size": "1GiB", **options}],
        },
        role="memory",
    )
    assert config_to_dict(config)["tiers"][0].get("rm") == options.get("rm")
    return cxl.CxlTier(
        None,
        config.top,
        node_id=config.node_id,
        node_epoch="run",
        page_size=config.page_size,
        on_lost=pytest.fail,
    )


@pytest.mark.parametrize(
    "address", [DEFAULT_ADDRESS, "remote.example:9850", "unix:/custom/rm.sock"]
)
def test_explicit_addresses_bypass_selection(address):
    with (
        patch.object(
            shm, "select_local_rm", side_effect=AssertionError("unexpected discovery")
        ),
        patch.object(
            cxl, "MaruShmClient", return_value=Mock(wraps=FakeRm(), close=Mock())
        ) as factory,
        closing(MaruServer(rm_address=address)) as server,
        closing(_tier(rm=address)) as tier,
    ):
        tier.claim()
        assert server.rm_address == tier.pools[0].rm_address == address
        factory.assert_called_once_with(address=address)


def test_node_dax_path_bypasses_selection():
    with (
        patch.object(
            shm, "select_local_rm", side_effect=AssertionError("unexpected discovery")
        ),
        patch.object(
            cxl, "MaruShmClient", return_value=Mock(wraps=FakeRm(), close=Mock())
        ) as factory,
        closing(_tier(dax_path="/dev/dax9.0")) as tier,
    ):
        tier.claim()
        factory.assert_called_once_with(address=DEFAULT_ADDRESS)
        assert tier.pools[0].rm_address == DEFAULT_ADDRESS
