from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
import socket
import threading
import time

from speedtest.client.discover import DiscoveryClient
from speedtest.client.runner import ExperimentSpec, MeasurementRecord, MeasurementRunner
from speedtest.directory.server import DirectoryServer
from speedtest.measurement.server import MeasurementServer
from speedtest.protocol.messages import ServerEndpoint, TestKind

LOCALHOST = "127.0.0.1"


def wait_until(condition: Callable[[], bool], timeout_s: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError("condition not met in time")
        time.sleep(0.01)


@contextmanager
def running_directory() -> Iterator[int]:
    server = DirectoryServer(LOCALHOST, 0, max_workers=8)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    wait_until(lambda: server.bound_address[1] != 0)
    try:
        yield server.bound_address[1]
    finally:
        server.shutdown()
        thread.join(timeout=3.0)


@contextmanager
def running_server(
    server_id: str = "meas-1", directory_port: int | None = None, **options: object
) -> Iterator[tuple[MeasurementServer, ServerEndpoint]]:
    directory = None if directory_port is None else (LOCALHOST, directory_port)
    server = MeasurementServer(LOCALHOST, 0, 0, server_id=server_id, directory_addr=directory, **options)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    wait_until(lambda: all(server.bound_ports))
    if directory is not None:
        wait_until(lambda: any(s.server_id == server_id for s in DiscoveryClient(directory).discover()))
    tcp_port, udp_port = server.bound_ports
    try:
        yield server, ServerEndpoint(server_id, LOCALHOST, tcp_port, udp_port)
    finally:
        server.shutdown()
        thread.join(timeout=3.0)


def measure(endpoint: ServerEndpoint, kind: TestKind, **options: object) -> MeasurementRecord:
    spec = ExperimentSpec("test", 0, endpoint.server_id, kind, **{"probe_interval_ms": 0, **options})
    return MeasurementRunner(endpoint, connect_timeout_s=3.0, transfer_timeout_s=3.0).run_spec(spec)


def unused_tcp_port() -> int:
    with socket.socket() as sock:
        sock.bind((LOCALHOST, 0))
        return int(sock.getsockname()[1])
