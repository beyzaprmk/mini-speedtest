from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import socket
import threading
import time
import unittest
from unittest import mock

from helpers import LOCALHOST, measure, running_server, unused_tcp_port
from speedtest.client.runner import ExperimentSpec, MeasurementRunner
from speedtest.measurement import server as server_module
from speedtest.measurement.tcp_transfers import TransferResult, recv_upload_payload
from speedtest.net.framing import write_frame
from speedtest.net.timeouts import TimeoutConfig
from speedtest.protocol.codec import JsonFrameCodec
from speedtest.protocol.messages import (
    ErrorCode,
    ServerEndpoint,
    SessionAckMessage,
    SessionCloseMessage,
    SessionOpenMessage,
    TestKind,
    TestReadyMessage,
    TestRequestMessage,
    TestResultMessage,
)


@contextmanager
def half_download_server(then_stall_s: float) -> Iterator[ServerEndpoint]:
    """Sends half of the requested payload, then stalls and disconnects."""
    codec = JsonFrameCodec()
    listener = socket.create_server((LOCALHOST, 0))

    def serve() -> None:
        conn, _ = listener.accept()
        with conn:
            opened = codec.recv_message(conn)
            codec.send_message(conn, SessionAckMessage(opened.request_id, "s1", 9))
            request = codec.recv_message(conn)
            codec.send_message(conn, TestReadyMessage(request.request_id, "s1", request.kind, request.payload_bytes))
            conn.sendall(b"x" * (request.payload_bytes // 2))
            time.sleep(then_stall_s)

    thread = threading.Thread(target=serve)
    thread.start()
    try:
        yield ServerEndpoint("fake", LOCALHOST, listener.getsockname()[1], 9)
    finally:
        thread.join()
        listener.close()


class TcpMeasurementTests(unittest.TestCase):
    def test_upload_reports_the_servers_measurement(self) -> None:
        def measured_by_server(conn: socket.socket, size: int) -> TransferResult:
            self.assertTrue(recv_upload_payload(conn, size).ok)
            return TransferResult(True, size, 2.0, 4.0)

        with running_server() as (_, endpoint):
            with mock.patch("speedtest.measurement.handler.recv_upload_payload", measured_by_server):
                record = measure(endpoint, TestKind.UPLOAD, payload_bytes=1_000_000)
        self.assertTrue(record.ok, record.error)
        self.assertEqual((record.elapsed_s, record.throughput_mbps), (2.0, 4.0))

    def test_byte_count_and_throughput_formula(self) -> None:
        with running_server() as (_, endpoint):
            for kind in (TestKind.UPLOAD, TestKind.DOWNLOAD):
                record = measure(endpoint, kind, payload_bytes=1_234_567)
                self.assertTrue(record.ok, record.error)
                self.assertEqual(record.bytes_transferred, 1_234_567)
                self.assertAlmostEqual(record.throughput_mbps, 8 * 1_234_567 / (record.elapsed_s * 1e6), places=3)

    def test_frame_is_sent_in_one_write(self) -> None:
        sock = mock.Mock()
        sock.send.side_effect = len
        write_frame(sock, b"abc")
        sock.send.assert_called_once()

    def test_disconnect_during_download_is_a_failure(self) -> None:
        with half_download_server(then_stall_s=0.0) as endpoint:
            record = measure(endpoint, TestKind.DOWNLOAD, payload_bytes=100_000)
        self.assertFalse(record.ok)
        self.assertEqual((record.bytes_transferred, record.throughput_mbps), (50_000, 0.0))
        self.assertIn("EOF", record.error)

    def test_stalled_download_times_out(self) -> None:
        with half_download_server(then_stall_s=1.0) as endpoint:
            spec = ExperimentSpec("t", 0, "fake", TestKind.DOWNLOAD, payload_bytes=100_000)
            start = time.monotonic()
            record = MeasurementRunner(endpoint, transfer_timeout_s=0.3).run_spec(spec)
            self.assertLess(time.monotonic() - start, 0.9)
        self.assertFalse(record.ok)
        self.assertIn("timed out", record.error)

    def test_stalled_upload_is_rejected_and_connection_closed(self) -> None:
        codec = JsonFrameCodec()
        with running_server(timeouts=TimeoutConfig(transfer_s=0.3)) as (_, endpoint):
            with socket.create_connection((LOCALHOST, endpoint.tcp_port), timeout=3.0) as sock:
                codec.send_message(sock, SessionOpenMessage("open", "client"))
                session_id = codec.recv_message(sock).session_id
                codec.send_message(sock, TestRequestMessage("up", session_id, TestKind.UPLOAD, payload_bytes=1000))
                codec.recv_message(sock)
                sock.sendall(b"x" * 400)
                result = codec.recv_message(sock)
                self.assertIsInstance(result, TestResultMessage)
                self.assertEqual((result.ok, result.bytes_transferred), (False, 400))
                self.assertEqual(sock.recv(1), b"")
            self.assertTrue(measure(endpoint, TestKind.UPLOAD, payload_bytes=1000).ok)

    def test_session_can_only_be_used_by_its_own_connection(self) -> None:
        codec = JsonFrameCodec()
        with running_server() as (_, endpoint):
            address = (LOCALHOST, endpoint.tcp_port)
            with socket.create_connection(address, 3.0) as owner, socket.create_connection(address, 3.0) as other:
                codec.send_message(owner, SessionOpenMessage("open", "owner"))
                session_id = codec.recv_message(owner).session_id
                request = TestRequestMessage("get", session_id, TestKind.DOWNLOAD, payload_bytes=10)
                for foreign in (request, SessionCloseMessage("close", session_id)):
                    codec.send_message(other, foreign)
                    self.assertEqual(codec.recv_message(other).code, ErrorCode.UNKNOWN_SESSION)
                codec.send_message(owner, request)
                self.assertIsInstance(codec.recv_message(owner), TestReadyMessage)

    def test_unreachable_server_yields_no_invented_measurements(self) -> None:
        record = measure(ServerEndpoint("dead", LOCALHOST, unused_tcp_port(), 9), TestKind.UDP)
        self.assertFalse(record.ok)
        self.assertEqual((record.probes_sent, record.unsuccessful_probes, record.loss_pct), (0, 0, None))


class AdvertiseHostTests(unittest.TestCase):
    def test_wildcard_bind_advertises_the_address_facing_the_directory(self) -> None:
        with mock.patch.object(server_module.socket, "socket") as fake_socket:
            fake_socket.return_value.__enter__.return_value.getsockname.return_value = ("192.168.1.20", 50000)
            self.assertEqual(
                server_module._resolve_advertise_host("0.0.0.0", ("192.168.1.10", 5000)), "192.168.1.20"
            )
        self.assertEqual(server_module._resolve_advertise_host("10.0.0.5", None), "10.0.0.5")


if __name__ == "__main__":
    unittest.main()
