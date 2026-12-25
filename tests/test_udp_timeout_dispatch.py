from __future__ import annotations

import socket
import threading
import time
import unittest

from speedtest.client.runner import ExperimentSpec, MeasurementRunner
from speedtest.directory.server import DirectoryServer
from speedtest.measurement.server import MeasurementServer
from speedtest.measurement.sessions import SessionStore
from speedtest.measurement.udp_responder import LossDelayPolicy
from speedtest.protocol.codec import JsonFrameCodec
from speedtest.protocol.messages import (
    ServerEndpoint,
    SessionAckMessage,
    SessionOpenMessage,
    TestKind,
    TestReadyMessage,
    TestRequestMessage,
    TestResultMessage,
)
from speedtest.protocol.udp_packet import KIND_PROBE, KIND_REPLY, UdpPacket


def _wait_for_ports(getter, timeout_s: float = 3.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        val = getter()
        if isinstance(val, tuple):
            if all(p != 0 for p in val):
                return
        elif val != 0:
            return
        time.sleep(0.02)


class UdpTimeoutTests(unittest.TestCase):
    def test_seeded_loss_policy_preserves_random_sequence_per_session(self) -> None:
        sessions = SessionStore()
        session = sessions.create(("127.0.0.1", 1))

        def _draws() -> list[bool]:
            self.assertTrue(
                sessions.set_udp_window(
                    session.session_id,
                    1000,
                    drop_prob=20.0,
                    delay_ms=0.0,
                    seed=101,
                )
            )
            return [
                sessions.should_drop_udp_probe(session.session_id, lambda: False)
                for _ in range(1000)
            ]

        first = _draws()
        second = _draws()
        self.assertEqual(first, second)
        self.assertGreater(sum(first), 150)
        self.assertLess(sum(first), 250)

    def test_malformed_udp_datagram_is_ignored_and_result_waits_for_probes(self) -> None:
        dir_server = DirectoryServer(host="127.0.0.1", port=0, max_workers=4)
        dir_thread = threading.Thread(target=dir_server.serve_forever, daemon=True)
        dir_thread.start()
        _wait_for_ports(lambda: dir_server.bound_address[1])
        dir_port = dir_server.bound_address[1]

        meas_server = MeasurementServer(
            host="127.0.0.1",
            tcp_port=0,
            udp_port=0,
            server_id="meas-malformed-udp",
            advertise_host="127.0.0.1",
            directory_addr=("127.0.0.1", dir_port),
        )
        meas_thread = threading.Thread(target=meas_server.serve_forever, daemon=True)
        meas_thread.start()
        _wait_for_ports(lambda: meas_server.bound_ports)
        tcp_port, udp_port = meas_server.bound_ports
        codec = JsonFrameCodec()

        try:
            with socket.create_connection(("127.0.0.1", tcp_port), timeout=3.0) as control:
                control.settimeout(3.0)
                codec.send_message(
                    control,
                    SessionOpenMessage(request_id="open-malformed", client_id="udp-test"),
                )
                opened = codec.recv_message(control)
                self.assertIsInstance(opened, SessionAckMessage)
                assert isinstance(opened, SessionAckMessage)

                codec.send_message(
                    control,
                    TestRequestMessage(
                        request_id="udp-malformed",
                        session_id=opened.session_id,
                        kind=TestKind.UDP,
                        probe_count=1,
                        probe_timeout_ms=300,
                    ),
                )
                ready = codec.recv_message(control)
                self.assertIsInstance(ready, TestReadyMessage)

                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe_sock:
                    probe_sock.settimeout(1.0)
                    malformed = b"\xff" * 16 + (0).to_bytes(4, "big") + bytes((KIND_PROBE,))
                    probe_sock.sendto(malformed, ("127.0.0.1", udp_port))

                    control.settimeout(0.1)
                    with self.assertRaises(socket.timeout):
                        codec.recv_message(control)
                    control.settimeout(3.0)

                    probe_sock.settimeout(1.0)
                    probe_sock.sendto(
                        UdpPacket(opened.session_id, 0, KIND_PROBE, b"valid").pack(),
                        ("127.0.0.1", udp_port),
                    )
                    reply_data, _ = probe_sock.recvfrom(4096)
                    reply = UdpPacket.unpack(reply_data)
                    self.assertIsNotNone(reply)
                    assert reply is not None
                    self.assertEqual(reply.kind, KIND_REPLY)
                    self.assertEqual(reply.seq, 0)

                result = codec.recv_message(control)
                self.assertIsInstance(result, TestResultMessage)
                assert isinstance(result, TestResultMessage)
                self.assertTrue(result.ok)
                self.assertEqual(result.timely_replies, 1)
        finally:
            meas_server.shutdown()
            meas_thread.join(timeout=3.0)
            dir_server.shutdown()
            dir_thread.join(timeout=3.0)

    def test_late_reply_does_not_extend_deadline_and_counts_as_unsuccessful(self) -> None:
        dir_server = DirectoryServer(host="127.0.0.1", port=0, max_workers=4)
        dir_thread = threading.Thread(target=dir_server.serve_forever, daemon=True)
        dir_thread.start()
        _wait_for_ports(lambda: dir_server.bound_address[1])
        dir_port = dir_server.bound_address[1]

        meas_server = MeasurementServer(
            host="127.0.0.1",
            tcp_port=0,
            udp_port=0,
            server_id="meas-delay-1",
            advertise_host="127.0.0.1",
            directory_addr=("127.0.0.1", dir_port),
            loss_policy=LossDelayPolicy(drop_prob=0.0, delay_ms=120.0, seed=42),
        )
        meas_thread = threading.Thread(target=meas_server.serve_forever, daemon=True)
        meas_thread.start()
        _wait_for_ports(lambda: meas_server.bound_ports)
        tcp_port, udp_port = meas_server.bound_ports

        try:
            endpoint = ServerEndpoint(
                server_id="meas-delay-1",
                host="127.0.0.1",
                tcp_port=tcp_port,
                udp_port=udp_port,
            )
            runner = MeasurementRunner(endpoint, connect_timeout_s=3.0, transfer_timeout_s=5.0)
            spec = ExperimentSpec(
                run_id="udp-timeout-check",
                repeat_idx=0,
                server_id="meas-delay-1",
                kind=TestKind.UDP,
                probe_count=3,
                probe_timeout_ms=40,
                probe_interval_ms=0,
                drop_prob=0.0,
                delay_ms=120.0,
                seed=42,
            )
            t0 = time.monotonic()
            rec = runner.run_spec(spec)
            elapsed = time.monotonic() - t0

            self.assertTrue(rec.ok)
            self.assertEqual(rec.probes_sent, 3)
            self.assertEqual(rec.timely_replies, 0)
            self.assertEqual(rec.unsuccessful_probes, 3)
            self.assertEqual(rec.loss_pct, 100.0)
            self.assertIsNone(rec.rtt_avg_ms)
            self.assertLess(elapsed, 2.0)
        finally:
            meas_server.shutdown()
            meas_thread.join(timeout=3.0)
            dir_server.shutdown()
            dir_thread.join(timeout=3.0)

    def test_udp_packet_unpack_rejects_truncated_datagram(self) -> None:
        self.assertIsNone(UdpPacket.unpack(b"\x00\x01"))
        pkt = UdpPacket(session_id="s1", seq=0, kind=KIND_REPLY, echo=b"ok").pack()
        unpacked = UdpPacket.unpack(pkt)
        self.assertIsNotNone(unpacked)
        if unpacked is not None:
            self.assertEqual(unpacked.kind, KIND_REPLY)
            self.assertEqual(unpacked.seq, 0)

    def test_udp_socket_timeout_is_distinct_from_empty_recv(self) -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.bind(("127.0.0.1", 0))
            s.settimeout(0.05)
            with self.assertRaises(socket.timeout):
                s.recvfrom(1024)


if __name__ == "__main__":
    unittest.main()
