from __future__ import annotations

import socket
import threading
import unittest

from speedtest.directory.server import DirectoryServer
from speedtest.measurement.server import MeasurementServer
from speedtest.measurement.udp_responder import LossDelayPolicy
from speedtest.net.framing import recv_exact, send_all
from speedtest.protocol.codec import JsonFrameCodec
from speedtest.protocol.messages import (
    DiscoverMessage,
    DirectoryServersMessage,
    SessionAckMessage,
    SessionCloseMessage,
    SessionOpenMessage,
    TestKind,
    TestReadyMessage,
    TestRequestMessage,
    TestResultMessage,
)
from speedtest.protocol.udp_packet import KIND_PROBE, KIND_REPLY, UdpPacket


def _wait_for_port(getter, timeout_s: float = 2.0) -> None:
    deadline = threading.Event()
    for _ in range(int(timeout_s / 0.02)):
        val = getter()
        if isinstance(val, tuple):
            if all(p != 0 for p in val):
                return
        elif val != 0:
            return
        deadline.wait(0.02)


class MeasurementLiveSmokeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.dir_server = DirectoryServer(host="127.0.0.1", port=0, max_workers=8)
        self.dir_thread = threading.Thread(target=self.dir_server.serve_forever, daemon=True)
        self.dir_thread.start()
        _wait_for_port(lambda: self.dir_server.bound_address[1])
        _, self.dir_port = self.dir_server.bound_address

        self.meas_server = MeasurementServer(
            host="127.0.0.1",
            tcp_port=0,
            udp_port=0,
            server_id="meas-smoke-1",
            advertise_host="127.0.0.1",
            directory_addr=("127.0.0.1", self.dir_port),
            loss_policy=LossDelayPolicy(drop_prob=0.0, delay_ms=0.0, seed=42),
        )
        self.meas_thread = threading.Thread(target=self.meas_server.serve_forever, daemon=True)
        self.meas_thread.start()
        _wait_for_port(lambda: self.meas_server.bound_ports)
        self.meas_tcp_port, self.meas_udp_port = self.meas_server.bound_ports
        self.codec = JsonFrameCodec()

    def tearDown(self) -> None:
        self.meas_server.shutdown()
        self.meas_thread.join(timeout=3.0)
        self.dir_server.shutdown()
        self.dir_thread.join(timeout=3.0)

    def test_t2_tcp_download_sends_exact_payload(self) -> None:
        payload_bytes = 70001
        with socket.create_connection(("127.0.0.1", self.meas_tcp_port), timeout=3.0) as sock:
            sock.settimeout(3.0)
            self.codec.send_message(sock, SessionOpenMessage(request_id="t2-open", client_id="t2"))
            opened = self.codec.recv_message(sock)
            self.assertIsInstance(opened, SessionAckMessage)
            assert isinstance(opened, SessionAckMessage)
            self.codec.send_message(
                sock,
                TestRequestMessage(
                    request_id="t2-download",
                    session_id=opened.session_id,
                    kind=TestKind.DOWNLOAD,
                    payload_bytes=payload_bytes,
                ),
            )
            ready = self.codec.recv_message(sock)
            self.assertIsInstance(ready, TestReadyMessage)
            assert isinstance(ready, TestReadyMessage)
            self.assertEqual(ready.payload_bytes, payload_bytes)
            payload = recv_exact(sock, payload_bytes)
            self.assertEqual(len(payload), payload_bytes)
            self.assertEqual(payload, b"\x00" * payload_bytes)
            result = self.codec.recv_message(sock)
            self.assertIsInstance(result, TestResultMessage)
            assert isinstance(result, TestResultMessage)
            self.assertTrue(result.ok)
            self.assertEqual(result.bytes_transferred, payload_bytes)

    def test_t3_tcp_upload_counts_exact_payload(self) -> None:
        payload_bytes = 70001
        payload = b"\x5a" * payload_bytes
        with socket.create_connection(("127.0.0.1", self.meas_tcp_port), timeout=3.0) as sock:
            sock.settimeout(3.0)
            self.codec.send_message(sock, SessionOpenMessage(request_id="t3-open", client_id="t3"))
            opened = self.codec.recv_message(sock)
            self.assertIsInstance(opened, SessionAckMessage)
            assert isinstance(opened, SessionAckMessage)
            self.codec.send_message(
                sock,
                TestRequestMessage(
                    request_id="t3-upload",
                    session_id=opened.session_id,
                    kind=TestKind.UPLOAD,
                    payload_bytes=payload_bytes,
                ),
            )
            ready = self.codec.recv_message(sock)
            self.assertIsInstance(ready, TestReadyMessage)
            send_all(sock, payload)
            result = self.codec.recv_message(sock)
            self.assertIsInstance(result, TestResultMessage)
            assert isinstance(result, TestResultMessage)
            self.assertTrue(result.ok)
            self.assertEqual(result.bytes_transferred, payload_bytes)
            if result.elapsed_s > 0.0:
                self.assertAlmostEqual(
                    result.throughput_mbps,
                    (8.0 * payload_bytes) / (result.elapsed_s * 1e6),
                )
            else:
                self.assertEqual(result.throughput_mbps, 0.0)

    def test_t4_udp_replies_echo_session_and_sequence(self) -> None:
        with socket.create_connection(("127.0.0.1", self.meas_tcp_port), timeout=3.0) as control:
            control.settimeout(3.0)
            self.codec.send_message(control, SessionOpenMessage(request_id="t4-open", client_id="t4"))
            opened = self.codec.recv_message(control)
            self.assertIsInstance(opened, SessionAckMessage)
            assert isinstance(opened, SessionAckMessage)
            self.codec.send_message(
                control,
                TestRequestMessage(
                    request_id="t4-udp",
                    session_id=opened.session_id,
                    kind=TestKind.UDP,
                    probe_count=3,
                    probe_timeout_ms=500,
                    seed=10,
                ),
            )
            ready = self.codec.recv_message(control)
            self.assertIsInstance(ready, TestReadyMessage)

            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp_sock:
                udp_sock.settimeout(2.0)
                for seq in range(3):
                    udp_sock.sendto(
                        UdpPacket(opened.session_id, seq, KIND_PROBE, b"t4").pack(),
                        ("127.0.0.1", self.meas_udp_port),
                    )
                    raw, _ = udp_sock.recvfrom(4096)
                    reply = UdpPacket.unpack(raw)
                    self.assertIsNotNone(reply)
                    assert reply is not None
                    self.assertEqual(reply.session_id, opened.session_id)
                    self.assertEqual(reply.seq, seq)
                    self.assertEqual(reply.kind, KIND_REPLY)

            result = self.codec.recv_message(control)
            self.assertIsInstance(result, TestResultMessage)
            assert isinstance(result, TestResultMessage)
            self.assertTrue(result.ok)
            self.assertEqual(result.timely_replies, 3)

    def test_register_discover_tcp_and_udp_and_deregister(self) -> None:
        # 1. Verify auto-registration in Directory
        with socket.create_connection(("127.0.0.1", self.dir_port), timeout=3.0) as d_sock:
            d_sock.settimeout(3.0)
            self.codec.send_message(d_sock, DiscoverMessage(request_id="disc-1"))
            disc = self.codec.recv_message(d_sock)
            self.assertIsInstance(disc, DirectoryServersMessage)
            assert isinstance(disc, DirectoryServersMessage)
            self.assertEqual([s.server_id for s in disc.servers], ["meas-smoke-1"])

        # 2. Open session + TCP DOWNLOAD + TCP UPLOAD + UDP probe
        with socket.create_connection(("127.0.0.1", self.meas_tcp_port), timeout=3.0) as m_sock:
            m_sock.settimeout(3.0)
            self.codec.send_message(m_sock, SessionOpenMessage(request_id="s-open", client_id="cli-1"))
            ack = self.codec.recv_message(m_sock)
            self.assertIsInstance(ack, SessionAckMessage)
            assert isinstance(ack, SessionAckMessage)
            sid = ack.session_id

            # DOWNLOAD (128 KiB raw payload)
            dl_bytes = 131072
            self.codec.send_message(
                m_sock,
                TestRequestMessage(request_id="dl-1", session_id=sid, kind=TestKind.DOWNLOAD, payload_bytes=dl_bytes),
            )
            ready_dl = self.codec.recv_message(m_sock)
            self.assertIsInstance(ready_dl, TestReadyMessage)
            payload_in = recv_exact(m_sock, dl_bytes)
            self.assertEqual(len(payload_in), dl_bytes)
            res_dl = self.codec.recv_message(m_sock)
            self.assertIsInstance(res_dl, TestResultMessage)
            assert isinstance(res_dl, TestResultMessage)
            self.assertTrue(res_dl.ok)

            # UPLOAD (64 KiB raw payload)
            ul_bytes = 65536
            self.codec.send_message(
                m_sock,
                TestRequestMessage(request_id="ul-1", session_id=sid, kind=TestKind.UPLOAD, payload_bytes=ul_bytes),
            )
            ready_ul = self.codec.recv_message(m_sock)
            self.assertIsInstance(ready_ul, TestReadyMessage)
            send_all(m_sock, b"\x5a" * ul_bytes)
            res_ul = self.codec.recv_message(m_sock)
            self.assertIsInstance(res_ul, TestResultMessage)
            assert isinstance(res_ul, TestResultMessage)
            self.assertTrue(res_ul.ok)

            # UDP probe roundtrip
            self.codec.send_message(
                m_sock,
                TestRequestMessage(request_id="udp-1", session_id=sid, kind=TestKind.UDP, probe_count=3),
            )
            ready_udp = self.codec.recv_message(m_sock)
            self.assertIsInstance(ready_udp, TestReadyMessage)

            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as u_sock:
                u_sock.settimeout(2.0)
                for seq in range(3):
                    pkt = UdpPacket(session_id=sid, seq=seq, kind=KIND_PROBE, echo=b"ping").pack()
                    u_sock.sendto(pkt, ("127.0.0.1", self.meas_udp_port))
                    raw, _ = u_sock.recvfrom(4096)
                    reply = UdpPacket.unpack(raw)
                    self.assertIsNotNone(reply)
                    assert reply is not None
                    self.assertEqual(reply.kind, KIND_REPLY)
                    self.assertEqual(reply.seq, seq)

            res_udp = self.codec.recv_message(m_sock)
            self.assertIsInstance(res_udp, TestResultMessage)
            assert isinstance(res_udp, TestResultMessage)
            self.assertTrue(res_udp.ok)

            # Close session
            self.codec.send_message(m_sock, SessionCloseMessage(request_id="s-close", session_id=sid))
            closed = self.codec.recv_message(m_sock)
            self.assertIsInstance(closed, SessionCloseMessage)

        # 3. Verify deregistration after measurement shutdown
        self.meas_server.shutdown()
        self.meas_thread.join(timeout=3.0)
        with socket.create_connection(("127.0.0.1", self.dir_port), timeout=3.0) as d_sock:
            d_sock.settimeout(3.0)
            self.codec.send_message(d_sock, DiscoverMessage(request_id="disc-2"))
            disc_after = self.codec.recv_message(d_sock)
            self.assertIsInstance(disc_after, DirectoryServersMessage)
            assert isinstance(disc_after, DirectoryServersMessage)
            self.assertEqual(disc_after.servers, ())


if __name__ == "__main__":
    unittest.main()
