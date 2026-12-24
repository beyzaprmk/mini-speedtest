from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import socket
import threading
import time
import unittest

from speedtest.client.discover import DiscoveryClient
from speedtest.client.runner import ExperimentSpec, MeasurementRunner
from speedtest.directory.server import DirectoryServer
from speedtest.measurement.server import MeasurementServer
from speedtest.measurement.udp_responder import LossDelayPolicy
from speedtest.protocol.codec import JsonFrameCodec
from speedtest.protocol.messages import (
    ErrorCode,
    ErrorMessage,
    ServerEndpoint,
    TestKind,
    TestRequestMessage,
    DeregisterMessage, DirectoryAckMessage, DirectoryServersMessage, DiscoverMessage
)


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


class ConcurrencyAndFailureTests(unittest.TestCase):
    def setUp(self) -> None:
        self.dir_server = DirectoryServer(host="127.0.0.1", port=0, max_workers=16)
        self.dir_thread = threading.Thread(target=self.dir_server.serve_forever, daemon=True)
        self.dir_thread.start()
        _wait_for_ports(lambda: self.dir_server.bound_address[1])
        self.dir_port = self.dir_server.bound_address[1]

        self.srv1 = MeasurementServer(
            host="127.0.0.1",
            tcp_port=0,
            udp_port=0,
            server_id="meas-1",
            advertise_host="127.0.0.1",
            directory_addr=("127.0.0.1", self.dir_port),
            loss_policy=LossDelayPolicy(drop_prob=0.0, delay_ms=0.0, seed=10),
        )
        self.srv2 = MeasurementServer(
            host="127.0.0.1",
            tcp_port=0,
            udp_port=0,
            server_id="meas-2",
            advertise_host="127.0.0.1",
            directory_addr=("127.0.0.1", self.dir_port),
            loss_policy=LossDelayPolicy(drop_prob=0.0, delay_ms=0.0, seed=20),
        )
        self.t1 = threading.Thread(target=self.srv1.serve_forever, daemon=True)
        self.t2 = threading.Thread(target=self.srv2.serve_forever, daemon=True)
        self.t1.start()
        self.t2.start()
        _wait_for_ports(lambda: self.srv1.bound_ports)
        _wait_for_ports(lambda: self.srv2.bound_ports)

    def tearDown(self) -> None:
        for srv, th in ((self.srv1, self.t1), (self.srv2, self.t2)):
            srv.shutdown()
            th.join(timeout=3.0)
        self.dir_server.shutdown()
        self.dir_thread.join(timeout=3.0)

    def test_t1_discovery_two_servers_and_empty_after_shutdown(self) -> None:
        disc = DiscoveryClient(directory_addr=("127.0.0.1", self.dir_port))
        servers = disc.discover()
        self.assertEqual({s.server_id for s in servers}, {"meas-1", "meas-2"})

        self.srv1.shutdown()
        self.t1.join(timeout=3.0)
        self.srv2.shutdown()
        self.t2.join(timeout=3.0)

        remaining = disc.discover()
        self.assertEqual(remaining, ())

    def test_t5_three_concurrent_clients_overlapping_tcp_and_udp(self) -> None:
        tcp_p, udp_p = self.srv1.bound_ports
        endpoint = ServerEndpoint(server_id="meas-1", host="127.0.0.1", tcp_port=tcp_p, udp_port=udp_p)

        def _client_job(idx: int):
            runner = MeasurementRunner(endpoint, client_id=f"cli-{idx}", connect_timeout_s=3.0, transfer_timeout_s=5.0)
            kinds = (TestKind.DOWNLOAD, TestKind.UPLOAD, TestKind.UDP)
            out = []
            for k in kinds:
                spec = ExperimentSpec(
                    run_id=f"t5-{idx}",
                    repeat_idx=0,
                    server_id="meas-1",
                    kind=k,
                    payload_bytes=65536,
                    probe_count=5,
                    probe_timeout_ms=250,
                    seed=100 + idx,
                )
                out.append(runner.run_spec(spec))
            return out

        with ThreadPoolExecutor(max_workers=3) as pool:
            results = list(pool.map(_client_job, range(3)))

        self.assertEqual(len(results), 3)
        for client_records in results:
            self.assertEqual(len(client_records), 3)
            self.assertTrue(all(r.ok for r in client_records))
            self.assertTrue(all(r.server_id == "meas-1" for r in client_records))

    def test_t6_parallel_comparison_across_two_servers(self) -> None:
        t1_p, u1_p = self.srv1.bound_ports
        t2_p, u2_p = self.srv2.bound_ports
        ep1 = ServerEndpoint(server_id="meas-1", host="127.0.0.1", tcp_port=t1_p, udp_port=u1_p)
        ep2 = ServerEndpoint(server_id="meas-2", host="127.0.0.1", tcp_port=t2_p, udp_port=u2_p)

        def _run(ep: ServerEndpoint):
            runner = MeasurementRunner(ep, client_id="cmp", connect_timeout_s=3.0, transfer_timeout_s=5.0)
            return runner.run_spec(
                ExperimentSpec(
                    run_id="t6",
                    repeat_idx=0,
                    server_id=ep.server_id,
                    kind=TestKind.DOWNLOAD,
                    payload_bytes=32768,
                    seed=55,
                )
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(_run, ep1)
            f2 = pool.submit(_run, ep2)
            r1, r2 = f1.result(timeout=10), f2.result(timeout=10)

        self.assertTrue(r1.ok)
        self.assertTrue(r2.ok)
        self.assertEqual(r1.server_id, "meas-1")
        self.assertEqual(r2.server_id, "meas-2")

    def test_t7_unreachable_server_fails_bounded_while_healthy_succeeds(self) -> None:
        dead_ep = ServerEndpoint(server_id="dead", host="127.0.0.1", tcp_port=59999, udp_port=60000)
        t2_p, u2_p = self.srv2.bound_ports
        live_ep = ServerEndpoint(server_id="meas-2", host="127.0.0.1", tcp_port=t2_p, udp_port=u2_p)

        dead_rec = MeasurementRunner(dead_ep, connect_timeout_s=0.3, transfer_timeout_s=0.5).run_spec(
            ExperimentSpec(run_id="t7-dead", repeat_idx=0, server_id="dead", kind=TestKind.DOWNLOAD, payload_bytes=1024)
        )
        live_rec = MeasurementRunner(live_ep, connect_timeout_s=2.0, transfer_timeout_s=5.0).run_spec(
            ExperimentSpec(run_id="t7-live", repeat_idx=0, server_id="meas-2", kind=TestKind.DOWNLOAD, payload_bytes=1024)
        )

        self.assertFalse(dead_rec.ok)
        self.assertIsNotNone(dead_rec.error)
        self.assertTrue(live_rec.ok)

        def test_t8_unknown_session_rejected_gracefully(self) -> None:
            tcp_p, _ = self.srv1.bound_ports
            codec = JsonFrameCodec()
            with socket.create_connection(("127.0.0.1", tcp_p), timeout=3.0) as sock:
                sock.settimeout(3.0)
                codec.send_message(
                    sock,
                    TestRequestMessage(
                        request_id="bad-sess",
                        session_id="0000000000000000",
                        kind=TestKind.DOWNLOAD,
                        payload_bytes=1024,
                    ),
                )
                resp = codec.recv_message(sock)
                self.assertIsInstance(resp, ErrorMessage)
                assert isinstance(resp, ErrorMessage)
                self.assertEqual(resp.code, ErrorCode.UNKNOWN_SESSION)


        def test_t1_explicit_deregister_per_server_and_malformed_register_rejected(self) -> None:
            codec = JsonFrameCodec()

            # 1. Malformed REGISTER frame must be rejected without mutating the registry.
            with socket.create_connection(("127.0.0.1", self.dir_port), timeout=3.0) as bad_sock:
                bad_sock.settimeout(3.0)
                bad_payload = b'{"type":"REGISTER","request_id":"bad-reg","server":{"server_id":""}}'
                bad_sock.sendall(len(bad_payload).to_bytes(4, "big") + bad_payload)
                bad_resp = codec.recv_message(bad_sock)
                self.assertIsInstance(bad_resp, ErrorMessage)
                assert isinstance(bad_resp, ErrorMessage)
                self.assertEqual(bad_resp.code, ErrorCode.INVALID_PAYLOAD)

            # 2. Explicit DEREGISTER for meas-1 leaves meas-2 discoverable.
            with socket.create_connection(("127.0.0.1", self.dir_port), timeout=3.0) as d1_sock:
                d1_sock.settimeout(3.0)
                codec.send_message(d1_sock, DeregisterMessage(request_id="dereg-1", server_id="meas-1"))
                ack1 = codec.recv_message(d1_sock)
                self.assertIsInstance(ack1, DirectoryAckMessage)

            with socket.create_connection(("127.0.0.1", self.dir_port), timeout=3.0) as disc_sock:
                disc_sock.settimeout(3.0)
                codec.send_message(disc_sock, DiscoverMessage(request_id="disc-after-1"))
                disc1 = codec.recv_message(disc_sock)
                self.assertIsInstance(disc1, DirectoryServersMessage)
                assert isinstance(disc1, DirectoryServersMessage)
                self.assertEqual([s.server_id for s in disc1.servers], ["meas-2"])

            # 3. Explicit DEREGISTER for meas-2 leaves registry empty.
            with socket.create_connection(("127.0.0.1", self.dir_port), timeout=3.0) as d2_sock:
                d2_sock.settimeout(3.0)
                codec.send_message(d2_sock, DeregisterMessage(request_id="dereg-2", server_id="meas-2"))
                ack2 = codec.recv_message(d2_sock)
                self.assertIsInstance(ack2, DirectoryAckMessage)

            with socket.create_connection(("127.0.0.1", self.dir_port), timeout=3.0) as disc_sock:
                disc_sock.settimeout(3.0)
                codec.send_message(disc_sock, DiscoverMessage(request_id="disc-after-2"))
                disc2 = codec.recv_message(disc_sock)
                self.assertIsInstance(disc2, DirectoryServersMessage)
                assert isinstance(disc2, DirectoryServersMessage)
                self.assertEqual(disc2.servers, ())


if __name__ == "__main__":
    unittest.main()
