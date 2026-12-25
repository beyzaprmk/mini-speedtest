from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import socket
import threading
import subprocess
import sys
import tempfile
import time
import unittest

from speedtest.client.cli import main as client_main
from speedtest.client.comparator import ParallelComparator
from speedtest.client.discover import DiscoveryClient
from speedtest.client.runner import ExperimentSpec, MeasurementRunner
from speedtest.directory.server import DirectoryServer
from speedtest.measurement.server import MeasurementServer
from speedtest.measurement.udp_responder import LossDelayPolicy
from speedtest.protocol.codec import JsonFrameCodec
from speedtest.protocol.messages import (
    ErrorCode,
    ErrorMessage,
    SessionAckMessage,
    SessionCloseMessage,
    SessionOpenMessage,
    RegisterMessage,
    ServerEndpoint,
    TestKind,
    TestReadyMessage,
    TestRequestMessage,
    TestResultMessage,
    DeregisterMessage,
    DirectoryAckMessage,
    DirectoryServersMessage,
    DiscoverMessage,
)
from speedtest.net.framing import recv_exact
from scripts.run_experiments import parse_args as parse_experiment_args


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


class ExperimentConfigTests(unittest.TestCase):
    def test_experiment_runner_defaults_to_100_udp_probes(self) -> None:
        self.assertEqual(parse_experiment_args([]).probe_count, 100)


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
        discovery = DiscoveryClient(("127.0.0.1", self.dir_port))
        for _ in range(100):
            if {endpoint.server_id for endpoint in discovery.discover()} == {"meas-1", "meas-2"}:
                break
            time.sleep(0.02)
        self.assertEqual(
            {endpoint.server_id for endpoint in discovery.discover()},
            {"meas-1", "meas-2"},
            "measurement servers did not register before test setup timed out",
        )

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
            for record in client_records:
                self.assertGreater(record.elapsed_s, 0.0)
                if record.kind == TestKind.UDP.value:
                    self.assertIsNotNone(record.rtt_avg_ms)
                    self.assertGreater(record.rtt_avg_ms, 0.0)
                else:
                    self.assertGreater(record.throughput_mbps, 0.0)

    def test_t6_parallel_comparison_across_two_servers(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            out_json = Path(temp_dir) / "comparison.json"
            out_csv = Path(temp_dir) / "comparison.csv"
            exit_code = client_main(
                [
                    "--directory-host",
                    "127.0.0.1",
                    "--directory-port",
                    str(self.dir_port),
                    "--compare",
                    "--out-json",
                    str(out_json),
                    "--out-csv",
                    str(out_csv),
                ]
            )
            self.assertEqual(exit_code, 0)
            records = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual({record["server_id"] for record in records}, {"meas-1", "meas-2"})
            self.assertEqual(len(records), 6)
            self.assertTrue(all(record["ok"] for record in records))

    def test_t7_unreachable_server_fails_bounded_while_healthy_succeeds(self) -> None:
        dead_ep = ServerEndpoint(server_id="dead", host="127.0.0.1", tcp_port=59999, udp_port=60000)
        t2_p, u2_p = self.srv2.bound_ports
        live_ep = ServerEndpoint(server_id="meas-2", host="127.0.0.1", tcp_port=t2_p, udp_port=u2_p)

        records = ParallelComparator(
            connect_timeout_s=0.3,
            transfer_timeout_s=0.5,
        ).run(
            (dead_ep, live_ep),
            (
                ExperimentSpec(
                    run_id="t7",
                    repeat_idx=0,
                    server_id="placeholder",
                    kind=TestKind.DOWNLOAD,
                    payload_bytes=1024,
                ),
            ),
        )
        by_server = {record.server_id: record for record in records}
        dead_rec = by_server["dead"]
        live_rec = by_server["meas-2"]

        self.assertFalse(dead_rec.ok)
        self.assertIsNotNone(dead_rec.error)
        self.assertTrue(live_rec.ok)

    def test_experiment_runner_writes_records_and_average_csv(self) -> None:
        repo_root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as temp_dir:
            out_json = Path(temp_dir) / "experiments.json"
            out_csv = Path(temp_dir) / "averages.csv"
            proc = subprocess.run(
                [
                    sys.executable,
                    "scripts/run_experiments.py",
                    "--directory-host",
                    "127.0.0.1",
                    "--directory-port",
                    str(self.dir_port),
                    "--server-id",
                    "meas-1",
                    "--repeats",
                    "1",
                    "--probe-count",
                    "1",
                    "--out-json",
                    str(out_json),
                    "--out-csv",
                    str(out_csv),
                ],
                cwd=repo_root,
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stdout + proc.stderr)
            output = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertTrue(output["records"])
            self.assertEqual({row["experiment"] for row in output["averages"]}, {"E1", "E2", "E3"})
            self.assertEqual(len(output["averages"]), 15)
            e1_sizes = {
                row["payload_bytes"]
                for row in output["records"]
                if row["experiment"] == "E1"
            }
            self.assertEqual(e1_sizes, {1_000_000, 10_000_000})
            self.assertTrue(out_csv.is_file())

    def test_t8_unknown_and_unbound_sessions_are_rejected(self) -> None:
        tcp_p, _ = self.srv1.bound_ports
        codec = JsonFrameCodec()

        with socket.create_connection(("127.0.0.1", tcp_p), timeout=3.0) as owner:
            owner.settimeout(3.0)
            codec.send_message(owner, SessionOpenMessage(request_id="owner-open", client_id="owner"))
            owner_ack = codec.recv_message(owner)
            self.assertIsInstance(owner_ack, SessionAckMessage)
            assert isinstance(owner_ack, SessionAckMessage)

            with socket.create_connection(("127.0.0.1", tcp_p), timeout=3.0) as unbound:
                unbound.settimeout(3.0)
                codec.send_message(
                    unbound,
                    TestRequestMessage(
                        request_id="unbound-test",
                        session_id=owner_ack.session_id,
                        kind=TestKind.DOWNLOAD,
                        payload_bytes=1024,
                    ),
                )
                unbound_result = codec.recv_message(unbound)
                self.assertIsInstance(unbound_result, ErrorMessage)
                assert isinstance(unbound_result, ErrorMessage)
                self.assertEqual(unbound_result.code, ErrorCode.UNKNOWN_SESSION)

                codec.send_message(
                    unbound,
                    SessionCloseMessage(request_id="foreign-close", session_id=owner_ack.session_id),
                )
                close_result = codec.recv_message(unbound)
                self.assertIsInstance(close_result, ErrorMessage)
                assert isinstance(close_result, ErrorMessage)
                self.assertEqual(close_result.code, ErrorCode.UNKNOWN_SESSION)

            codec.send_message(
                owner,
                TestRequestMessage(
                    request_id="owner-test",
                    session_id=owner_ack.session_id,
                    kind=TestKind.DOWNLOAD,
                    payload_bytes=1024,
                ),
            )
            ready = codec.recv_message(owner)
            self.assertIsInstance(ready, TestReadyMessage)
            payload = recv_exact(owner, 1024)
            self.assertEqual(len(payload), 1024)
            result = codec.recv_message(owner)
            self.assertIsInstance(result, TestResultMessage)

    def test_t1_explicit_deregister_per_server_and_malformed_register_rejected(self) -> None:
        codec = JsonFrameCodec()

        with socket.create_connection(("127.0.0.1", self.dir_port), timeout=3.0) as bad_sock:
            bad_sock.settimeout(3.0)
            bad_payload = b'{"type":"REGISTER","request_id":"bad-reg","server":{"server_id":""}}'
            bad_sock.sendall(len(bad_payload).to_bytes(4, "big") + bad_payload)
            bad_resp = codec.recv_message(bad_sock)
            self.assertIsInstance(bad_resp, ErrorMessage)
            assert isinstance(bad_resp, ErrorMessage)
            self.assertEqual(bad_resp.code, ErrorCode.INVALID_PAYLOAD)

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

        for server, server_id in ((self.srv1, "meas-1"), (self.srv2, "meas-2")):
            tcp_port, udp_port = server.bound_ports
            with socket.create_connection(("127.0.0.1", self.dir_port), timeout=3.0) as register_sock:
                register_sock.settimeout(3.0)
                codec.send_message(
                    register_sock,
                    RegisterMessage(
                        request_id=f"restore-{server_id}",
                        server=ServerEndpoint(server_id, "127.0.0.1", tcp_port, udp_port),
                    ),
                )
                restored = codec.recv_message(register_sock)
                self.assertIsInstance(restored, DirectoryAckMessage)


if __name__ == "__main__":
    unittest.main()
