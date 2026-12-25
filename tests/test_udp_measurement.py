from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import socket
import threading
import time
import unittest

from helpers import LOCALHOST, measure, running_server
from speedtest.client.udp_prober import run_probes
from speedtest.measurement.sessions import SessionStore
from speedtest.measurement.udp_responder import LossDelayPolicy
from speedtest.net.timeouts import TimeoutConfig
from speedtest.protocol.messages import TestKind
from speedtest.protocol.udp_packet import KIND_REPLY, UdpPacket


class SimulatedLossTests(unittest.TestCase):
    def test_seeded_loss_is_partial_and_reproducible(self) -> None:
        with running_server() as (_, endpoint):
            def losses(seed: int) -> float:
                return measure(
                    endpoint, TestKind.UDP, probe_count=100, probe_timeout_ms=20, drop_prob=20.0, seed=seed
                ).loss_pct

            for seed in (42, 43):
                loss = losses(seed)
                self.assertGreater(loss, 5.0)
                self.assertLess(loss, 40.0)
            self.assertEqual(losses(42), losses(42))

    def test_concurrent_tests_keep_their_own_loss_pattern(self) -> None:
        with running_server() as (_, endpoint), ThreadPoolExecutor(3) as pool:
            def loss(_: int) -> float:
                return measure(
                    endpoint, TestKind.UDP, probe_count=60, probe_timeout_ms=40, drop_prob=20.0, seed=7
                ).loss_pct

            alone = loss(0)
            self.assertEqual(list(pool.map(loss, range(3))), [alone] * 3)

    def test_server_setting_applies_unless_client_overrides_it(self) -> None:
        with running_server(loss_policy=LossDelayPolicy(drop_prob=100.0)) as (_, endpoint):
            default = measure(endpoint, TestKind.UDP, probe_count=3, probe_timeout_ms=30)
            self.assertEqual((default.loss_pct, default.rtt_avg_ms), (100.0, None))
            override = measure(endpoint, TestKind.UDP, probe_count=3, drop_prob=0.0)
            self.assertEqual(override.loss_pct, 0.0)


class SimulatedDelayTests(unittest.TestCase):
    def test_late_replies_are_never_counted_for_a_later_probe(self) -> None:
        with running_server() as (_, endpoint):
            record = measure(endpoint, TestKind.UDP, probe_count=20, probe_timeout_ms=50, delay_ms=100.0)
        self.assertTrue(record.ok)
        self.assertEqual((record.timely_replies, record.loss_pct), (0, 100.0))
        self.assertGreater(record.late_replies_ignored, 0)

    def test_delayed_replies_reach_the_right_client(self) -> None:
        with running_server() as (_, endpoint), ThreadPoolExecutor(4) as pool:
            records = list(
                pool.map(lambda _: measure(endpoint, TestKind.UDP, probe_count=8, delay_ms=50.0), range(4))
            )
        for record in records:
            self.assertEqual((record.timely_replies, record.late_replies_ignored), (8, 0))
            self.assertGreaterEqual(record.rtt_min_ms, 50.0)

    def test_session_outlives_control_timeout_while_probing(self) -> None:
        timeouts = TimeoutConfig(control_s=0.3)
        with running_server(timeouts=timeouts) as (_, endpoint):
            record = measure(endpoint, TestKind.UDP, probe_count=10, delay_ms=100.0)
        self.assertTrue(record.ok, record.error)
        self.assertEqual(record.loss_pct, 0.0)


class UdpRobustnessTests(unittest.TestCase):
    def test_duplicate_and_out_of_range_probes_are_rejected(self) -> None:
        sessions = SessionStore()
        session_id = sessions.create((LOCALHOST, 1)).session_id
        self.assertFalse(sessions.record_udp_probe(session_id, 0))  # no test active
        for _ in range(2):  # a new test accepts the same numbers again
            sessions.set_udp_window(session_id, 2)
            accepted = [sessions.record_udp_probe(session_id, seq) for seq in (0, 0, 2, 1)]
            self.assertEqual(accepted, [True, False, False, True])
            self.assertEqual(sessions.get(session_id).udp_received_probes, 2)

    def test_malformed_datagrams_do_not_stop_the_responder(self) -> None:
        with running_server() as (_, endpoint):
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                for data in (b"", b"\x01", b"\xff" * 20 + b"\x01", b"\x00" * 20 + b"\x01", b"\xff" * 2000):
                    sock.sendto(data, (LOCALHOST, endpoint.udp_port))
            self.assertEqual(measure(endpoint, TestKind.UDP, probe_count=5).loss_pct, 0.0)

    def test_server_stopping_mid_test_is_reported_as_failure(self) -> None:
        with running_server() as (server, endpoint):
            threading.Timer(0.3, server.shutdown).start()
            start = time.monotonic()
            record = measure(endpoint, TestKind.UDP, probe_count=30, probe_timeout_ms=60, delay_ms=40.0)
            self.assertLess(time.monotonic() - start, 5.0)
        self.assertFalse(record.ok)
        self.assertIn("connection lost", record.error)
        self.assertEqual(record.probes_sent, 30)

    def test_unrelated_datagrams_do_not_extend_the_deadline(self) -> None:
        stop = threading.Event()
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as fake:
            fake.bind((LOCALHOST, 0))
            fake.settimeout(2.0)

            def flood() -> None:
                _, addr = fake.recvfrom(4096)
                noise = [
                    b"garbage",
                    UdpPacket("other", 0, KIND_REPLY).pack(),  # other session
                    UdpPacket("mine", 99, KIND_REPLY).pack(),  # other probe
                ]
                while not stop.is_set():
                    for data in noise:
                        fake.sendto(data, addr)
                    time.sleep(0.002)

            thread = threading.Thread(target=flood)
            thread.start()
            try:
                stats = run_probes(fake.getsockname(), "mine", count=1, timeout_s=0.2)
            finally:
                stop.set()
                thread.join()
        self.assertEqual((stats.sent, stats.timely, stats.loss_pct), (1, 0, 100.0))
        self.assertGreater(stats.late_replies_ignored, 0)
        self.assertGreaterEqual(stats.elapsed_s, 0.2)
        self.assertLess(stats.elapsed_s, 0.35)


if __name__ == "__main__":
    unittest.main()
