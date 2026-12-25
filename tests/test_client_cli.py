from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from helpers import LOCALHOST, running_directory, running_server, unused_tcp_port
from speedtest.client import cli
from speedtest.measurement.registrar import DirectoryRegistrar
from speedtest.protocol.messages import ServerEndpoint


def run_cli(*args: object) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        try:
            code = cli.main([str(a) for a in args])
        except SystemExit as exc:  # argparse
            code = int(exc.code or 0)
    return code, out.getvalue(), err.getvalue()


class ClientCliTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory_port = self.enterContext(running_directory())
        self.base = ("--directory-port", self.directory_port)

    def add_server(self, server_id: str) -> None:
        self.enterContext(running_server(server_id, self.directory_port))

    def add_dead_server(self, server_id: str) -> None:
        endpoint = ServerEndpoint(server_id, LOCALHOST, unused_tcp_port(), 9)
        self.assertTrue(DirectoryRegistrar((LOCALHOST, self.directory_port), endpoint).register())

    def test_list(self) -> None:
        self.assertIn("0 registered", run_cli(*self.base, "--list")[1])
        self.add_server("meas-1")
        code, out, _ = run_cli(*self.base, "--list")
        self.assertEqual(code, 0)
        self.assertIn("meas-1", out)

    def test_single_test_with_options_on_selected_server(self) -> None:
        self.add_server("meas-1")
        self.add_server("meas-2")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "r.json"
            code, out, _ = run_cli(*self.base, "--server", "meas-2", "--test", "upload", "--size", 12345, "--repeats", 2, "--out-json", path)
            records = json.loads(path.read_text())
        self.assertEqual(code, 0, out)
        self.assertEqual([(r["server_id"], r["kind"], r["bytes_transferred"]) for r in records], [("meas-2", "UPLOAD", 12345)] * 2)
        self.assertIn("12,345 bytes", out)

    def test_udp_options(self) -> None:
        self.add_server("meas-1")
        code, out, _ = run_cli(*self.base, "--test", "udp", "--probes", 4, "--probe-timeout", 20, "--probe-interval", 0, "--delay", 60)
        self.assertEqual(code, 0, out)
        self.assertIn("sent 4, timely 0, unsuccessful 4, loss 100.0%, RTT unavailable", out)

    def test_interactive_selection(self) -> None:
        self.add_server("meas-1")
        self.add_server("meas-2")
        with mock.patch("sys.stdin.isatty", return_value=True, create=True), mock.patch("builtins.input", side_effect=["9", "2"]):
            code, out, _ = run_cli(*self.base, "--test", "download", "--size", 1000)
        self.assertEqual(code, 0, out)
        self.assertIn("[meas-2]", out)

    def test_compare_keeps_results_separate_and_survives_a_dead_server(self) -> None:
        self.add_server("meas-1")
        self.add_dead_server("dead")
        self.add_server("meas-2")
        code, out, _ = run_cli(*self.base, "--compare", "--size", 5000, "--probes", 3)
        self.assertEqual(code, 1)
        sections = {part.split("]")[0]: part for part in out.split("\n[")[1:]}
        self.assertEqual(set(sections), {"meas-1", "dead", "meas-2"})
        self.assertEqual(sections["dead"].count("FAILED"), 3)
        for healthy in ("meas-1", "meas-2"):
            self.assertNotIn("FAILED", sections[healthy])
            self.assertIn("5,000 bytes", sections[healthy])
            self.assertIn("loss 0.0%", sections[healthy])

    def test_problems_are_reported_without_traceback(self) -> None:
        for args, expected in (
            (("--directory-port", unused_tcp_port()), "Failed to query Directory"),
            (self.base, "No measurement servers"),
            ((*self.base, "--config", "/does/not/exist.json"), "Cannot read config"),
        ):
            code, _, err = run_cli(*args)
            self.assertEqual(code, 2)
            self.assertIn(expected, err)
        self.add_server("meas-1")
        for args, expected in (
            (("--server", "nope"), "not found"),
            (("--compare",), "at least two"),
            (("--compare", "meas-1", "nope"), "Not registered: nope"),
        ):
            code, _, err = run_cli(*self.base, *args)
            self.assertEqual(code, 2)
            self.assertIn(expected, err)

    def test_invalid_option_values_are_rejected(self) -> None:
        for args in (
            ("--size", 0), ("--size", "abc"), ("--probes", -1), ("--probe-timeout", 0), ("--timeout", 0),
            ("--timeout", "nan"), ("--drop-prob", 101), ("--test", "ping"), ("--list", "--compare"),
            ("--config", "x.json", "--size", 5),
        ):  # fmt: skip
            with self.subTest(args=args):
                self.assertEqual(run_cli(*self.base, *args)[0], 2)


if __name__ == "__main__":
    unittest.main()
