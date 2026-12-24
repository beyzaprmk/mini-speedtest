from __future__ import annotations

import csv
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest

from speedtest.directory.server import DirectoryServer
from speedtest.measurement.server import MeasurementServer
from speedtest.measurement.udp_responder import LossDelayPolicy


def _wait_for_ports(getter, timeout_s: float = 3.0) -> None:
    ev = threading.Event()
    for _ in range(int(timeout_s / 0.02)):
        val = getter()
        if isinstance(val, tuple):
            if all(p != 0 for p in val):
                return
        elif val != 0:
            return
        ev.wait(0.02)


class ClientEndToEndTests(unittest.TestCase):
    def setUp(self) -> None:
        self.dir_server = DirectoryServer(host="127.0.0.1", port=0, max_workers=8)
        self.dir_thread = threading.Thread(target=self.dir_server.serve_forever, daemon=True)
        self.dir_thread.start()
        _wait_for_ports(lambda: self.dir_server.bound_address[1])
        _, self.dir_port = self.dir_server.bound_address

        self.meas_server = MeasurementServer(
            host="127.0.0.1",
            tcp_port=0,
            udp_port=0,
            server_id="meas-e2e-1",
            advertise_host="127.0.0.1",
            directory_addr=("127.0.0.1", self.dir_port),
            loss_policy=LossDelayPolicy(drop_prob=0.0, delay_ms=0.0, seed=42),
        )
        self.meas_thread = threading.Thread(target=self.meas_server.serve_forever, daemon=True)
        self.meas_thread.start()
        _wait_for_ports(lambda: self.meas_server.bound_ports)

    def tearDown(self) -> None:
        self.meas_server.shutdown()
        self.meas_thread.join(timeout=3.0)
        self.dir_server.shutdown()
        self.dir_thread.join(timeout=3.0)

    def test_cli_runs_local_config_and_writes_json_csv(self) -> None:
        repo_root = Path(__file__).resolve().parents[1]
        base_cfg_path = repo_root / "configs" / "local.json"
        self.assertTrue(base_cfg_path.is_file(), f"Missing {base_cfg_path}")

        cfg = json.loads(base_cfg_path.read_text(encoding="utf-8"))
        cfg["directory_host"] = "127.0.0.1"
        cfg["directory_port"] = self.dir_port
        cfg["repeats"] = 1
        # Keep payload sizes small for fast CI/local e2e verification.
        for sc in cfg.get("scenarios", []):
            if sc.get("kind") in ("DOWNLOAD", "UPLOAD"):
                sc["payload_bytes"] = 65536
            elif sc.get("kind") == "UDP":
                sc["probe_count"] = 5

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            cfg_file = tmp_dir / "local_e2e.json"
            out_json = tmp_dir / "result.json"
            out_csv = tmp_dir / "result.csv"
            cfg_file.write_text(json.dumps(cfg), encoding="utf-8")

            env = dict(**__import__("os").environ)
            env["PYTHONPATH"] = str(repo_root / "src")

            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "speedtest.client.cli",
                    "--config",
                    str(cfg_file),
                    "--out-json",
                    str(out_json),
                    "--out-csv",
                    str(out_csv),
                ],
                cwd=str(repo_root),
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(proc.returncode, 0, msg=f"CLI failed:\nSTDOUT:{proc.stdout}\nSTDERR:{proc.stderr}")

            self.assertTrue(out_json.is_file())
            self.assertTrue(out_csv.is_file())

            records = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(len(records), 3)
            self.assertEqual([r["kind"] for r in records], ["DOWNLOAD", "UPLOAD", "UDP"])
            self.assertTrue(all(r["ok"] is True for r in records))
            self.assertTrue(all(r["server_id"] == "meas-e2e-1" for r in records))

            with out_csv.open("r", encoding="utf-8", newline="") as fh:
                rows = list(csv.DictReader(fh))
            self.assertEqual(len(rows), 3)
            self.assertEqual([row["kind"] for row in rows], ["DOWNLOAD", "UPLOAD", "UDP"])


if __name__ == "__main__":
    unittest.main()
