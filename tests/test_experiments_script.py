from __future__ import annotations

import csv
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from helpers import LOCALHOST, running_directory, running_server

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "run_experiments.py"


class ExperimentScriptTests(unittest.TestCase):
    def setUp(self) -> None:
        self.port = self.enterContext(running_directory())
        self.enterContext(running_server("meas-1", self.port))
        self.out = Path(self.enterContext(tempfile.TemporaryDirectory())) / "out"

    def run_script(self, *args: object) -> subprocess.CompletedProcess[str]:
        command = [sys.executable, SCRIPT, "--directory-host", LOCALHOST, "--directory-port", self.port, "--out-dir", self.out, *args]
        return subprocess.run([str(c) for c in command], capture_output=True, text=True, timeout=60)

    def test_refuses_a_server_on_the_same_machine(self) -> None:
        result = self.run_script()
        self.assertEqual(result.returncode, 2)
        self.assertIn("two physical machines", result.stderr)
        self.assertFalse(self.out.exists())

    def test_dry_run_covers_every_configuration(self) -> None:
        result = self.run_script("--allow-same-machine", "--repeats", 1, "--sizes", 100_000, "--probes", 4)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

        with (self.out / "runs.csv").open(newline="") as fh:
            rows = list(csv.DictReader(fh))
        count = {name: sum(r["experiment"] == name for r in rows) for name in ("E1", "E2", "E3")}
        self.assertEqual(count, {"E1": 8, "E2": 3, "E3": 4})  # E1: 2 directions x (1 + 3 clients)
        loss = {r["config"]: float(r["loss_pct"]) for r in rows if r["experiment"] == "E3"}
        self.assertEqual(loss["100 ms delay, 50 ms timeout"], 100.0)
        self.assertEqual(loss["100 ms delay, 500 ms timeout"], 0.0)

        self.assertTrue(json.loads((self.out / "results.json").read_text())["setup"]["same_machine"])
        self.assertIn("Not valid for the report", (self.out / "summary.md").read_text())

        again = self.run_script("--allow-same-machine")
        self.assertEqual(again.returncode, 2)
        self.assertIn("already contains results", again.stderr)


if __name__ == "__main__":
    unittest.main()
