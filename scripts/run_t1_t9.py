"""Runs the automated tests behind scenarios T1-T8 on this machine.

T9 needs two physical machines, so it is run by hand; see README.md.
"""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    src_path = str(root / "src")
    current_path = env.get("PYTHONPATH")
    env["PYTHONPATH"] = src_path if not current_path else os.pathsep.join((src_path, current_path))
    command = [
        sys.executable,
        "-m",
        "unittest",
        "discover",
        "-s",
        str(root / "tests"),
        "-v",
    ]
    code = subprocess.run(command, cwd=root, env=env, check=False).returncode
    print("T9 (two physical machines) is not covered here; see README.md.")
    return code


if __name__ == "__main__":
    sys.exit(main())