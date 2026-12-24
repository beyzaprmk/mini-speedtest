from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
import sys
from typing import Any
import uuid

from speedtest.client.discover import DiscoveryClient
from speedtest.client.runner import ExperimentSpec, MeasurementRecord, MeasurementRunner
from speedtest.protocol.messages import TestKind


def _load_config(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise ValueError("Experiment config must be a JSON object")
    return data


def _write_json(path: Path, records: list[MeasurementRecord]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = [r.to_dict() for r in records]
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def _write_csv(path: Path, records: list[MeasurementRecord]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [r.to_dict() for r in records]
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fieldnames = list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Mini-Speedtest Client & Experiment Runner")
    parser.add_argument("--config", type=Path, default=None, help="Path to experiment JSON config")
    parser.add_argument("--directory-host", default="127.0.0.1")
    parser.add_argument("--directory-port", type=int, default=5000)
    parser.add_argument("--server-id", default=None)
    parser.add_argument("--repeats", type=int, default=None)
    parser.add_argument("--out-json", type=Path, default=Path("results/run.json"))
    parser.add_argument("--out-csv", type=Path, default=Path("results/run.csv"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = _load_config(args.config) if args.config else {}

    dir_host = str(cfg.get("directory_host", args.directory_host))
    dir_port = int(cfg.get("directory_port", args.directory_port))
    preferred_id = cfg.get("server_id", args.server_id)
    repeats = int(args.repeats if args.repeats is not None else cfg.get("repeats", 1))

    discovery = DiscoveryClient(directory_addr=(dir_host, dir_port))
    endpoint = discovery.discover_and_select(preferred_id=preferred_id)
    runner = MeasurementRunner(endpoint)

    scenarios = cfg.get("scenarios")
    if not scenarios:
        scenarios = [
            {"kind": "DOWNLOAD", "payload_bytes": 1_048_576, "seed": 42},
            {"kind": "UPLOAD", "payload_bytes": 1_048_576, "seed": 42},
            {"kind": "UDP", "probe_count": 20, "probe_timeout_ms": 500, "drop_prob": 0.0, "delay_ms": 0.0, "seed": 42},
        ]

    run_id = str(cfg.get("run_id", f"run-{uuid.uuid4().hex[:8]}"))
    records: list[MeasurementRecord] = []

    for rep in range(repeats):
        for sc in scenarios:
            kind = TestKind(str(sc["kind"]).upper())
            base_seed = sc.get("seed")
            seed = None if base_seed is None else int(base_seed) + rep
            spec = ExperimentSpec(
                run_id=run_id,
                repeat_idx=rep,
                server_id=endpoint.server_id,
                kind=kind,
                payload_bytes=int(sc.get("payload_bytes", 1_048_576)),
                probe_count=int(sc.get("probe_count", 50)),
                probe_timeout_ms=int(sc.get("probe_timeout_ms", 500)),
                probe_interval_ms=int(sc.get("probe_interval_ms", 10)),
                drop_prob=float(sc.get("drop_prob", 0.0)),
                delay_ms=float(sc.get("delay_ms", 0.0)),
                seed=seed,
            )
            records.append(runner.run_spec(spec))

    _write_json(args.out_json, records)
    _write_csv(args.out_csv, records)
    print(f"Completed {len(records)} measurements -> {args.out_json}, {args.out_csv}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
