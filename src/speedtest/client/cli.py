from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
import sys
from typing import Any
import uuid

from speedtest.client.comparator import ParallelComparator
from speedtest.client.discover import DiscoveryClient
from speedtest.client.runner import ExperimentSpec, MeasurementRecord, MeasurementRunner
from speedtest.protocol.messages import ServerEndpoint, TestKind


def _positive_float(raw: str) -> float:
    value = float(raw)
    if value <= 0.0:
        raise argparse.ArgumentTypeError("value must be greater than zero")
    return value


def _probe_timeout(raw: str) -> int:
    value = int(raw)
    if value < 1 or value > 60_000:
        raise argparse.ArgumentTypeError("probe timeout must be between 1 and 60000 ms")
    return value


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
    parser.add_argument("--server-id", action="append", default=None, help="Target server ID; repeat for comparison")
    parser.add_argument("--compare", action="store_true", help="Compare all discovered servers concurrently")
    parser.add_argument("--repeats", type=int, default=None)
    parser.add_argument("--connect-timeout", type=_positive_float, default=None, help="Connect timeout in seconds")
    parser.add_argument("--transfer-timeout", type=_positive_float, default=None, help="TCP transfer timeout in seconds")
    parser.add_argument("--probe-timeout-ms", type=_probe_timeout, default=None, help="UDP probe deadline in milliseconds")
    parser.add_argument("--out-json", type=Path, default=Path("results/run.json"))
    parser.add_argument("--out-csv", type=Path, default=Path("results/run.csv"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    cfg = _load_config(args.config) if args.config else {}

    dir_host = str(cfg.get("directory_host", args.directory_host))
    dir_port = int(cfg.get("directory_port", args.directory_port))
    repeats = int(args.repeats if args.repeats is not None else cfg.get("repeats", 1))
    connect_timeout_s = float(
        args.connect_timeout if args.connect_timeout is not None else cfg.get("connect_timeout_s", 5.0)
    )
    transfer_timeout_s = float(
        args.transfer_timeout if args.transfer_timeout is not None else cfg.get("transfer_timeout_s", 20.0)
    )
    global_probe_timeout_ms = (
        args.probe_timeout_ms
        if args.probe_timeout_ms is not None
        else cfg.get("probe_timeout_ms")
    )

    discovery = DiscoveryClient(directory_addr=(dir_host, dir_port))
    servers = discovery.discover()
    configured_ids = args.server_id
    if configured_ids is None:
        configured_ids = cfg.get("server_ids")
    if isinstance(configured_ids, str):
        configured_ids = [configured_ids]
    if configured_ids is not None and (
        not isinstance(configured_ids, list) or not all(isinstance(item, str) for item in configured_ids)
    ):
        raise ValueError("server_ids must be a list of server ID strings")

    if configured_ids:
        endpoints: list[ServerEndpoint] = []
        for server_id in configured_ids:
            endpoint = next((server for server in servers if server.server_id == server_id), None)
            if endpoint is None:
                raise ValueError(f"server_id not found in Directory: {server_id}")
            endpoints.append(endpoint)
    elif args.compare:
        endpoints = list(servers)
    else:
        preferred_id = cfg.get("server_id")
        endpoint = discovery.discover_and_select(preferred_id=preferred_id)
        endpoints = [endpoint]

    if args.compare and len(endpoints) < 2:
        print("--compare requires at least two discovered servers", file=sys.stderr)
        return 2
    if len(endpoints) > 1 and len({endpoint.server_id for endpoint in endpoints}) != len(endpoints):
        raise ValueError("server IDs for comparison must be unique")

    scenarios = cfg.get("scenarios")
    if not scenarios:
        scenarios = [
            {"kind": "DOWNLOAD", "payload_bytes": 1_048_576, "seed": 42},
            {"kind": "UPLOAD", "payload_bytes": 1_048_576, "seed": 42},
            {"kind": "UDP", "probe_count": 20, "probe_timeout_ms": 500, "drop_prob": 0.0, "delay_ms": 0.0, "seed": 42},
        ]

    run_id = str(cfg.get("run_id", f"run-{uuid.uuid4().hex[:8]}"))
    specs: list[ExperimentSpec] = []

    for rep in range(repeats):
        for sc in scenarios:
            kind = TestKind(str(sc["kind"]).upper())
            base_seed = sc.get("seed")
            seed = None if base_seed is None else int(base_seed) + rep
            probe_timeout_ms = (
                global_probe_timeout_ms
                if global_probe_timeout_ms is not None
                else sc.get("probe_timeout_ms", 500)
            )
            specs.append(
                ExperimentSpec(
                    run_id=run_id,
                    repeat_idx=rep,
                    server_id=endpoints[0].server_id,
                    kind=kind,
                    payload_bytes=int(sc.get("payload_bytes", 1_048_576)),
                    probe_count=int(sc.get("probe_count", 50)),
                    probe_timeout_ms=int(probe_timeout_ms),
                    probe_interval_ms=int(sc.get("probe_interval_ms", 10)),
                    drop_prob=float(sc.get("drop_prob", 0.0)),
                    delay_ms=float(sc.get("delay_ms", 0.0)),
                    seed=seed,
                )
            )

    if len(endpoints) > 1:
        records = ParallelComparator(
            connect_timeout_s=connect_timeout_s,
            transfer_timeout_s=transfer_timeout_s,
        ).run(tuple(endpoints), tuple(specs))
    else:
        runner = MeasurementRunner(
            endpoints[0],
            connect_timeout_s=connect_timeout_s,
            transfer_timeout_s=transfer_timeout_s,
        )
        records = [runner.run_spec(specs_item) for specs_item in specs]

    _write_json(args.out_json, records)
    _write_csv(args.out_csv, records)
    print(f"Completed {len(records)} measurements -> {args.out_json}, {args.out_csv}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
