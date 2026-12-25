from __future__ import annotations

import argparse
import csv
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from speedtest.client.discover import DiscoveryClient
from speedtest.client.runner import ExperimentSpec, MeasurementRecord, MeasurementRunner
from speedtest.protocol.messages import ServerEndpoint, TestKind


def _positive_int(raw: str) -> int:
    value = int(raw)
    if value <= 0:
        raise argparse.ArgumentTypeError("value must be greater than zero")
    return value


def _run_clients(
    endpoint: ServerEndpoint,
    *,
    experiment: str,
    repeat_idx: int,
    kind: TestKind,
    client_count: int,
    payload_bytes: int,
    probe_count: int,
    probe_timeout_ms: int,
    drop_prob: float,
    delay_ms: float,
    seed: int,
    connect_timeout_s: float,
    transfer_timeout_s: float,
) -> list[dict[str, Any]]:
    def run_one(client_idx: int) -> dict[str, Any]:
        runner = MeasurementRunner(
            endpoint,
            client_id=f"{experiment.lower()}-{repeat_idx}-{client_idx}",
            connect_timeout_s=connect_timeout_s,
            transfer_timeout_s=transfer_timeout_s,
        )
        spec = ExperimentSpec(
            run_id=experiment,
            repeat_idx=repeat_idx,
            server_id=endpoint.server_id,
            kind=kind,
            payload_bytes=payload_bytes,
            probe_count=probe_count,
            probe_timeout_ms=probe_timeout_ms,
            probe_interval_ms=0,
            drop_prob=drop_prob,
            delay_ms=delay_ms,
            seed=seed,
        )
        record = runner.run_spec(spec)
        row = record.to_dict()
        row.update(
            {
                "experiment": experiment,
                "client_count": client_count,
                "payload_bytes": payload_bytes,
                "probe_timeout_ms": probe_timeout_ms,
                "client_idx": client_idx,
            }
        )
        return row

    with ThreadPoolExecutor(max_workers=client_count, thread_name_prefix="experiment-client") as pool:
        return list(pool.map(run_one, range(client_count)))


def _make_group_key(row: dict[str, Any]) -> tuple[Any, ...]:
    return (
        row["experiment"],
        row["server_id"],
        row["kind"],
        row["client_count"],
        row["payload_bytes"],
        row["drop_prob"],
        row["delay_ms"],
        row["probe_timeout_ms"],
    )


def _summarize(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_group: dict[tuple[Any, ...], dict[int, list[dict[str, Any]]]] = {}
    for row in records:
        by_repeat = by_group.setdefault(_make_group_key(row), {})
        by_repeat.setdefault(int(row["repeat_idx"]), []).append(row)

    summaries: list[dict[str, Any]] = []
    for key, repeats in by_group.items():
        per_repeat = []
        for rows in repeats.values():
            rtts = [float(row["rtt_avg_ms"]) for row in rows if row["rtt_avg_ms"] is not None]
            losses = [float(row["loss_pct"]) for row in rows if row["loss_pct"] is not None]
            per_repeat.append(
                {
                    "success_pct": 100.0 * sum(bool(row["ok"]) for row in rows) / len(rows),
                    "throughput_mbps": sum(float(row["throughput_mbps"]) for row in rows),
                    "loss_pct": sum(losses) / len(losses) if losses else None,
                    "rtt_avg_ms": sum(rtts) / len(rtts) if rtts else None,
                    "elapsed_s": max(float(row["elapsed_s"]) for row in rows),
                }
            )

        def average(field: str) -> float | None:
            values = [float(sample[field]) for sample in per_repeat if sample[field] is not None]
            return sum(values) / len(values) if values else None

        summaries.append(
            {
                "experiment": key[0],
                "server_id": key[1],
                "kind": key[2],
                "client_count": key[3],
                "payload_bytes": key[4],
                "drop_prob": key[5],
                "delay_ms": key[6],
                "probe_timeout_ms": key[7],
                "repeat_count": len(per_repeat),
                "success_pct": average("success_pct"),
                "avg_throughput_mbps": average("throughput_mbps"),
                "avg_loss_pct": average("loss_pct"),
                "avg_rtt_ms": average("rtt_avg_ms"),
                "avg_elapsed_s": average("elapsed_s"),
            }
        )
    return summaries


def _write_outputs(
    json_path: Path,
    csv_path: Path,
    records: list[dict[str, Any]],
    summaries: list[dict[str, Any]],
) -> None:
    json_path.parent.mkdir(parents=True, exist_ok=True)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.write_text(
        json.dumps({"records": records, "averages": summaries}, indent=2),
        encoding="utf-8",
    )
    if summaries:
        with csv_path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(summaries[0]))
            writer.writeheader()
            writer.writerows(summaries)
    else:
        csv_path.write_text("", encoding="utf-8")


def _print_table(summaries: list[dict[str, Any]]) -> None:
    headers = ("Experiment", "Kind", "Clients", "Payload", "Drop%", "Delay", "Timeout", "Mbps", "Loss%", "RTT ms")
    print(" | ".join(headers))
    for row in summaries:
        values = (
            row["experiment"],
            row["kind"],
            str(row["client_count"]),
            str(row["payload_bytes"]),
            str(row["drop_prob"]),
            str(row["delay_ms"]),
            str(row["probe_timeout_ms"]),
            "n/a" if row["avg_throughput_mbps"] is None else f'{row["avg_throughput_mbps"]:.3f}',
            "n/a" if row["avg_loss_pct"] is None else f'{row["avg_loss_pct"]:.2f}',
            "n/a" if row["avg_rtt_ms"] is None else f'{row["avg_rtt_ms"]:.3f}',
        )
        print(" | ".join(values))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run E1-E3 Mini-Speedtest experiments")
    parser.add_argument("--directory-host", default="127.0.0.1")
    parser.add_argument("--directory-port", type=int, default=5000)
    parser.add_argument("--server-id", default=None)
    parser.add_argument("--repeats", type=_positive_int, default=3)
    parser.add_argument("--probe-count", type=_positive_int, default=100)
    parser.add_argument("--seed", type=int, default=42, help="Base seed for repeatable UDP impairment")
    parser.add_argument("--connect-timeout", type=float, default=5.0)
    parser.add_argument("--transfer-timeout", type=float, default=30.0)
    parser.add_argument("--out-json", type=Path, default=Path("results/experiments.json"))
    parser.add_argument("--out-csv", type=Path, default=Path("results/experiments-averages.csv"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    discovery = DiscoveryClient((args.directory_host, args.directory_port))
    endpoint = discovery.discover_and_select(preferred_id=args.server_id)
    base_seed = args.seed
    records: list[dict[str, Any]] = []

    def run_case(
        experiment: str,
        repeat_idx: int,
        kind: TestKind,
        *,
        client_count: int = 1,
        payload_bytes: int = 0,
        drop_prob: float = 0.0,
        delay_ms: float = 0.0,
        probe_timeout_ms: int = 500,
    ) -> None:
        records.extend(
            _run_clients(
                endpoint,
                experiment=experiment,
                repeat_idx=repeat_idx,
                kind=kind,
                client_count=client_count,
                payload_bytes=payload_bytes,
                probe_count=args.probe_count,
                probe_timeout_ms=probe_timeout_ms,
                drop_prob=drop_prob,
                delay_ms=delay_ms,
                seed=base_seed + repeat_idx,
                connect_timeout_s=args.connect_timeout,
                transfer_timeout_s=args.transfer_timeout,
            )
        )

    for size_bytes in (1_000_000, 10_000_000):
        for client_count in (1, 3):
            for kind in (TestKind.DOWNLOAD, TestKind.UPLOAD):
                for repeat_idx in range(args.repeats):
                    run_case(
                        "E1",
                        repeat_idx,
                        kind,
                        client_count=client_count,
                        payload_bytes=size_bytes,
                    )

    for drop_prob in (0.0, 10.0, 20.0):
        for repeat_idx in range(args.repeats):
            run_case(
                "E2",
                repeat_idx,
                TestKind.UDP,
                drop_prob=drop_prob,
            )

    for delay_ms in (0.0, 100.0):
        for probe_timeout_ms in (50, 500):
            for repeat_idx in range(args.repeats):
                run_case(
                    "E3",
                    repeat_idx,
                    TestKind.UDP,
                    delay_ms=delay_ms,
                    probe_timeout_ms=probe_timeout_ms,
                )

    summaries = _summarize(records)
    _write_outputs(args.out_json, args.out_csv, records, summaries)
    _print_table(summaries)
    print(f"\nWrote {len(records)} client measurements and {len(summaries)} averages.")
    print(f"JSON: {args.out_json}\nCSV averages: {args.out_csv}")
    return 0


if __name__ == "__main__":
    sys.exit(main())