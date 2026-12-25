#!/usr/bin/env python3
"""Runs the required experiments E1-E3 (assignment section 7.1).

Run this on the client machine while the Directory Server and the Measurement
Server under test are running. The server must be on a different physical machine:

    python3 scripts/run_experiments.py --directory-host 192.168.1.10 --server meas-1

Start the server without --drop-prob/--delay-ms; the script requests the
simulated loss and delay for each test itself. Output, in --out-dir:

    runs.csv      every individual run
    results.json  the same runs plus the setup (machines, parameters)
    summary.md    tables of means and standard deviations for the report
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import csv
from datetime import datetime
import json
import multiprocessing as mp
from pathlib import Path
import platform
import queue
import socket
import statistics
import sys
import threading
import time
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from speedtest.client.discover import DiscoveryClient, DiscoveryError  # noqa: E402
from speedtest.client.runner import ExperimentSpec, MeasurementRunner, failed_record  # noqa: E402
from speedtest.protocol.messages import ServerEndpoint, TestKind  # noqa: E402

E1_CLIENTS = (1, 3)
E2_LOSS_PCT = (0.0, 10.0, 20.0)
E2_TIMEOUT_MS = 500
E3_DELAY_MS = (0.0, 100.0)
E3_TIMEOUT_MS = (50, 500)
START_TIMEOUT_S = 30.0

Row = dict[str, Any]


def _client_process(
    endpoint: ServerEndpoint,
    spec: ExperimentSpec,
    client: int,
    barrier: Any,
    results: Any,
    transfer_timeout_s: float,
) -> None:
    """One client. All clients request their transfer at the same moment."""
    started: list[float] = []

    def wait_for_others() -> None:
        barrier.wait(START_TIMEOUT_S)
        started.append(time.perf_counter())

    try:
        barrier.wait(START_TIMEOUT_S)  # every process is up; now connect
        record = MeasurementRunner(
            endpoint, client_id=f"exp-{client}", transfer_timeout_s=transfer_timeout_s
        ).run_spec(spec, before_test=wait_for_others)
    except threading.BrokenBarrierError:
        record = failed_record(spec, "another client could not start")
    if not started:
        barrier.abort()  # do not leave the other clients waiting
    results.put((client, started[0] if started else None, record.to_dict()))


def run_concurrent_transfers(
    endpoint: ServerEndpoint,
    spec: ExperimentSpec,
    clients: int,
    transfer_timeout_s: float,
) -> tuple[list[dict[str, Any]], float | None]:
    """Returns one record per client and the overlap of their transfers in percent.

    Clients are separate processes, as the assignment requires, so they do not
    compete for one Python interpreter either.
    """
    barrier = mp.Barrier(clients)
    results: Any = mp.Queue()
    processes = [
        mp.Process(target=_client_process, args=(endpoint, spec, i, barrier, results, transfer_timeout_s))
        for i in range(clients)
    ]
    for process in processes:
        process.start()

    outcomes: dict[int, tuple[float | None, dict[str, Any]]] = {}
    while len(outcomes) < clients:
        try:
            client, start, record = results.get(timeout=1.0)
            outcomes[client] = (start, record)
        except queue.Empty:
            if not any(p.is_alive() for p in processes) and results.empty():
                break
    for process in processes:
        process.join()

    lost = failed_record(spec, "client process ended without a result").to_dict()
    ordered = [outcomes.get(i, (None, lost)) for i in range(clients)]
    records = [record for _, record in ordered]
    if clients < 2 or not all(record["ok"] for record in records):
        return records, None
    # perf_counter reads one system-wide clock, so processes can be compared.
    spans = [(start, start + record["elapsed_s"]) for start, record in ordered if start is not None]
    common = min(end for _, end in spans) - max(start for start, _ in spans)
    longest = max(end - start for start, end in spans)
    return records, max(0.0, 100.0 * common / longest) if longest > 0 else 0.0


def _report(row: Row) -> None:
    if not row["ok"]:
        value = f"FAILED: {row['error']}"
    elif row["kind"] == "UDP":
        rtt = "unavailable" if row["rtt_avg_ms"] is None else f"{row['rtt_avg_ms']:.2f} ms"
        value = f"loss {row['loss_pct']:.1f}%, average RTT {rtt}"
    else:
        value = f"{row['throughput_mbps']:.1f} Mbps"
        if row["overlap_pct"] is not None:
            value += f" (overlap {row['overlap_pct']:.0f}%)"
    print(f"  {row['config']}, run {row['run']}, client {row['client']}: {value}", flush=True)


def _row(experiment: str, config: str, run: int, record: dict[str, Any], **extra: Any) -> Row:
    row = {"experiment": experiment, "config": config, "run": run, "client": 1, "clients": 1}
    row.update(payload_bytes=None, probe_timeout_ms=None, overlap_pct=None)
    row.update(extra)
    row.update({k: v for k, v in record.items() if k not in ("run_id", "repeat_idx")})
    _report(row)
    return row


def run_e1(endpoint: ServerEndpoint, args: argparse.Namespace) -> list[Row]:
    rows = []
    for size in args.sizes:
        for clients in E1_CLIENTS:
            for kind in (TestKind.UPLOAD, TestKind.DOWNLOAD):
                config = f"{kind.value.lower()} {size / 1e6:g} MB, {clients} client(s)"
                for run in range(1, args.repeats + 1):
                    spec = ExperimentSpec("E1", run - 1, endpoint.server_id, kind, payload_bytes=size)
                    records, overlap = run_concurrent_transfers(endpoint, spec, clients, args.transfer_timeout)
                    rows += [
                        _row("E1", config, run, r, client=i, clients=clients, payload_bytes=size, overlap_pct=overlap)
                        for i, r in enumerate(records, start=1)
                    ]
    return rows


def _run_udp(
    experiment: str,
    configs: Sequence[tuple[str, float, float, int]],
    endpoint: ServerEndpoint,
    args: argparse.Namespace,
    base_seed: int,
) -> list[Row]:
    rows = []
    runner = MeasurementRunner(endpoint, client_id=f"exp-{experiment}")
    for index, (config, drop_prob, delay_ms, timeout_ms) in enumerate(configs):
        for run in range(1, args.repeats + 1):
            spec = ExperimentSpec(
                experiment,
                run - 1,
                endpoint.server_id,
                TestKind.UDP,
                probe_count=args.probes,
                probe_timeout_ms=timeout_ms,
                drop_prob=drop_prob,
                delay_ms=delay_ms,
                # Reproducible, but a different loss pattern in every run.
                seed=base_seed + 1000 * index + run,
            )
            rows.append(_row(experiment, config, run, runner.run_spec(spec).to_dict(), probe_timeout_ms=timeout_ms))
    return rows


def run_e2(endpoint: ServerEndpoint, args: argparse.Namespace) -> list[Row]:
    configs = [(f"{loss:g}% configured loss", loss, 0.0, E2_TIMEOUT_MS) for loss in E2_LOSS_PCT]
    return _run_udp("E2", configs, endpoint, args, args.seed)


def run_e3(endpoint: ServerEndpoint, args: argparse.Namespace) -> list[Row]:
    configs = [
        (f"{delay:g} ms delay, {timeout} ms timeout", 0.0, delay, timeout)
        for delay in E3_DELAY_MS
        for timeout in E3_TIMEOUT_MS
    ]
    return _run_udp("E3", configs, endpoint, args, args.seed + 100_000)


EXPERIMENTS = {"E1": run_e1, "E2": run_e2, "E3": run_e3}


def _mean_std(values: Sequence[float], digits: int = 2) -> str:
    if not values:
        return "unavailable"
    std = f" ± {statistics.stdev(values):.{digits}f}" if len(values) > 1 else ""
    return f"{statistics.mean(values):.{digits}f}{std}"


def _groups(rows: Sequence[Row], experiment: str) -> dict[str, list[Row]]:
    groups: dict[str, list[Row]] = {}
    for row in rows:
        if row["experiment"] == experiment:
            groups.setdefault(row["config"], []).append(row)
    return groups


def build_summary(meta: dict[str, Any], rows: Sequence[Row]) -> str:
    out = ["# Experiment results", ""]
    if meta["same_machine"]:
        out += ["> **Dry run on one machine. Not valid for the report:** E1-E3 require two physical machines.", ""]
    labels = {
        "label": "Label", "date": "Date", "client_machine": "Client machine", "client_address": "Client address",
        "server": "Measurement server", "repeats": "Runs per configuration", "probes": "Probes per UDP run",
        "seed": "Base seed",
    }  # fmt: skip
    out += [f"- {text}: {meta[key]}" for key, text in labels.items() if meta[key] is not None]
    out += ["", "Values are mean ± sample standard deviation over successful runs.", ""]

    e1 = _groups(rows, "E1")
    if e1:
        out += [
            "## E1 - TCP throughput", "",
            "| Configuration | Client | Throughput (Mbps) | Lowest overlap | Successful runs |",
            "|---|---|---|---|---|",
        ]  # fmt: skip
        for config, group in e1.items():
            overlaps = [r["overlap_pct"] for r in group if r["overlap_pct"] is not None]
            overlap = f"{min(overlaps):.0f}%" if overlaps else "-"
            clients = sorted({r["client"] for r in group})
            for client in [*clients, *(["all"] if len(clients) > 1 else [])]:
                mine = [r for r in group if client in ("all", r["client"])]
                good = [r["throughput_mbps"] for r in mine if r["ok"]]
                out.append(f"| {config} | {client} | {_mean_std(good)} | {overlap} | {len(good)}/{len(mine)} |")
        out.append("")

    for experiment, title in (("E2", "UDP loss"), ("E3", "UDP delay / timeout")):
        groups = _groups(rows, experiment)
        if not groups:
            continue
        out += [
            f"## {experiment} - {title}", "",
            "| Configuration | Probe timeout (ms) | Observed loss (%) | Average RTT (ms) | Successful runs |",
            "|---|---|---|---|---|",
        ]  # fmt: skip
        for config, group in groups.items():
            good = [r for r in group if r["ok"]]
            loss = _mean_std([r["loss_pct"] for r in good])
            rtt = _mean_std([r["rtt_avg_ms"] for r in good if r["rtt_avg_ms"] is not None], 3)
            out.append(f"| {config} | {group[0]['probe_timeout_ms']} | {loss} | {rtt} | {len(good)}/{len(group)} |")
        out.append("")
    return "\n".join(out)


def _local_address_for(endpoint: ServerEndpoint) -> tuple[str, bool]:
    """The local address used to reach the server, and whether that is this machine."""
    server_ip = socket.gethostbyname(endpoint.host)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.connect((server_ip, endpoint.udp_port))  # sends nothing, only picks a route
        local_ip = str(sock.getsockname()[0])
    return local_ip, local_ip == server_ip or server_ip.startswith("127.")


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run experiments E1-E3 against one Measurement Server")
    parser.add_argument("--directory-host", required=True)
    parser.add_argument("--directory-port", type=int, default=5000)
    parser.add_argument("--server", default=None, metavar="ID", help="Server to test (default: first registered)")
    parser.add_argument("--only", nargs="+", choices=list(EXPERIMENTS), default=list(EXPERIMENTS), help="Experiments to run")
    parser.add_argument("--repeats", type=_positive, default=3, help="Runs per configuration (default and minimum required: 3)")
    parser.add_argument("--sizes", nargs="+", type=_positive, default=[1_000_000, 10_000_000], metavar="BYTES", help="E1 transfer sizes (default: 1 MB and 10 MB)")
    parser.add_argument("--probes", type=_positive, default=100, help="Probes per UDP run (default: 100)")
    parser.add_argument("--transfer-timeout", type=float, default=20.0, metavar="SEC", help="Longest stall in a transfer (default: 20)")
    parser.add_argument("--seed", type=int, default=2026, help="Base seed for simulated loss (default: 2026)")
    parser.add_argument("--label", default=None, help="Note stored with the results, e.g. ethernet or wifi")
    parser.add_argument("--out-dir", type=Path, default=None, help="Output directory (default: results/experiments-<time>)")
    parser.add_argument("--allow-same-machine", action="store_true", help="Permit a dry run on one machine")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    now = datetime.now().astimezone()
    out_dir = args.out_dir or Path("results") / f"experiments-{now:%Y%m%d-%H%M%S}"
    if (out_dir / "runs.csv").exists():
        print(f"Error: {out_dir} already contains results; choose another --out-dir", file=sys.stderr)
        return 2

    try:
        endpoint = DiscoveryClient((args.directory_host, args.directory_port)).discover_and_select(preferred_id=args.server)
        local_ip, same_machine = _local_address_for(endpoint)
    except (DiscoveryError, OSError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2

    where = f"{endpoint.server_id} at {endpoint.host} (TCP {endpoint.tcp_port}, UDP {endpoint.udp_port})"
    if same_machine and not args.allow_same_machine:
        print(
            f"Error: {where} is this machine, but E1-E3 require two physical machines.\n"
            "If the server is on another machine, restart it with --advertise-host <its network address>.\n"
            "For a dry run here, add --allow-same-machine.",
            file=sys.stderr,
        )
        return 2

    meta = {
        "label": args.label,
        "date": now.isoformat(timespec="seconds"),
        "client_machine": f"{platform.platform()}, Python {platform.python_version()}",
        "client_address": local_ip,
        "server": where,
        "same_machine": same_machine,
        "repeats": args.repeats,
        "sizes": args.sizes,
        "probes": args.probes,
        "seed": args.seed,
    }
    print(f"Client {local_ip} -> server {where}")
    out_dir.mkdir(parents=True, exist_ok=True)

    rows: list[Row] = []
    for name in dict.fromkeys(args.only):
        print(f"\n{name}", flush=True)
        rows += EXPERIMENTS[name](endpoint, args)
        # Saved after each experiment, so a later problem cannot lose earlier results.
        with (out_dir / "runs.csv").open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        (out_dir / "results.json").write_text(json.dumps({"setup": meta, "runs": rows}, indent=2), encoding="utf-8")
        (out_dir / "summary.md").write_text(build_summary(meta, rows), encoding="utf-8")

    failed = sum(not row["ok"] for row in rows)
    print(f"\n{len(rows) - failed} of {len(rows)} measurements succeeded; results in {out_dir}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
