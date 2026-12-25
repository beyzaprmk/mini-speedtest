from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
import csv
import json
from pathlib import Path
import sys
from typing import Any
import uuid

from speedtest.client.comparator import compare_servers, run_specs
from speedtest.client.discover import DiscoveryClient, DiscoveryError, FirstOrPreferredSelector
from speedtest.client.runner import ExperimentSpec, MeasurementRecord, MeasurementRunner
from speedtest.protocol.messages import ServerEndpoint, TestKind

DEFAULT_DIRECTORY_HOST = "127.0.0.1"
DEFAULT_DIRECTORY_PORT = 5000
DEFAULT_SIZE = 10_000_000
DEFAULT_PROBES = 100
DEFAULT_PROBE_TIMEOUT_MS = 500
DEFAULT_PROBE_INTERVAL_MS = 10

EXIT_OK = 0
EXIT_TEST_FAILED = 1
EXIT_USAGE = 2


class CliError(RuntimeError):
    """A problem to report to the user without a traceback."""


def _bounded(
    cast: Callable[[str], float],
    low: float,
    high: float | None = None,
    *,
    exclusive: bool = False,
) -> Callable[[str], Any]:
    def parse(text: str) -> Any:
        try:
            value = cast(text)
        except ValueError:
            raise argparse.ArgumentTypeError(f"invalid number: {text!r}") from None
        too_low = value <= low if exclusive else value < low
        # "not (<=)" also rejects NaN.
        if too_low or value != value or (high is not None and not value <= high):
            bound = f"{'greater than' if exclusive else 'at least'} {low:g}"
            raise argparse.ArgumentTypeError(f"must be {bound}" + (f" and at most {high:g}" if high is not None else ""))
        return value

    return parse


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="speedtest.client.cli",
        description="Mini-Speedtest client: discover servers, measure one, or compare several.",
    )
    parser.add_argument("--directory-host", default=None, help=f"Directory Server host (default: {DEFAULT_DIRECTORY_HOST})")
    parser.add_argument(
        "--directory-port",
        type=_bounded(int, 1, 65535),
        default=None,
        help=f"Directory Server TCP port (default: {DEFAULT_DIRECTORY_PORT})",
    )

    target = parser.add_argument_group("what to measure")
    mode = target.add_mutually_exclusive_group()
    mode.add_argument("--list", action="store_true", help="List registered servers and exit")
    mode.add_argument("--server", "--server-id", dest="server_id", metavar="ID", help="Server to measure (default: ask, or the first one)")
    mode.add_argument(
        "--compare",
        nargs="*",
        metavar="ID",
        help="Measure servers concurrently, one thread each (default: all registered)",
    )
    target.add_argument("--test", choices=["download", "upload", "udp", "all"], default=None, help="Test to run (default: all)")
    target.add_argument("--repeats", type=_bounded(int, 1), default=None, help="Times to repeat each test (default: 1)")

    tcp = parser.add_argument_group("TCP options")
    tcp.add_argument("--size", type=_bounded(int, 1), default=None, metavar="BYTES", help=f"Transfer size (default: {DEFAULT_SIZE})")
    tcp.add_argument(
        "--timeout",
        type=_bounded(float, 0, 3600, exclusive=True),
        default=5.0,
        metavar="SEC",
        help="TCP connect and control timeout (default: 5)",
    )
    tcp.add_argument(
        "--transfer-timeout",
        type=_bounded(float, 0, 3600, exclusive=True),
        default=20.0,
        metavar="SEC",
        help="Longest stall allowed during a transfer (default: 20)",
    )

    udp = parser.add_argument_group("UDP options")
    udp.add_argument("--probes", type=_bounded(int, 1), default=None, metavar="N", help=f"Probe count (default: {DEFAULT_PROBES})")
    udp.add_argument(
        "--probe-timeout",
        type=_bounded(int, 1, 60_000),
        default=None,
        metavar="MS",
        help=f"Deadline for each probe (default: {DEFAULT_PROBE_TIMEOUT_MS})",
    )
    udp.add_argument(
        "--probe-interval",
        type=_bounded(int, 0, 60_000),
        default=None,
        metavar="MS",
        help=f"Pause between probes (default: {DEFAULT_PROBE_INTERVAL_MS})",
    )
    udp.add_argument("--drop-prob", type=_bounded(float, 0, 100), default=None, metavar="PCT", help="Simulated reply loss (default: server setting)")
    udp.add_argument("--delay", type=_bounded(float, 0, 5000), default=None, metavar="MS", help="Simulated reply delay (default: server setting)")
    udp.add_argument("--seed", type=int, default=None, help="Seed for a reproducible loss pattern")

    files = parser.add_argument_group("files")
    files.add_argument("--config", type=Path, default=None, help="JSON file with scenarios to run instead of the test options")
    files.add_argument("--out-json", type=Path, default=None, help="Save results as JSON (default with --config: results/run.json)")
    files.add_argument("--out-csv", type=Path, default=None, help="Save results as CSV (default with --config: results/run.csv)")

    args = parser.parse_args(argv)
    if args.config is not None:
        ignored = {
            "--test": args.test, "--size": args.size, "--probes": args.probes,
            "--probe-timeout": args.probe_timeout, "--probe-interval": args.probe_interval,
            "--drop-prob": args.drop_prob, "--delay": args.delay, "--seed": args.seed,
        }  # fmt: skip
        used = [name for name, value in ignored.items() if value is not None]
        if used:
            parser.error(f"{', '.join(used)} cannot be combined with --config; set them in its scenarios")
    return args


def _first_set(*values: Any) -> Any:
    return next((v for v in values if v is not None), None)


def _load_config(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise CliError(f"Cannot read config {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise CliError(f"Config {path} must contain a JSON object")
    return data


def _scenarios_from_args(args: argparse.Namespace) -> list[dict[str, Any]]:
    tcp = {"payload_bytes": _first_set(args.size, DEFAULT_SIZE)}
    udp = {
        "probe_count": _first_set(args.probes, DEFAULT_PROBES),
        "probe_timeout_ms": _first_set(args.probe_timeout, DEFAULT_PROBE_TIMEOUT_MS),
        "probe_interval_ms": _first_set(args.probe_interval, DEFAULT_PROBE_INTERVAL_MS),
        "drop_prob": args.drop_prob,
        "delay_ms": args.delay,
        "seed": args.seed,
    }
    scenarios = [{"kind": "DOWNLOAD", **tcp}, {"kind": "UPLOAD", **tcp}, {"kind": "UDP", **udp}]
    test = args.test or "all"
    return [s for s in scenarios if test == "all" or s["kind"] == test.upper()]


def _build_specs(
    scenarios: Sequence[dict[str, Any]],
    *,
    run_id: str,
    server_id: str,
    repeats: int,
) -> list[ExperimentSpec]:
    specs: list[ExperimentSpec] = []
    try:
        for rep in range(repeats):
            for sc in scenarios:
                seed, drop_prob, delay_ms = sc.get("seed"), sc.get("drop_prob"), sc.get("delay_ms")
                specs.append(
                    ExperimentSpec(
                        run_id=run_id,
                        repeat_idx=rep,
                        server_id=server_id,
                        kind=TestKind(str(sc["kind"]).upper()),
                        payload_bytes=int(sc.get("payload_bytes", DEFAULT_SIZE)),
                        probe_count=int(sc.get("probe_count", DEFAULT_PROBES)),
                        probe_timeout_ms=int(sc.get("probe_timeout_ms", DEFAULT_PROBE_TIMEOUT_MS)),
                        probe_interval_ms=int(sc.get("probe_interval_ms", DEFAULT_PROBE_INTERVAL_MS)),
                        drop_prob=None if drop_prob is None else float(drop_prob),
                        delay_ms=None if delay_ms is None else float(delay_ms),
                        # A new seed per repeat, or every repeat would drop the same probes.
                        seed=None if seed is None else int(seed) + rep,
                    )
                )
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise CliError(f"Invalid scenario in config: {type(exc).__name__}: {exc}") from exc
    return specs


def _print_servers(servers: Sequence[ServerEndpoint]) -> None:
    print(f"{len(servers)} registered server(s):")
    for i, s in enumerate(servers, start=1):
        print(f"  {i}. {s.server_id:<16} {s.host}  TCP {s.tcp_port}  UDP {s.udp_port}")


def _ask_for_server(servers: Sequence[ServerEndpoint]) -> ServerEndpoint:
    _print_servers(servers)
    while True:
        try:
            answer = input(f"Select a server [1-{len(servers)}, default 1]: ").strip()
        except EOFError:
            raise CliError("No server selected") from None
        if not answer:
            return servers[0]
        if answer.isdecimal() and 1 <= int(answer) <= len(servers):
            return servers[int(answer) - 1]
        print("Please enter a number from the list.")


def _choose_servers(
    args: argparse.Namespace,
    servers: Sequence[ServerEndpoint],
    preferred_id: str | None,
) -> list[ServerEndpoint]:
    if not servers:
        raise CliError("No measurement servers are registered")
    if args.compare is not None:
        by_id = {s.server_id: s for s in servers}
        wanted = list(dict.fromkeys(args.compare)) or list(by_id)
        missing = [sid for sid in wanted if sid not in by_id]
        if missing:
            raise CliError(f"Not registered: {', '.join(missing)} (available: {', '.join(by_id)})")
        if len(wanted) < 2:
            raise CliError("--compare needs at least two different servers")
        return [by_id[sid] for sid in wanted]
    if preferred_id is None and args.config is None and len(servers) > 1 and sys.stdin.isatty():
        return [_ask_for_server(servers)]
    return [FirstOrPreferredSelector().select(tuple(servers), preferred_id=preferred_id)]


def format_record(r: MeasurementRecord) -> str:
    head = f"  {r.kind:<8} #{r.repeat_idx + 1}  "
    if r.kind == TestKind.UDP.value and r.probes_sent:
        if r.rtt_avg_ms is None:
            rtt = "RTT unavailable"
        else:
            rtt = f"RTT min/avg/max {r.rtt_min_ms:.2f}/{r.rtt_avg_ms:.2f}/{r.rtt_max_ms:.2f} ms"
        body = (
            f"sent {r.probes_sent}, timely {r.timely_replies}, unsuccessful {r.unsuccessful_probes}, "
            f"loss {r.loss_pct:.1f}%, {rtt}"
        )
        return head + (body if r.ok else f"FAILED: {r.error} ({body})")
    if not r.ok:
        partial = f" after {r.bytes_transferred:,} bytes" if r.bytes_transferred else ""
        return f"{head}FAILED{partial}: {r.error}"
    return f"{head}{r.bytes_transferred:,} bytes in {r.elapsed_s:.4f} s = {r.throughput_mbps:.2f} Mbps"


def _print_heading(server: ServerEndpoint) -> None:
    print(f"\n[{server.server_id}] {server.host}:{server.tcp_port}", flush=True)


def _write_json(path: Path, records: Sequence[MeasurementRecord]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps([r.to_dict() for r in records], indent=2), encoding="utf-8")


def _write_csv(path: Path, records: Sequence[MeasurementRecord]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [r.to_dict() for r in records]
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def _run(args: argparse.Namespace) -> int:
    cfg = _load_config(args.config) if args.config is not None else {}
    try:
        host = str(_first_set(args.directory_host, cfg.get("directory_host"), DEFAULT_DIRECTORY_HOST))
        port = int(_first_set(args.directory_port, cfg.get("directory_port"), DEFAULT_DIRECTORY_PORT))
        repeats = int(_first_set(args.repeats, cfg.get("repeats"), 1))
    except (TypeError, ValueError) as exc:
        raise CliError(f"Invalid config value: {exc}") from exc
    scenarios = cfg.get("scenarios") or _scenarios_from_args(args)
    if not isinstance(scenarios, list) or repeats < 1:
        raise CliError("Config needs a 'scenarios' list and 'repeats' of at least 1")

    servers = DiscoveryClient(directory_addr=(host, port), timeout_s=args.timeout).discover()
    if args.list:
        _print_servers(servers)
        return EXIT_OK

    chosen = _choose_servers(args, servers, _first_set(args.server_id, cfg.get("server_id")))
    run_id = str(cfg.get("run_id", f"run-{uuid.uuid4().hex[:8]}"))
    plans = [(s, _build_specs(scenarios, run_id=run_id, server_id=s.server_id, repeats=repeats)) for s in chosen]

    def make_runner(endpoint: ServerEndpoint) -> MeasurementRunner:
        return MeasurementRunner(
            endpoint,
            connect_timeout_s=args.timeout,
            transfer_timeout_s=args.transfer_timeout,
        )

    if len(plans) == 1:
        server, specs = plans[0]
        _print_heading(server)
        records = run_specs(make_runner(server), specs, on_record=lambda r: print(format_record(r), flush=True))
    else:
        print(f"Measuring {len(plans)} servers concurrently...", flush=True)
        records = []
        for server, server_records in compare_servers(plans, make_runner):
            _print_heading(server)
            for record in server_records:
                print(format_record(record))
            records.extend(server_records)

    out_json = args.out_json or (Path("results/run.json") if args.config else None)
    out_csv = args.out_csv or (Path("results/run.csv") if args.config else None)
    if out_json is not None:
        _write_json(out_json, records)
    if out_csv is not None:
        _write_csv(out_csv, records)

    failed = sum(not r.ok for r in records)
    saved = [str(p) for p in (out_json, out_csv) if p is not None]
    print(f"\n{len(records) - failed} of {len(records)} tests succeeded" + (f"; saved to {', '.join(saved)}" if saved else ""))
    return EXIT_TEST_FAILED if failed else EXIT_OK


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        return _run(args)
    except (CliError, DiscoveryError, OSError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except KeyboardInterrupt:
        print("\nInterrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
