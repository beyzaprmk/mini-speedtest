from __future__ import annotations

from collections.abc import Callable, Sequence
import threading

from speedtest.client.runner import ExperimentSpec, MeasurementRecord, MeasurementRunner, failed_record
from speedtest.protocol.messages import ServerEndpoint

RecordCallback = Callable[[MeasurementRecord], None]


def run_specs(
    runner: MeasurementRunner,
    specs: Sequence[ExperimentSpec],
    on_record: RecordCallback | None = None,
) -> list[MeasurementRecord]:
    """Runs tests one after another; a failed test does not stop the next one."""
    records: list[MeasurementRecord] = []
    for spec in specs:
        try:
            record = runner.run_spec(spec)
        except Exception as exc:  # isolate unexpected errors to this one test
            record = failed_record(spec, f"unexpected {type(exc).__name__}: {exc}")
        records.append(record)
        if on_record is not None:
            on_record(record)
    return records


def compare_servers(
    plans: Sequence[tuple[ServerEndpoint, Sequence[ExperimentSpec]]],
    make_runner: Callable[[ServerEndpoint], MeasurementRunner] = MeasurementRunner,
) -> list[tuple[ServerEndpoint, list[MeasurementRecord]]]:
    """Measures every server at the same time, one thread per server.

    Each thread writes only to its own slot, so results cannot mix and a
    failing server does not affect the others.
    """
    results: list[list[MeasurementRecord]] = [[] for _ in plans]

    def _worker(slot: int, endpoint: ServerEndpoint, specs: Sequence[ExperimentSpec]) -> None:
        results[slot] = run_specs(make_runner(endpoint), specs)

    threads = [
        threading.Thread(target=_worker, args=(i, endpoint, specs), name=f"compare-{endpoint.server_id}")
        for i, (endpoint, specs) in enumerate(plans)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return [(endpoint, results[i]) for i, (endpoint, _) in enumerate(plans)]
