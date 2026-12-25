from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

from speedtest.client.runner import ExperimentSpec, MeasurementRecord, MeasurementRunner
from speedtest.protocol.messages import ServerEndpoint


class ParallelComparator:
    """Runs each test against selected servers concurrently and keeps per-server results."""

    def __init__(
        self,
        *,
        connect_timeout_s: float = 5.0,
        transfer_timeout_s: float = 20.0,
        max_workers: int | None = None,
    ) -> None:
        self._connect_timeout_s = connect_timeout_s
        self._transfer_timeout_s = transfer_timeout_s
        self._max_workers = max_workers

    def run(
        self,
        endpoints: tuple[ServerEndpoint, ...],
        specs: tuple[ExperimentSpec, ...],
    ) -> list[MeasurementRecord]:
        if len(endpoints) < 2:
            raise ValueError("parallel comparison requires at least two servers")

        runners = [
            MeasurementRunner(
                endpoint,
                client_id=f"compare-{endpoint.server_id}",
                connect_timeout_s=self._connect_timeout_s,
                transfer_timeout_s=self._transfer_timeout_s,
            )
            for endpoint in endpoints
        ]
        results: list[MeasurementRecord] = []
        with ThreadPoolExecutor(
            max_workers=self._max_workers or len(endpoints),
            thread_name_prefix="speedtest-compare",
        ) as pool:
            for spec in specs:
                futures = [
                    pool.submit(runner.run_spec, replace(spec, server_id=endpoint.server_id))
                    for endpoint, runner in zip(endpoints, runners)
                ]
                results.extend(future.result() for future in futures)
        return results