from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
import socket
import uuid

from speedtest.client.udp_prober import PROBE_ECHO, run_probes
from speedtest.measurement.tcp_transfers import recv_upload_payload, send_download_payload
from speedtest.protocol.codec import JsonFrameCodec
from speedtest.protocol.messages import (
    ErrorMessage,
    ServerEndpoint,
    SessionAckMessage,
    SessionCloseMessage,
    SessionOpenMessage,
    TestKind,
    TestReadyMessage,
    TestRequestMessage,
    TestResultMessage,
)
from speedtest.protocol.udp_packet import HEADER_STRUCT


class MeasurementClientError(RuntimeError):
    """Raised when a measurement session or test fails at the protocol/transport layer."""


@dataclass(frozen=True, slots=True)
class ExperimentSpec:
    run_id: str
    repeat_idx: int
    server_id: str
    kind: TestKind
    payload_bytes: int = 1_048_576
    probe_count: int = 50
    probe_timeout_ms: int = 500
    probe_interval_ms: int = 10
    # None leaves the choice to the server (its --drop-prob, --delay-ms, --seed).
    drop_prob: float | None = None
    delay_ms: float | None = None
    seed: int | None = None


@dataclass(frozen=True, slots=True)
class MeasurementRecord:
    run_id: str
    repeat_idx: int
    server_id: str
    kind: str
    ok: bool
    bytes_transferred: int
    elapsed_s: float
    throughput_mbps: float
    probes_sent: int
    timely_replies: int
    unsuccessful_probes: int
    late_replies_ignored: int
    loss_pct: float | None
    rtt_min_ms: float | None
    rtt_avg_ms: float | None
    rtt_max_ms: float | None
    jitter_ms: float | None
    seed: int | None
    drop_prob: float | None
    delay_ms: float | None
    error: str | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "run_id": self.run_id,
            "repeat_idx": self.repeat_idx,
            "server_id": self.server_id,
            "kind": self.kind,
            "ok": self.ok,
            "bytes_transferred": self.bytes_transferred,
            "elapsed_s": round(self.elapsed_s, 6),
            "throughput_mbps": round(self.throughput_mbps, 4),
            "probes_sent": self.probes_sent,
            "timely_replies": self.timely_replies,
            "unsuccessful_probes": self.unsuccessful_probes,
            "late_replies_ignored": self.late_replies_ignored,
            "loss_pct": None if self.loss_pct is None else round(self.loss_pct, 4),
            "rtt_min_ms": None if self.rtt_min_ms is None else round(self.rtt_min_ms, 4),
            "rtt_avg_ms": None if self.rtt_avg_ms is None else round(self.rtt_avg_ms, 4),
            "rtt_max_ms": None if self.rtt_max_ms is None else round(self.rtt_max_ms, 4),
            "jitter_ms": None if self.jitter_ms is None else round(self.jitter_ms, 4),
            "seed": self.seed,
            "drop_prob": self.drop_prob,
            "delay_ms": self.delay_ms,
            "error": self.error,
        }


def _base_record(
    spec: ExperimentSpec,
    *,
    ok: bool,
    bytes_transferred: int = 0,
    elapsed_s: float = 0.0,
    throughput_mbps: float = 0.0,
    error: str | None = None,
) -> MeasurementRecord:
    return MeasurementRecord(
        run_id=spec.run_id,
        repeat_idx=spec.repeat_idx,
        server_id=spec.server_id,
        kind=spec.kind.value,
        ok=ok,
        bytes_transferred=bytes_transferred,
        elapsed_s=elapsed_s,
        throughput_mbps=throughput_mbps,
        probes_sent=0,
        timely_replies=0,
        unsuccessful_probes=0,
        late_replies_ignored=0,
        loss_pct=None,
        rtt_min_ms=None,
        rtt_avg_ms=None,
        rtt_max_ms=None,
        jitter_ms=None,
        seed=spec.seed,
        drop_prob=spec.drop_prob,
        delay_ms=spec.delay_ms,
        error=error,
    )


def failed_record(spec: ExperimentSpec, error: str) -> MeasurementRecord:
    """A test that produced no measurement (so no loss or throughput value either)."""
    return _base_record(spec, ok=False, error=error)


class MeasurementRunner:
    """Executes TCP and UDP measurements against a selected ServerEndpoint."""

    def __init__(
        self,
        endpoint: ServerEndpoint,
        *,
        client_id: str = "cli-c",
        connect_timeout_s: float = 5.0,
        transfer_timeout_s: float = 20.0,
        codec: JsonFrameCodec | None = None,
    ) -> None:
        self._endpoint = endpoint
        self._client_id = client_id
        self._connect_timeout_s = connect_timeout_s
        self._transfer_timeout_s = transfer_timeout_s
        self._codec = codec if codec is not None else JsonFrameCodec()

    def run_spec(
        self,
        spec: ExperimentSpec,
        before_test: Callable[[], None] | None = None,
    ) -> MeasurementRecord:
        """Runs one test in its own session; failures are returned as records.

        before_test is called once the session is open, just before the test is
        requested. Experiments use it to start several clients together.
        """
        try:
            with socket.create_connection(
                (self._endpoint.host, self._endpoint.tcp_port),
                timeout=self._connect_timeout_s,
            ) as sock:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                sock.settimeout(self._connect_timeout_s)
                ack = self._open_session(sock)
                if before_test is not None:
                    before_test()
                if spec.kind == TestKind.UDP:
                    return self._run_udp(sock, ack.session_id, ack.udp_port, spec)
                record = self._run_tcp(sock, ack.session_id, spec)
                if record.ok:
                    # After a failed transfer the byte stream is out of step, so
                    # the connection is simply closed; the server cleans up.
                    self._close_session(sock, ack.session_id)
                return record
        except (OSError, ValueError, MeasurementClientError) as exc:
            return failed_record(spec, str(exc) or type(exc).__name__)

    def _open_session(self, sock: socket.socket) -> SessionAckMessage:
        self._codec.send_message(
            sock,
            SessionOpenMessage(request_id=f"open-{uuid.uuid4().hex[:8]}", client_id=self._client_id),
        )
        ack = self._codec.recv_message(sock)
        if isinstance(ack, ErrorMessage):
            raise MeasurementClientError(f"SESSION_OPEN failed: [{ack.code.value}] {ack.message}")
        if not isinstance(ack, SessionAckMessage):
            raise MeasurementClientError(f"Unexpected SESSION_OPEN reply: {type(ack).__name__}")
        return ack

    def _close_session(self, sock: socket.socket, session_id: str) -> TestResultMessage | None:
        """Closes the session and returns a TEST_RESULT that was still queued, if any."""
        result: TestResultMessage | None = None
        try:
            sock.settimeout(self._connect_timeout_s)
            self._codec.send_message(
                sock,
                SessionCloseMessage(request_id=f"close-{uuid.uuid4().hex[:8]}", session_id=session_id),
            )
            while True:
                msg = self._codec.recv_message(sock)
                if isinstance(msg, TestResultMessage):
                    result = msg
                else:
                    return result
        except (OSError, ValueError):
            return result

    def _request_test(self, sock: socket.socket, request: TestRequestMessage) -> None:
        self._codec.send_message(sock, request)
        ready = self._codec.recv_message(sock)
        if isinstance(ready, ErrorMessage):
            raise MeasurementClientError(f"TEST_REQUEST rejected: [{ready.code.value}] {ready.message}")
        if not isinstance(ready, TestReadyMessage):
            raise MeasurementClientError(f"Unexpected TEST_REQUEST reply: {type(ready).__name__}")

    def _run_tcp(self, sock: socket.socket, session_id: str, spec: ExperimentSpec) -> MeasurementRecord:
        self._request_test(
            sock,
            TestRequestMessage(
                request_id=f"req-{uuid.uuid4().hex[:8]}",
                session_id=session_id,
                kind=spec.kind,
                payload_bytes=spec.payload_bytes,
            ),
        )

        sock.settimeout(self._transfer_timeout_s)
        if spec.kind == TestKind.DOWNLOAD:
            local = recv_upload_payload(sock, spec.payload_bytes)
        else:
            local = send_download_payload(sock, spec.payload_bytes)
        if not local.ok:
            return _base_record(
                spec,
                ok=False,
                bytes_transferred=local.bytes_transferred,
                elapsed_s=local.elapsed_s,
                error=local.error,
            )

        result = self._codec.recv_message(sock)
        if isinstance(result, ErrorMessage):
            raise MeasurementClientError(f"[{result.code.value}] {result.message}")
        if not isinstance(result, TestResultMessage):
            raise MeasurementClientError(f"Unexpected TEST_RESULT reply: {type(result).__name__}")

        # The receiver's measurement counts: ours for a download, the server's for
        # an upload (our own send only fills the local socket buffer).
        measured = local if spec.kind == TestKind.DOWNLOAD else result
        ok = result.ok and measured.bytes_transferred == spec.payload_bytes
        error = result.error
        if not ok and error is None:
            error = f"received {measured.bytes_transferred} of {spec.payload_bytes} bytes"
        return _base_record(
            spec,
            ok=ok,
            bytes_transferred=measured.bytes_transferred,
            elapsed_s=measured.elapsed_s,
            throughput_mbps=measured.throughput_mbps if ok else 0.0,
            error=error,
        )

    def _run_udp(
        self,
        sock: socket.socket,
        session_id: str,
        udp_port: int,
        spec: ExperimentSpec,
    ) -> MeasurementRecord:
        self._request_test(
            sock,
            TestRequestMessage(
                request_id=f"udp-{uuid.uuid4().hex[:8]}",
                session_id=session_id,
                kind=TestKind.UDP,
                probe_count=spec.probe_count,
                probe_timeout_ms=spec.probe_timeout_ms,
                probe_interval_ms=spec.probe_interval_ms,
                drop_prob=spec.drop_prob,
                delay_ms=spec.delay_ms,
                seed=spec.seed,
            ),
        )
        stats = run_probes(
            (self._endpoint.host, udp_port),
            session_id,
            count=spec.probe_count,
            timeout_s=spec.probe_timeout_ms / 1000.0,
            interval_s=spec.probe_interval_ms / 1000.0,
        )
        # Without the server's confirmation the session may have ended early, and
        # the missing replies would not be a valid loss measurement.
        result = self._close_session(sock, session_id)
        confirmed = result is not None and result.ok

        return replace(
            _base_record(spec, ok=confirmed),
            bytes_transferred=stats.sent * (HEADER_STRUCT.size + len(PROBE_ECHO)),
            elapsed_s=stats.elapsed_s,
            probes_sent=stats.sent,
            timely_replies=stats.timely,
            unsuccessful_probes=stats.unsuccessful,
            late_replies_ignored=stats.late_replies_ignored,
            loss_pct=stats.loss_pct,
            rtt_min_ms=stats.rtt_min_ms,
            rtt_avg_ms=stats.rtt_avg_ms,
            rtt_max_ms=stats.rtt_max_ms,
            jitter_ms=stats.jitter_ms,
            error=None if confirmed else "server connection lost during the UDP test",
        )
