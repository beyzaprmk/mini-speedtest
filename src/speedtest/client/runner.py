from __future__ import annotations

from dataclasses import dataclass
import math
import socket
import time
import uuid

from speedtest.measurement.tcp_transfers import recv_upload_payload, send_download_payload
from speedtest.net.framing import recv_exact
from speedtest.net.timeouts import TimeoutConfig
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
from speedtest.protocol.udp_packet import KIND_PROBE, KIND_REPLY, UdpPacket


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
    drop_prob: float = 0.0
    delay_ms: float = 0.0
    seed: int | None = 42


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
    drop_prob: float
    delay_ms: float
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


def _compute_jitter_ms(rtts_ms: list[float]) -> float | None:
    if len(rtts_ms) < 2:
        return None
    diffs = [abs(rtts_ms[i] - rtts_ms[i - 1]) for i in range(1, len(rtts_ms))]
    return sum(diffs) / len(diffs)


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

    def run_spec(self, spec: ExperimentSpec) -> MeasurementRecord:
        try:
            with socket.create_connection(
                (self._endpoint.host, self._endpoint.tcp_port),
                timeout=self._connect_timeout_s,
            ) as sock:
                sock.settimeout(self._connect_timeout_s)
                self._codec.send_message(
                    sock,
                    SessionOpenMessage(request_id=f"open-{uuid.uuid4().hex[:8]}", client_id=self._client_id),
                )
                ack = self._codec.recv_message(sock)
                if isinstance(ack, ErrorMessage):
                    raise MeasurementClientError(f"SESSION_OPEN failed: [{ack.code.value}] {ack.message}")
                if not isinstance(ack, SessionAckMessage):
                    raise MeasurementClientError(f"Unexpected SESSION_OPEN reply: {type(ack).__name__}")

                session_id = ack.session_id
                udp_port = ack.udp_port
                try:
                    if spec.kind == TestKind.UDP:
                        return self._run_udp(sock, session_id, udp_port, spec)
                    return self._run_tcp(sock, session_id, spec)
                finally:
                    try:
                        self._codec.send_message(
                            sock,
                            SessionCloseMessage(request_id=f"close-{uuid.uuid4().hex[:8]}", session_id=session_id),
                        )
                        self._codec.recv_message(sock)
                    except OSError:
                        pass
        except (OSError, MeasurementClientError) as exc:
            return MeasurementRecord(
                run_id=spec.run_id,
                repeat_idx=spec.repeat_idx,
                server_id=self._endpoint.server_id,
                kind=spec.kind.value,
                ok=False,
                bytes_transferred=0,
                elapsed_s=0.0,
                throughput_mbps=0.0,
                probes_sent=0,
                timely_replies=0,
                unsuccessful_probes=spec.probe_count if spec.kind == TestKind.UDP else 0,
                late_replies_ignored=0,
                loss_pct=100.0 if spec.kind == TestKind.UDP else None,
                rtt_min_ms=None,
                rtt_avg_ms=None,
                rtt_max_ms=None,
                jitter_ms=None,
                seed=spec.seed,
                drop_prob=spec.drop_prob,
                delay_ms=spec.delay_ms,
                error=str(exc),
            )

    def _run_tcp(self, sock: socket.socket, session_id: str, spec: ExperimentSpec) -> MeasurementRecord:
        req = TestRequestMessage(
            request_id=f"req-{uuid.uuid4().hex[:8]}",
            session_id=session_id,
            kind=spec.kind,
            payload_bytes=spec.payload_bytes,
            drop_prob=spec.drop_prob,
            delay_ms=spec.delay_ms,
            seed=spec.seed,
        )
        self._codec.send_message(sock, req)
        ready = self._codec.recv_message(sock)
        if isinstance(ready, ErrorMessage):
            raise MeasurementClientError(f"TEST_REQUEST rejected: [{ready.code.value}] {ready.message}")
        if not isinstance(ready, TestReadyMessage):
            raise MeasurementClientError(f"Unexpected TEST_READY reply: {type(ready).__name__}")

        sock.settimeout(self._transfer_timeout_s)
        if spec.kind == TestKind.DOWNLOAD:
            xfer = recv_upload_payload(sock, spec.payload_bytes)
        else:
            xfer = send_download_payload(sock, spec.payload_bytes)

        server_res = self._codec.recv_message(sock)
        ok = xfer.ok and isinstance(server_res, TestResultMessage) and server_res.ok
        err = xfer.error
        if isinstance(server_res, ErrorMessage):
            ok = False
            err = f"[{server_res.code.value}] {server_res.message}"
        elif isinstance(server_res, TestResultMessage) and server_res.error:
            err = err or server_res.error

        return MeasurementRecord(
            run_id=spec.run_id,
            repeat_idx=spec.repeat_idx,
            server_id=self._endpoint.server_id,
            kind=spec.kind.value,
            ok=ok,
            bytes_transferred=xfer.bytes_transferred,
            elapsed_s=xfer.elapsed_s,
            throughput_mbps=xfer.throughput_mbps,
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
            error=err,
        )

    def _run_udp(
        self,
        sock: socket.socket,
        session_id: str,
        udp_port: int,
        spec: ExperimentSpec,
    ) -> MeasurementRecord:
        req = TestRequestMessage(
            request_id=f"udp-{uuid.uuid4().hex[:8]}",
            session_id=session_id,
            kind=TestKind.UDP,
            probe_count=spec.probe_count,
            probe_timeout_ms=spec.probe_timeout_ms,
            probe_interval_ms=spec.probe_interval_ms,
            drop_prob=spec.drop_prob,
            delay_ms=spec.delay_ms,
            seed=spec.seed,
        )
        self._codec.send_message(sock, req)
        ready = self._codec.recv_message(sock)
        if isinstance(ready, ErrorMessage):
            raise MeasurementClientError(f"UDP TEST_REQUEST rejected: [{ready.code.value}] {ready.message}")
        if not isinstance(ready, TestReadyMessage):
            raise MeasurementClientError(f"Unexpected UDP TEST_READY reply: {type(ready).__name__}")

        timeout_s = spec.probe_timeout_ms / 1000.0
        interval_s = spec.probe_interval_ms / 1000.0
        rtts_ms: list[float] = []
        timely = 0
        late_ignored = 0
        start_all = time.perf_counter()

        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp_sock:
            target = (self._endpoint.host, udp_port)
            for seq in range(spec.probe_count):
                pkt = UdpPacket(session_id=session_id, seq=seq, kind=KIND_PROBE, echo=b"probe").pack()
                send_t = time.perf_counter()
                deadline = send_t + timeout_s
                udp_sock.sendto(pkt, target)

                matched = False
                while True:
                    rem = deadline - time.perf_counter()
                    if rem <= 0.0:
                        break
                    udp_sock.settimeout(rem)
                    try:
                        raw, _ = udp_sock.recvfrom(4096)
                    except socket.timeout:
                        break
                    except OSError as exc:
                        raise MeasurementClientError(f"UDP receive failed: {exc}") from exc

                    reply = UdpPacket.unpack(raw)
                    now = time.perf_counter()
                    if reply is None or reply.kind != KIND_REPLY or reply.session_id != session_id:
                        continue
                    if reply.seq == seq and now <= deadline:
                        rtts_ms.append((now - send_t) * 1000.0)
                        timely += 1
                        matched = True
                        break
                    late_ignored += 1

                if not matched and interval_s > 0.0 and seq + 1 < spec.probe_count:
                    time.sleep(min(interval_s, 0.05))

        elapsed_s = time.perf_counter() - start_all
        sent = spec.probe_count
        unsuccessful = max(0, sent - timely)
        loss_pct = (unsuccessful / sent) * 100.0 if sent > 0 else 0.0
        rtt_min = min(rtts_ms) if rtts_ms else None
        rtt_avg = (sum(rtts_ms) / len(rtts_ms)) if rtts_ms else None
        rtt_max = max(rtts_ms) if rtts_ms else None
        jitter = _compute_jitter_ms(rtts_ms)

        server_error: str | None = None
        server_result_timeout_s = TimeoutConfig().control_s + 1.0
        sock.settimeout(max(server_result_timeout_s, self._connect_timeout_s + 1.0))
        try:
            server_result = self._codec.recv_message(sock)
            if isinstance(server_result, ErrorMessage):
                server_error = f"[{server_result.code.value}] {server_result.message}"
            elif not isinstance(server_result, TestResultMessage):
                server_error = f"Unexpected UDP TEST_RESULT: {type(server_result).__name__}"
            elif (
                server_result.session_id != session_id
                or server_result.kind != TestKind.UDP
            ):
                server_error = "UDP TEST_RESULT does not match the active session"
            elif not server_result.ok:
                server_error = server_result.error or "Measurement server did not complete the UDP probe window"
        except (OSError, ValueError) as exc:
            server_error = f"Failed to receive UDP TEST_RESULT: {exc}"

        return MeasurementRecord(
            run_id=spec.run_id,
            repeat_idx=spec.repeat_idx,
            server_id=self._endpoint.server_id,
            kind=TestKind.UDP.value,
            ok=server_error is None,
            bytes_transferred=sent * 26,
            elapsed_s=elapsed_s,
            throughput_mbps=0.0,
            probes_sent=sent,
            timely_replies=timely,
            unsuccessful_probes=unsuccessful,
            late_replies_ignored=late_ignored,
            loss_pct=loss_pct if not math.isnan(loss_pct) else None,
            rtt_min_ms=rtt_min,
            rtt_avg_ms=rtt_avg,
            rtt_max_ms=rtt_max,
            jitter_ms=jitter,
            seed=spec.seed,
            drop_prob=spec.drop_prob,
            delay_ms=spec.delay_ms,
            error=server_error,
        )
