from __future__ import annotations

import logging
import socket

from speedtest.measurement.sessions import SessionStore
from speedtest.measurement.tcp_transfers import recv_upload_payload, send_download_payload
from speedtest.net.framing import FrameTooLargeError, PeerDisconnectedError
from speedtest.protocol.codec import JsonFrameCodec
from speedtest.protocol.messages import (
    ControlMessage,
    ErrorCode,
    ErrorMessage,
    ProtocolValidationError,
    SessionAckMessage,
    SessionCloseMessage,
    SessionOpenMessage,
    TestKind,
    TestReadyMessage,
    TestRequestMessage,
    TestResultMessage,
)

logger = logging.getLogger(__name__)
MAX_CLIENT_DELAY_MS = 5_000.0


class MeasurementConnectionHandler:

    def __init__(
        self,
        sessions: SessionStore,
        codec: JsonFrameCodec,
        *,
        udp_port: int,
        control_timeout_s: float = 5.0,
        transfer_timeout_s: float = 15.0,
    ) -> None:
        self._sessions = sessions
        self._codec = codec
        self._udp_port = udp_port
        self._control_timeout_s = control_timeout_s
        self._transfer_timeout_s = transfer_timeout_s

    def handle_connection(self, conn: socket.socket, addr: tuple[str, int]) -> None:
        bound_session_id: str | None = None
        conn.settimeout(self._control_timeout_s)
        try:
            while True:
                try:
                    msg = self._codec.recv_message(conn)
                except PeerDisconnectedError:
                    logger.debug("Measurement peer disconnected: %s", addr)
                    return
                except socket.timeout:
                    logger.debug("Measurement control timeout: %s", addr)
                    return
                except FrameTooLargeError as exc:
                    self._safe_send_error(conn, "unknown", ErrorCode.INVALID_FRAME, str(exc))
                    return
                except ProtocolValidationError as exc:
                    self._safe_send_error(conn, "unknown", ErrorCode.INVALID_PAYLOAD, str(exc))
                    continue

                if isinstance(msg, SessionOpenMessage):
                    session = self._sessions.create(addr)
                    bound_session_id = session.session_id
                    ack = SessionAckMessage(
                        request_id=msg.request_id,
                        session_id=session.session_id,
                        udp_port=self._udp_port,
                    )
                    self._codec.send_message(conn, ack)
                    continue

                if isinstance(msg, SessionCloseMessage):
                    if bound_session_id != msg.session_id:
                        self._codec.send_message(
                            conn,
                            ErrorMessage(
                                request_id=msg.request_id,
                                code=ErrorCode.UNKNOWN_SESSION,
                                message=f"session is not bound to this connection: {msg.session_id}",
                            ),
                        )
                        continue

                    self._sessions.remove(msg.session_id)
                    bound_session_id = None
                    self._codec.send_message(
                        conn,
                        SessionCloseMessage(request_id=msg.request_id, session_id=msg.session_id),
                    )
                    return

                if isinstance(msg, TestRequestMessage):
                    self._handle_test_request(conn, msg, bound_session_id)
                    conn.settimeout(self._control_timeout_s)
                    continue

                self._codec.send_message(
                    conn,
                    ErrorMessage(
                        request_id=msg.request_id,
                        code=ErrorCode.INVALID_STATE,
                        message=f"unexpected message on measurement channel: {msg.msg_type.value}",
                    ),
                )
        except Exception:
            logger.exception("Unhandled error in measurement connection from %s", addr)
        finally:
            if bound_session_id is not None:
                self._sessions.remove(bound_session_id)
            try:
                conn.close()
            except OSError:
                pass

    def _handle_test_request(
        self,
        conn: socket.socket,
        msg: TestRequestMessage,
        bound_session_id: str | None,
    ) -> None:
        session = self._sessions.get(msg.session_id)
        if session is None or bound_session_id != msg.session_id:
            self._codec.send_message(
                conn,
                ErrorMessage(
                    request_id=msg.request_id,
                    code=ErrorCode.UNKNOWN_SESSION,
                    message=f"unknown or unbound session_id: {msg.session_id}",
                ),
            )
            return

        self._sessions.touch(msg.session_id)

        if msg.kind == TestKind.UDP:
            clamped_delay_ms = min(max(float(msg.delay_ms), 0.0), MAX_CLIENT_DELAY_MS)
            clamped_drop_prob = min(max(float(msg.drop_prob), 0.0), 100.0)
            self._sessions.set_udp_window(
                msg.session_id,
                msg.probe_count,
                drop_prob=clamped_drop_prob,
                delay_ms=clamped_delay_ms,
                seed=msg.seed,
            )
            ready = TestReadyMessage(
                request_id=msg.request_id,
                session_id=msg.session_id,
                kind=TestKind.UDP,
                payload_bytes=0,
            )
            self._codec.send_message(conn, ready)

            wait_s = (
                (msg.probe_timeout_ms + min(msg.probe_interval_ms, 50)) * msg.probe_count / 1000.0
                + self._control_timeout_s
            )
            completed = self._sessions.wait_for_udp_completion(msg.session_id, wait_s)
            updated = self._sessions.finish_udp_window(msg.session_id)
            replied = updated.udp_replied_probes if updated is not None else 0
            result = TestResultMessage(
                request_id=msg.request_id,
                session_id=msg.session_id,
                kind=TestKind.UDP,
                ok=completed,
                probes_sent=msg.probe_count,
                timely_replies=replied,
                unsuccessful_probes=max(0, msg.probe_count - replied),
                error=None if completed else "UDP probe window timed out before all probes were processed",
            )
            self._codec.send_message(conn, result)
            return

        ready = TestReadyMessage(
            request_id=msg.request_id,
            session_id=msg.session_id,
            kind=msg.kind,
            payload_bytes=msg.payload_bytes,
        )
        self._codec.send_message(conn, ready)

        conn.settimeout(self._transfer_timeout_s)
        if msg.kind == TestKind.DOWNLOAD:
            xfer = send_download_payload(conn, msg.payload_bytes)
        else:
            xfer = recv_upload_payload(conn, msg.payload_bytes)

        result = TestResultMessage(
            request_id=msg.request_id,
            session_id=msg.session_id,
            kind=msg.kind,
            ok=xfer.ok,
            bytes_transferred=xfer.bytes_transferred,
            elapsed_s=xfer.elapsed_s,
            throughput_mbps=xfer.throughput_mbps,
            error=xfer.error,
        )
        self._codec.send_message(conn, result)

    def _safe_send_error(
        self,
        conn: socket.socket,
        request_id: str,
        code: ErrorCode,
        message: str,
    ) -> None:
        err = ErrorMessage(request_id=request_id, code=code, message=message[:512])
        try:
            self._codec.send_message(conn, err)
        except OSError:
            pass
