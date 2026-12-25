from __future__ import annotations

import logging
import socket
import threading

from speedtest.measurement.sessions import SessionStore
from speedtest.measurement.tcp_transfers import recv_upload_payload, send_download_payload
from speedtest.measurement.udp_responder import LossDelayPolicy
from speedtest.net.framing import FrameTooLargeError, PeerDisconnectedError
from speedtest.net.timeouts import Deadline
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
UDP_WINDOW_POLL_S = 0.1


class MeasurementConnectionHandler:

    def __init__(
        self,
        sessions: SessionStore,
        codec: JsonFrameCodec,
        *,
        udp_port: int,
        control_timeout_s: float = 5.0,
        transfer_timeout_s: float = 15.0,
        loss_policy: LossDelayPolicy | None = None,
        stop_event: threading.Event | None = None,
    ) -> None:
        self._sessions = sessions
        self._codec = codec
        self._udp_port = udp_port
        self._control_timeout_s = control_timeout_s
        self._transfer_timeout_s = transfer_timeout_s
        self._loss_policy = loss_policy if loss_policy is not None else LossDelayPolicy()
        self._stop_event = stop_event if stop_event is not None else threading.Event()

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
                    if not self._handle_test_request(conn, msg, bound_session_id):
                        return
                    continue

                self._codec.send_message(
                    conn,
                    ErrorMessage(
                        request_id=msg.request_id,
                        code=ErrorCode.INVALID_STATE,
                        message=f"unexpected message on measurement channel: {msg.msg_type.value}",
                    ),
                )
        except OSError as exc:
            logger.info("Measurement connection from %s lost: %s", addr, exc)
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
    ) -> bool:
        """Runs one test. Returns False if the connection must be closed."""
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
            return True

        self._sessions.touch(msg.session_id)

        if msg.kind == TestKind.UDP:
            return self._run_udp_test(conn, msg)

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
        conn.settimeout(self._control_timeout_s)

        if not xfer.ok:
            logger.info(
                "%s failed for session %s after %d/%d bytes: %s",
                msg.kind.value,
                msg.session_id,
                xfer.bytes_transferred,
                msg.payload_bytes,
                xfer.error,
            )
            if msg.kind == TestKind.DOWNLOAD:
                # The client still expects payload; a control frame would be
                # counted as payload bytes. Closing tells it the transfer failed.
                return False

        self._codec.send_message(
            conn,
            TestResultMessage(
                request_id=msg.request_id,
                session_id=msg.session_id,
                kind=msg.kind,
                ok=xfer.ok,
                bytes_transferred=xfer.bytes_transferred,
                elapsed_s=xfer.elapsed_s,
                throughput_mbps=xfer.throughput_mbps,
                error=xfer.error,
            ),
        )
        # After a failed upload, leftover payload could be mistaken for frames.
        return xfer.ok

    def _run_udp_test(self, conn: socket.socket, msg: TestRequestMessage) -> bool:
        delay_ms = None if msg.delay_ms is None else min(msg.delay_ms, MAX_CLIENT_DELAY_MS)
        policy = self._loss_policy.derive(drop_prob=msg.drop_prob, delay_ms=delay_ms, seed=msg.seed)
        self._sessions.set_udp_window(msg.session_id, msg.probe_count, policy)
        self._codec.send_message(
            conn,
            TestReadyMessage(
                request_id=msg.request_id,
                session_id=msg.session_id,
                kind=TestKind.UDP,
                payload_bytes=0,
            ),
        )

        if not self._wait_for_udp_window(conn, msg):
            return False

        session = self._sessions.get(msg.session_id)
        conn.settimeout(self._control_timeout_s)
        self._codec.send_message(
            conn,
            TestResultMessage(
                request_id=msg.request_id,
                session_id=msg.session_id,
                kind=TestKind.UDP,
                ok=True,
                probes_received=session.udp_received_probes if session is not None else 0,
            ),
        )
        # The client may still be waiting for the reply to its last probe.
        conn.settimeout(self._control_timeout_s + msg.probe_timeout_ms / 1000.0)
        return True

    def _wait_for_udp_window(self, conn: socket.socket, msg: TestRequestMessage) -> bool:
        """Keeps the session alive while the client is probing.

        The window ends when every probe has arrived, when the client sends its
        next control message, or at an overall deadline derived from the test
        parameters. Returns False if the client left or the server is stopping.
        """
        per_probe_s = (msg.probe_timeout_ms + msg.probe_interval_ms) / 1000.0
        deadline = Deadline(msg.probe_count * per_probe_s + self._control_timeout_s)
        conn.settimeout(UDP_WINDOW_POLL_S)
        while not deadline.expired():
            if self._stop_event.is_set():
                return False
            self._sessions.touch(msg.session_id)
            session = self._sessions.get(msg.session_id)
            if session is None or session.udp_received_probes >= msg.probe_count:
                return True
            try:
                # Peek only: the next message stays queued for the main loop.
                pending = conn.recv(1, socket.MSG_PEEK)
            except socket.timeout:
                continue
            return bool(pending)
        return True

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
