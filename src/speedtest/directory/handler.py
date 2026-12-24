from __future__ import annotations

import logging
import socket
import uuid

from speedtest.directory.registry import Registry, ServerRecord
from speedtest.net.framing import FrameTooLargeError, PeerDisconnectedError
from speedtest.protocol.codec import JsonFrameCodec
from speedtest.protocol.messages import (
    PROTOCOL_VERSION,
    ControlMessage,
    DeregisterMessage,
    DirectoryAckMessage,
    DirectoryServersMessage,
    DiscoverMessage,
    ErrorCode,
    ErrorMessage,
    MessageType,
    ProtocolValidationError,
    RegisterMessage,
    ServerEndpoint,
)

logger = logging.getLogger(__name__)


class DirectoryRequestHandler:
    """Handles a single TCP control connection to the Directory Server."""

    def __init__(
        self,
        registry: Registry,
        codec: JsonFrameCodec,
        *,
        control_timeout_s: float = 5.0,
    ) -> None:
        self._registry = registry
        self._codec = codec
        self._control_timeout_s = control_timeout_s

    def handle_connection(self, conn: socket.socket, addr: tuple[str, int]) -> None:
        conn.settimeout(self._control_timeout_s)
        try:
            while True:
                try:
                    msg = self._codec.recv_message(conn)
                except PeerDisconnectedError:
                    logger.debug("Directory peer disconnected: %s", addr)
                    return
                except socket.timeout:
                    logger.debug("Directory connection timed out: %s", addr)
                    return
                except FrameTooLargeError as exc:
                    self._safe_send_error(conn, "unknown", ErrorCode.INVALID_FRAME, str(exc))
                    return
                except ProtocolValidationError as exc:
                    code = self._classify_validation_error(str(exc))
                    self._safe_send_error(conn, "unknown", code, str(exc))
                    continue
                except Exception:
                    logger.exception("Unhandled error in directory connection from %s", addr)
                    return


                response = self._dispatch(msg)
                self._codec.send_message(conn, response)
        except (OSError, PeerDisconnectedError) as exc:
            logger.debug("Directory connection closed for %s: %s", addr, exc)
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _dispatch(self, msg: ControlMessage) -> ControlMessage:
        if isinstance(msg, RegisterMessage):
            record = ServerRecord(
                server_id=msg.server.server_id,
                host=msg.server.host,
                tcp_port=msg.server.tcp_port,
                udp_port=msg.server.udp_port,
            )
            ok, status = self._registry.register(record)
            if not ok:
                return ErrorMessage(
                    request_id=msg.request_id,
                    code=ErrorCode.DUPLICATE_SERVER_ID,
                    message=f"server_id already registered: {record.server_id}",
                )
            return DirectoryAckMessage(request_id=msg.request_id, status=status)

        if isinstance(msg, DeregisterMessage):
            removed = self._registry.deregister(msg.server_id)
            if not removed:
                return ErrorMessage(
                    request_id=msg.request_id,
                    code=ErrorCode.UNKNOWN_SERVER_ID,
                    message=f"unknown server_id: {msg.server_id}",
                )
            return DirectoryAckMessage(request_id=msg.request_id, status="DEREGISTERED")

        if isinstance(msg, DiscoverMessage):
            records = self._registry.list_servers()
            endpoints = tuple(
                ServerEndpoint(
                    server_id=r.server_id,
                    host=r.host,
                    tcp_port=r.tcp_port,
                    udp_port=r.udp_port,
                )
                for r in records
            )
            return DirectoryServersMessage(request_id=msg.request_id, servers=endpoints)

        return ErrorMessage(
            request_id=msg.request_id,
            code=ErrorCode.INVALID_STATE,
            message=f"unsupported message for directory server: {msg.msg_type.value}",
        )

    def _safe_send_error(
        self,
        conn: socket.socket,
        request_id: str,
        code: ErrorCode,
        message: str,
    ) -> None:
        err = ErrorMessage(
            request_id=request_id or f"err-{uuid.uuid4().hex[:8]}",
            code=code,
            message=message[:512],
            version=PROTOCOL_VERSION,
        )
        try:
            self._codec.send_message(conn, err)
        except OSError:
            pass

    @staticmethod
    def _classify_validation_error(detail: str) -> ErrorCode:
        lowered = detail.lower()
        if "unsupported protocol version" in lowered:
            return ErrorCode.UNSUPPORTED_VERSION
        if "unknown message type" in lowered:
            return ErrorCode.UNKNOWN_MESSAGE_TYPE
        if "not valid json" in lowered or "not valid utf-8" in lowered:
            return ErrorCode.INVALID_JSON
        return ErrorCode.INVALID_PAYLOAD
