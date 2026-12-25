from __future__ import annotations

from collections.abc import Callable
import json
import socket
from typing import Any, Protocol

from speedtest.net.framing import read_frame, write_frame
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
    SessionAckMessage,
    SessionCloseMessage,
    SessionOpenMessage,
    TestKind,
    TestReadyMessage,
    TestRequestMessage,
    TestResultMessage,
)


class FrameReader(Protocol):
    def __call__(self, sock: socket.socket) -> bytes:
        ...


class FrameWriter(Protocol):
    def __call__(self, sock: socket.socket, payload: bytes) -> None:
        ...


MessageDecoder = Callable[[str, int, dict[str, Any]], ControlMessage]


class MessageRegistry:
    """Extensible registry mapping MessageType to typed decoders (OCP)."""

    def __init__(self) -> None:
        self._decoders: dict[MessageType, MessageDecoder] = {}

    def register(self, msg_type: MessageType, decoder: MessageDecoder) -> None:
        self._decoders[msg_type] = decoder

    def decode(self, msg_type: MessageType, request_id: str, version: int, payload: dict[str, Any]) -> ControlMessage:
        decoder = self._decoders.get(msg_type)
        if decoder is None:
            raise ProtocolValidationError(f"unsupported message type: {msg_type}")
        return decoder(request_id, version, payload)


def _decode_register(request_id: str, version: int, payload: dict[str, Any]) -> RegisterMessage:
    return RegisterMessage(
        request_id=request_id,
        version=version,
        server=ServerEndpoint.from_dict(payload.get("server")),
    )


def _decode_deregister(request_id: str, version: int, payload: dict[str, Any]) -> DeregisterMessage:
    return DeregisterMessage(
        request_id=request_id,
        version=version,
        server_id=payload.get("server_id"),
    )


def _decode_discover(request_id: str, version: int, payload: dict[str, Any]) -> DiscoverMessage:
    return DiscoverMessage(request_id=request_id, version=version)


def _decode_dir_ack(request_id: str, version: int, payload: dict[str, Any]) -> DirectoryAckMessage:
    return DirectoryAckMessage(
        request_id=request_id,
        version=version,
        status=payload.get("status"),
    )


def _decode_dir_servers(request_id: str, version: int, payload: dict[str, Any]) -> DirectoryServersMessage:
    raw_servers = payload.get("servers")
    if not isinstance(raw_servers, list):
        raise ProtocolValidationError("servers must be a list")
    servers = tuple(ServerEndpoint.from_dict(item) for item in raw_servers)
    return DirectoryServersMessage(request_id=request_id, version=version, servers=servers)


def _decode_session_open(request_id: str, version: int, payload: dict[str, Any]) -> SessionOpenMessage:
    return SessionOpenMessage(
        request_id=request_id,
        version=version,
        client_id=payload.get("client_id"),
    )


def _decode_session_ack(request_id: str, version: int, payload: dict[str, Any]) -> SessionAckMessage:
    return SessionAckMessage(
        request_id=request_id,
        version=version,
        session_id=payload.get("session_id"),
        udp_port=payload.get("udp_port"),
    )


def _decode_session_close(request_id: str, version: int, payload: dict[str, Any]) -> SessionCloseMessage:
    return SessionCloseMessage(
        request_id=request_id,
        version=version,
        session_id=payload.get("session_id"),
    )


def _decode_test_request(request_id: str, version: int, payload: dict[str, Any]) -> TestRequestMessage:
    try:
        kind = TestKind(payload.get("kind"))
    except ValueError as exc:
        raise ProtocolValidationError("invalid test kind") from exc
    return TestRequestMessage(
        request_id=request_id,
        version=version,
        session_id=payload.get("session_id"),
        kind=kind,
        payload_bytes=payload.get("payload_bytes", 0),
        probe_count=payload.get("probe_count", 0),
        probe_timeout_ms=payload.get("probe_timeout_ms", 500),
        probe_interval_ms=payload.get("probe_interval_ms", 0),
        drop_prob=payload.get("drop_prob"),
        delay_ms=payload.get("delay_ms"),
        seed=payload.get("seed"),
    )


def _decode_test_ready(request_id: str, version: int, payload: dict[str, Any]) -> TestReadyMessage:
    try:
        kind = TestKind(payload.get("kind"))
    except ValueError as exc:
        raise ProtocolValidationError("invalid test kind") from exc
    return TestReadyMessage(
        request_id=request_id,
        version=version,
        session_id=payload.get("session_id"),
        kind=kind,
        payload_bytes=payload.get("payload_bytes", 0),
    )


def _decode_test_result(request_id: str, version: int, payload: dict[str, Any]) -> TestResultMessage:
    try:
        kind = TestKind(payload.get("kind"))
    except ValueError as exc:
        raise ProtocolValidationError("invalid test kind") from exc
    return TestResultMessage(
        request_id=request_id,
        version=version,
        session_id=payload.get("session_id"),
        kind=kind,
        ok=payload.get("ok"),
        bytes_transferred=payload.get("bytes_transferred", 0),
        elapsed_s=payload.get("elapsed_s", 0.0),
        throughput_mbps=payload.get("throughput_mbps", 0.0),
        probes_sent=payload.get("probes_sent", 0),
        timely_replies=payload.get("timely_replies", 0),
        unsuccessful_probes=payload.get("unsuccessful_probes", 0),
        probes_received=payload.get("probes_received", 0),
        loss_pct=payload.get("loss_pct"),
        rtt_min_ms=payload.get("rtt_min_ms"),
        rtt_avg_ms=payload.get("rtt_avg_ms"),
        rtt_max_ms=payload.get("rtt_max_ms"),
        error=payload.get("error"),
    )


def _decode_error(request_id: str, version: int, payload: dict[str, Any]) -> ErrorMessage:
    try:
        code = ErrorCode(payload.get("code"))
    except ValueError as exc:
        raise ProtocolValidationError("invalid error code") from exc
    return ErrorMessage(
        request_id=request_id,
        version=version,
        code=code,
        message=payload.get("message"),
    )


def default_registry() -> MessageRegistry:
    registry = MessageRegistry()
    registry.register(MessageType.REGISTER, _decode_register)
    registry.register(MessageType.DEREGISTER, _decode_deregister)
    registry.register(MessageType.DISCOVER, _decode_discover)
    registry.register(MessageType.DIR_ACK, _decode_dir_ack)
    registry.register(MessageType.DIR_SERVERS, _decode_dir_servers)
    registry.register(MessageType.SESSION_OPEN, _decode_session_open)
    registry.register(MessageType.SESSION_ACK, _decode_session_ack)
    registry.register(MessageType.SESSION_CLOSE, _decode_session_close)
    registry.register(MessageType.TEST_REQUEST, _decode_test_request)
    registry.register(MessageType.TEST_READY, _decode_test_ready)
    registry.register(MessageType.TEST_RESULT, _decode_test_result)
    registry.register(MessageType.ERROR, _decode_error)
    return registry


class JsonFrameCodec:
    """Encodes and decodes framed UTF-8 JSON control envelopes (DIP)."""

    def __init__(
        self,
        registry: MessageRegistry | None = None,
        *,
        frame_reader: FrameReader = read_frame,
        frame_writer: FrameWriter = write_frame,
    ) -> None:
        self._registry = registry if registry is not None else default_registry()
        self._read_frame = frame_reader
        self._write_frame = frame_writer

    def encode(self, message: ControlMessage) -> bytes:
        envelope = {
            "v": message.version,
            "type": message.msg_type.value,
            "request_id": message.request_id,
            "payload": message.to_payload(),
        }
        return json.dumps(envelope, separators=(",", ":"), ensure_ascii=False).encode("utf-8")

    def decode(self, raw_frame: bytes) -> ControlMessage:
        try:
            text = raw_frame.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ProtocolValidationError("frame is not valid UTF-8") from exc

        try:
            envelope = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ProtocolValidationError("frame is not valid JSON") from exc

        if not isinstance(envelope, dict):
            raise ProtocolValidationError("envelope must be a JSON object")

        version = envelope.get("v")
        if isinstance(version, bool) or not isinstance(version, int):
            raise ProtocolValidationError("missing or invalid protocol version")
        if version != PROTOCOL_VERSION:
            raise ProtocolValidationError(f"unsupported protocol version: {version}")

        raw_type = envelope.get("type")
        if not isinstance(raw_type, str):
            raise ProtocolValidationError("missing message type")
        try:
            msg_type = MessageType(raw_type)
        except ValueError as exc:
            raise ProtocolValidationError(f"unknown message type: {raw_type}") from exc

        request_id = envelope.get("request_id")
        if not isinstance(request_id, str) or not request_id.strip():
            raise ProtocolValidationError("missing request_id")

        payload = envelope.get("payload")
        if not isinstance(payload, dict):
            raise ProtocolValidationError("payload must be a JSON object")

        return self._registry.decode(msg_type, request_id.strip(), version, payload)

    def send_message(self, sock: socket.socket, message: ControlMessage) -> None:
        self._write_frame(sock, self.encode(message))

    def recv_message(self, sock: socket.socket) -> ControlMessage:
        raw_frame = self._read_frame(sock)
        return self.decode(raw_frame)
