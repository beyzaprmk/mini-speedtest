from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
import math
import re
from typing import Any, Literal, Protocol, runtime_checkable

PROTOCOL_VERSION = 1
MAX_SERVER_ID_LEN = 64
MAX_SESSION_ID_LEN = 16
_SERVER_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,16}$")


class ProtocolValidationError(ValueError):
    """Raised when a control message fails schema or domain validation."""


class MessageType(StrEnum):
    # Directory / TCP
    REGISTER = "REGISTER"
    DEREGISTER = "DEREGISTER"
    DISCOVER = "DISCOVER"
    DIR_ACK = "DIR_ACK"
    DIR_SERVERS = "DIR_SERVERS"

    # Measurement / TCP control
    SESSION_OPEN = "SESSION_OPEN"
    SESSION_ACK = "SESSION_ACK"
    SESSION_CLOSE = "SESSION_CLOSE"
    TEST_REQUEST = "TEST_REQUEST"
    TEST_READY = "TEST_READY"
    TEST_RESULT = "TEST_RESULT"

    # Shared
    ERROR = "ERROR"


class ErrorCode(StrEnum):
    INVALID_JSON = "INVALID_JSON"
    INVALID_FRAME = "INVALID_FRAME"
    UNSUPPORTED_VERSION = "UNSUPPORTED_VERSION"
    UNKNOWN_MESSAGE_TYPE = "UNKNOWN_MESSAGE_TYPE"
    INVALID_PAYLOAD = "INVALID_PAYLOAD"
    DUPLICATE_SERVER_ID = "DUPLICATE_SERVER_ID"
    UNKNOWN_SERVER_ID = "UNKNOWN_SERVER_ID"
    EMPTY_REGISTRY = "EMPTY_REGISTRY"
    UNKNOWN_SESSION = "UNKNOWN_SESSION"
    INVALID_STATE = "INVALID_STATE"
    TRANSFER_FAILED = "TRANSFER_FAILED"
    INTERNAL_ERROR = "INTERNAL_ERROR"


class TestKind(StrEnum):
    UPLOAD = "UPLOAD"
    DOWNLOAD = "DOWNLOAD"
    UDP = "UDP"


class LossPolicyMode(StrEnum):
    NORMAL = "NORMAL"
    SEEDED = "SEEDED"


def _require_non_empty_str(value: Any, field_name: str, *, max_len: int = 256) -> str:
    if not isinstance(value, str):
        raise ProtocolValidationError(f"{field_name} must be a string")
    trimmed = value.strip()
    if not trimmed or len(trimmed) > max_len:
        raise ProtocolValidationError(f"{field_name} must be 1..{max_len} chars")
    return trimmed


def _require_int(
    value: Any,
    field_name: str,
    *,
    min_val: int | None = None,
    max_val: int | None = None,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolValidationError(f"{field_name} must be an integer")
    if min_val is not None and value < min_val:
        raise ProtocolValidationError(f"{field_name} must be >= {min_val}")
    if max_val is not None and value > max_val:
        raise ProtocolValidationError(f"{field_name} must be <= {max_val}")
    return value


def _require_finite_number(
    value: Any,
    field_name: str,
    *,
    min_val: float | None = None,
    max_val: float | None = None,
) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ProtocolValidationError(f"{field_name} must be a finite number")
    num = float(value)
    if not math.isfinite(num):
        raise ProtocolValidationError(f"{field_name} must be finite")
    if min_val is not None and num < min_val:
        raise ProtocolValidationError(f"{field_name} must be >= {min_val}")
    if max_val is not None and num > max_val:
        raise ProtocolValidationError(f"{field_name} must be <= {max_val}")
    return num


def validate_server_id(server_id: Any) -> str:
    val = _require_non_empty_str(server_id, "server_id", max_len=MAX_SERVER_ID_LEN)
    if not _SERVER_ID_RE.fullmatch(val):
        raise ProtocolValidationError("server_id must match [A-Za-z0-9._-]{1,64}")
    return val


def validate_session_id(session_id: Any) -> str:
    val = _require_non_empty_str(session_id, "session_id", max_len=MAX_SESSION_ID_LEN)
    if not _SESSION_ID_RE.fullmatch(val):
        raise ProtocolValidationError("session_id must be ASCII [A-Za-z0-9_-]{1,16}")
    return val


def validate_port(port: Any, field_name: str = "port") -> int:
    return _require_int(port, field_name, min_val=1, max_val=65535)


@runtime_checkable
class ControlMessage(Protocol):
    msg_type: MessageType
    version: int
    request_id: str

    def to_payload(self) -> dict[str, Any]:
        ...


@dataclass(frozen=True, slots=True)
class ServerEndpoint:
    server_id: str
    host: str
    tcp_port: int
    udp_port: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "server_id", validate_server_id(self.server_id))
        object.__setattr__(self, "host", _require_non_empty_str(self.host, "host"))
        object.__setattr__(self, "tcp_port", validate_port(self.tcp_port, "tcp_port"))
        object.__setattr__(self, "udp_port", validate_port(self.udp_port, "udp_port"))

    def to_dict(self) -> dict[str, Any]:
        return {
            "server_id": self.server_id,
            "host": self.host,
            "tcp_port": self.tcp_port,
            "udp_port": self.udp_port,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ServerEndpoint:
        if not isinstance(data, dict):
            raise ProtocolValidationError("server entry must be an object")
        return cls(
            server_id=data.get("server_id"),
            host=data.get("host"),
            tcp_port=data.get("tcp_port"),
            udp_port=data.get("udp_port"),
        )


@dataclass(frozen=True, slots=True)
class RegisterMessage:
    request_id: str
    server: ServerEndpoint
    version: int = PROTOCOL_VERSION
    msg_type: Literal[MessageType.REGISTER] = field(default=MessageType.REGISTER, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request_id", _require_non_empty_str(self.request_id, "request_id", max_len=64))
        _require_int(self.version, "version", min_val=PROTOCOL_VERSION, max_val=PROTOCOL_VERSION)

    def to_payload(self) -> dict[str, Any]:
        return {"server": self.server.to_dict()}


@dataclass(frozen=True, slots=True)
class DeregisterMessage:
    request_id: str
    server_id: str
    version: int = PROTOCOL_VERSION
    msg_type: Literal[MessageType.DEREGISTER] = field(default=MessageType.DEREGISTER, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request_id", _require_non_empty_str(self.request_id, "request_id", max_len=64))
        object.__setattr__(self, "server_id", validate_server_id(self.server_id))
        _require_int(self.version, "version", min_val=PROTOCOL_VERSION, max_val=PROTOCOL_VERSION)

    def to_payload(self) -> dict[str, Any]:
        return {"server_id": self.server_id}


@dataclass(frozen=True, slots=True)
class DiscoverMessage:
    request_id: str
    version: int = PROTOCOL_VERSION
    msg_type: Literal[MessageType.DISCOVER] = field(default=MessageType.DISCOVER, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request_id", _require_non_empty_str(self.request_id, "request_id", max_len=64))
        _require_int(self.version, "version", min_val=PROTOCOL_VERSION, max_val=PROTOCOL_VERSION)

    def to_payload(self) -> dict[str, Any]:
        return {}


@dataclass(frozen=True, slots=True)
class DirectoryAckMessage:
    request_id: str
    status: str
    version: int = PROTOCOL_VERSION
    msg_type: Literal[MessageType.DIR_ACK] = field(default=MessageType.DIR_ACK, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request_id", _require_non_empty_str(self.request_id, "request_id", max_len=64))
        object.__setattr__(self, "status", _require_non_empty_str(self.status, "status", max_len=64))
        _require_int(self.version, "version", min_val=PROTOCOL_VERSION, max_val=PROTOCOL_VERSION)

    def to_payload(self) -> dict[str, Any]:
        return {"status": self.status}


@dataclass(frozen=True, slots=True)
class DirectoryServersMessage:
    request_id: str
    servers: tuple[ServerEndpoint, ...]
    version: int = PROTOCOL_VERSION
    msg_type: Literal[MessageType.DIR_SERVERS] = field(default=MessageType.DIR_SERVERS, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request_id", _require_non_empty_str(self.request_id, "request_id", max_len=64))
        _require_int(self.version, "version", min_val=PROTOCOL_VERSION, max_val=PROTOCOL_VERSION)

    def to_payload(self) -> dict[str, Any]:
        return {"servers": [s.to_dict() for s in self.servers]}


@dataclass(frozen=True, slots=True)
class SessionOpenMessage:
    request_id: str
    client_id: str
    version: int = PROTOCOL_VERSION
    msg_type: Literal[MessageType.SESSION_OPEN] = field(default=MessageType.SESSION_OPEN, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request_id", _require_non_empty_str(self.request_id, "request_id", max_len=64))
        object.__setattr__(self, "client_id", _require_non_empty_str(self.client_id, "client_id", max_len=64))
        _require_int(self.version, "version", min_val=PROTOCOL_VERSION, max_val=PROTOCOL_VERSION)

    def to_payload(self) -> dict[str, Any]:
        return {"client_id": self.client_id}


@dataclass(frozen=True, slots=True)
class SessionAckMessage:
    request_id: str
    session_id: str
    udp_port: int
    version: int = PROTOCOL_VERSION
    msg_type: Literal[MessageType.SESSION_ACK] = field(default=MessageType.SESSION_ACK, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request_id", _require_non_empty_str(self.request_id, "request_id", max_len=64))
        object.__setattr__(self, "session_id", validate_session_id(self.session_id))
        object.__setattr__(self, "udp_port", validate_port(self.udp_port, "udp_port"))
        _require_int(self.version, "version", min_val=PROTOCOL_VERSION, max_val=PROTOCOL_VERSION)

    def to_payload(self) -> dict[str, Any]:
        return {"session_id": self.session_id, "udp_port": self.udp_port}


@dataclass(frozen=True, slots=True)
class SessionCloseMessage:
    request_id: str
    session_id: str
    version: int = PROTOCOL_VERSION
    msg_type: Literal[MessageType.SESSION_CLOSE] = field(default=MessageType.SESSION_CLOSE, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request_id", _require_non_empty_str(self.request_id, "request_id", max_len=64))
        object.__setattr__(self, "session_id", validate_session_id(self.session_id))
        _require_int(self.version, "version", min_val=PROTOCOL_VERSION, max_val=PROTOCOL_VERSION)

    def to_payload(self) -> dict[str, Any]:
        return {"session_id": self.session_id}


@dataclass(frozen=True, slots=True)
class TestRequestMessage:
    request_id: str
    session_id: str
    kind: TestKind
    payload_bytes: int = 0
    probe_count: int = 0
    probe_timeout_ms: int = 500
    probe_interval_ms: int = 0
    # None means "use the value the server was started with".
    drop_prob: float | None = None
    delay_ms: float | None = None
    seed: int | None = None
    version: int = PROTOCOL_VERSION
    msg_type: Literal[MessageType.TEST_REQUEST] = field(default=MessageType.TEST_REQUEST, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request_id", _require_non_empty_str(self.request_id, "request_id", max_len=64))
        object.__setattr__(self, "session_id", validate_session_id(self.session_id))
        kind = self.kind if isinstance(self.kind, TestKind) else TestKind(str(self.kind))
        object.__setattr__(self, "kind", kind)
        payload_bytes = _require_int(self.payload_bytes, "payload_bytes", min_val=0)
        probe_count = _require_int(self.probe_count, "probe_count", min_val=0)
        timeout_ms = _require_int(self.probe_timeout_ms, "probe_timeout_ms", min_val=1, max_val=60_000)
        interval_ms = _require_int(self.probe_interval_ms, "probe_interval_ms", min_val=0, max_val=60_000)
        drop_prob = self.drop_prob
        if drop_prob is not None:
            drop_prob = _require_finite_number(drop_prob, "drop_prob", min_val=0.0, max_val=100.0)
        delay_ms = self.delay_ms
        if delay_ms is not None:
            delay_ms = _require_finite_number(delay_ms, "delay_ms", min_val=0.0, max_val=60_000.0)
        if kind in (TestKind.UPLOAD, TestKind.DOWNLOAD) and payload_bytes <= 0:
            raise ProtocolValidationError("payload_bytes must be > 0 for TCP tests")
        if kind == TestKind.UDP and probe_count <= 0:
            raise ProtocolValidationError("probe_count must be > 0 for UDP tests")
        if self.seed is not None:
            _require_int(self.seed, "seed")
        _require_int(self.version, "version", min_val=PROTOCOL_VERSION, max_val=PROTOCOL_VERSION)
        object.__setattr__(self, "payload_bytes", payload_bytes)
        object.__setattr__(self, "probe_count", probe_count)
        object.__setattr__(self, "probe_timeout_ms", timeout_ms)
        object.__setattr__(self, "probe_interval_ms", interval_ms)
        object.__setattr__(self, "drop_prob", drop_prob)
        object.__setattr__(self, "delay_ms", delay_ms)

    def to_payload(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "kind": self.kind.value,
            "payload_bytes": self.payload_bytes,
            "probe_count": self.probe_count,
            "probe_timeout_ms": self.probe_timeout_ms,
            "probe_interval_ms": self.probe_interval_ms,
            "drop_prob": self.drop_prob,
            "delay_ms": self.delay_ms,
            "seed": self.seed,
        }


@dataclass(frozen=True, slots=True)
class TestReadyMessage:
    request_id: str
    session_id: str
    kind: TestKind
    payload_bytes: int = 0
    version: int = PROTOCOL_VERSION
    msg_type: Literal[MessageType.TEST_READY] = field(default=MessageType.TEST_READY, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request_id", _require_non_empty_str(self.request_id, "request_id", max_len=64))
        object.__setattr__(self, "session_id", validate_session_id(self.session_id))
        kind = self.kind if isinstance(self.kind, TestKind) else TestKind(str(self.kind))
        object.__setattr__(self, "kind", kind)
        object.__setattr__(self, "payload_bytes", _require_int(self.payload_bytes, "payload_bytes", min_val=0))
        _require_int(self.version, "version", min_val=PROTOCOL_VERSION, max_val=PROTOCOL_VERSION)

    def to_payload(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "kind": self.kind.value,
            "payload_bytes": self.payload_bytes,
        }


@dataclass(frozen=True, slots=True)
class TestResultMessage:
    request_id: str
    session_id: str
    kind: TestKind
    ok: bool
    bytes_transferred: int = 0
    elapsed_s: float = 0.0
    throughput_mbps: float = 0.0
    probes_sent: int = 0
    timely_replies: int = 0
    unsuccessful_probes: int = 0
    probes_received: int = 0
    loss_pct: float | None = None
    rtt_min_ms: float | None = None
    rtt_avg_ms: float | None = None
    rtt_max_ms: float | None = None
    error: str | None = None
    version: int = PROTOCOL_VERSION
    msg_type: Literal[MessageType.TEST_RESULT] = field(default=MessageType.TEST_RESULT, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request_id", _require_non_empty_str(self.request_id, "request_id", max_len=64))
        object.__setattr__(self, "session_id", validate_session_id(self.session_id))
        kind = self.kind if isinstance(self.kind, TestKind) else TestKind(str(self.kind))
        object.__setattr__(self, "kind", kind)
        if not isinstance(self.ok, bool):
            raise ProtocolValidationError("ok must be a boolean")
        object.__setattr__(self, "bytes_transferred", _require_int(self.bytes_transferred, "bytes_transferred", min_val=0))
        object.__setattr__(self, "elapsed_s", _require_finite_number(self.elapsed_s, "elapsed_s", min_val=0.0))
        object.__setattr__(self, "throughput_mbps", _require_finite_number(self.throughput_mbps, "throughput_mbps", min_val=0.0))
        object.__setattr__(self, "probes_sent", _require_int(self.probes_sent, "probes_sent", min_val=0))
        object.__setattr__(self, "timely_replies", _require_int(self.timely_replies, "timely_replies", min_val=0))
        object.__setattr__(self, "unsuccessful_probes", _require_int(self.unsuccessful_probes, "unsuccessful_probes", min_val=0))
        object.__setattr__(self, "probes_received", _require_int(self.probes_received, "probes_received", min_val=0))
        if self.loss_pct is not None:
            _require_finite_number(self.loss_pct, "loss_pct", min_val=0.0, max_val=100.0)
        for metric_name in ("rtt_min_ms", "rtt_avg_ms", "rtt_max_ms"):
            val = getattr(self, metric_name)
            if val is not None:
                _require_finite_number(val, metric_name, min_val=0.0)
        _require_int(self.version, "version", min_val=PROTOCOL_VERSION, max_val=PROTOCOL_VERSION)

    def to_payload(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "kind": self.kind.value,
            "ok": self.ok,
            "bytes_transferred": self.bytes_transferred,
            "elapsed_s": self.elapsed_s,
            "throughput_mbps": self.throughput_mbps,
            "probes_sent": self.probes_sent,
            "timely_replies": self.timely_replies,
            "unsuccessful_probes": self.unsuccessful_probes,
            "probes_received": self.probes_received,
            "loss_pct": self.loss_pct,
            "rtt_min_ms": self.rtt_min_ms,
            "rtt_avg_ms": self.rtt_avg_ms,
            "rtt_max_ms": self.rtt_max_ms,
            "error": self.error,
        }


@dataclass(frozen=True, slots=True)
class ErrorMessage:
    request_id: str
    code: ErrorCode
    message: str
    version: int = PROTOCOL_VERSION
    msg_type: Literal[MessageType.ERROR] = field(default=MessageType.ERROR, init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "request_id", _require_non_empty_str(self.request_id, "request_id", max_len=64))
        code = self.code if isinstance(self.code, ErrorCode) else ErrorCode(str(self.code))
        object.__setattr__(self, "code", code)
        object.__setattr__(self, "message", _require_non_empty_str(self.message, "message", max_len=512))
        _require_int(self.version, "version", min_val=PROTOCOL_VERSION, max_val=PROTOCOL_VERSION)

    def to_payload(self) -> dict[str, Any]:
        return {"code": self.code.value, "message": self.message}
