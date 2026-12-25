from __future__ import annotations

from dataclasses import dataclass
import struct

# 16-byte session_id + uint32 seq + uint8 kind (1=probe, 2=reply)
HEADER_STRUCT = struct.Struct("!16sIB")
KIND_PROBE = 1
KIND_REPLY = 2


@dataclass(frozen=True, slots=True)
class UdpPacket:
    session_id: str
    seq: int
    kind: int
    echo: bytes = b""

    def pack(self) -> bytes:
        sid_bytes = self.session_id.encode("ascii")[:16].ljust(16, b"\x00")
        return HEADER_STRUCT.pack(sid_bytes, self.seq, self.kind) + self.echo

    @classmethod
    def unpack(cls, data: bytes) -> UdpPacket | None:
        if len(data) < HEADER_STRUCT.size:
            return None
        sid_raw, seq, kind = HEADER_STRUCT.unpack_from(data, 0)
        if kind not in (KIND_PROBE, KIND_REPLY):
            return None
        try:
            sid = sid_raw.rstrip(b"\x00").decode("ascii", errors="strict")
        except UnicodeDecodeError:
            return None
        return cls(session_id=sid, seq=seq, kind=kind, echo=data[HEADER_STRUCT.size :])
