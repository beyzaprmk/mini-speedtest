from __future__ import annotations

import socket
import struct

LEN_STRUCT = struct.Struct("!I")
MAX_FRAME_BYTES = 1_048_576


class PeerDisconnectedError(ConnectionError):
    """TCP EOF (recv -> 0 bytes); timeout sayılmaz."""


class FrameTooLargeError(ValueError):
    """Kontrol çerçevesi üst sınırını aştı."""


def send_all(sock: socket.socket, data: bytes | bytearray | memoryview) -> None:
    view = memoryview(data)
    total = len(view)
    sent = 0
    while sent < total:
        n = sock.send(view[sent:])
        if n == 0:
            raise PeerDisconnectedError("EOF during send")
        sent += n


def recv_exact(sock: socket.socket, length: int) -> bytes:
    if length < 0:
        raise ValueError("length must be >= 0")
    if length == 0:
        return b""
    buf = bytearray(length)
    view = memoryview(buf)
    received = 0
    while received < length:
        n = sock.recv_into(view[received:])
        if n == 0:
            raise PeerDisconnectedError(f"EOF after {received}/{length} bytes")
        received += n
    return bytes(buf)


def write_frame(sock: socket.socket, payload: bytes) -> None:
    if len(payload) > MAX_FRAME_BYTES:
        raise FrameTooLargeError(f"frame size {len(payload)} exceeds {MAX_FRAME_BYTES}")
    # Header and body go out in one write: two small writes would trigger the
    # Nagle/delayed-ACK stall (~40 ms) and distort upload timing.
    send_all(sock, LEN_STRUCT.pack(len(payload)) + payload)


def read_frame(sock: socket.socket) -> bytes:
    header = recv_exact(sock, LEN_STRUCT.size)
    (length,) = LEN_STRUCT.unpack(header)
    if length > MAX_FRAME_BYTES:
        raise FrameTooLargeError(f"frame size {length} exceeds {MAX_FRAME_BYTES}")
    return recv_exact(sock, length)
