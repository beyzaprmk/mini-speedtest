from __future__ import annotations

import socket
import struct
import unittest

from speedtest.net.framing import (
    LEN_STRUCT,
    MAX_FRAME_BYTES,
    FrameTooLargeError,
    PeerDisconnectedError,
    read_frame,
    recv_exact,
    send_all,
    write_frame,
)
from speedtest.measurement.tcp_transfers import recv_upload_payload


class _ScriptedSocket:
    """Deterministic socket double supporting partial recv_into, EOF, timeout, and socketpair."""

    def __init__(
        self,
        *,
        recv_chunks: list[bytes | Exception] | None = None,
        send_limits: list[int | Exception] | None = None,
    ) -> None:
        self._recv_chunks = list(recv_chunks or [])
        self._send_limits = list(send_limits or [])
        self.sent = bytearray()
        self.closed = False

    def recv_into(self, view: memoryview) -> int:
        if not self._recv_chunks:
            return 0
        item = self._recv_chunks.pop(0)
        if isinstance(item, BaseException):
            raise item
        n = min(len(view), len(item))
        view[:n] = item[:n]
        if n < len(item):
            self._recv_chunks.insert(0, item[n:])
        return n

    def send(self, view: memoryview) -> int:
        if not self._send_limits:
            self.sent.extend(view)
            return len(view)
        item = self._send_limits.pop(0)
        if isinstance(item, BaseException):
            raise item
        n = min(len(view), item)
        self.sent.extend(view[:n])
        return n

    def close(self) -> None:
        self.closed = True


class FramingTests(unittest.TestCase):
    def test_recv_exact_handles_partial_reads_and_coalesced_tail(self) -> None:
        payload = b'{"v":1,"type":"DISCOVER"}'
        frame = LEN_STRUCT.pack(len(payload)) + payload
        tail = b"NEXT_FRAME_BYTES"
        stream = frame + tail
        # Force 1-byte and 3-byte reads across header/body boundary.
        chunks = [stream[i : i + 2] for i in range(0, len(stream), 2)]
        sock = _ScriptedSocket(recv_chunks=chunks)

        out = read_frame(sock)  # type: ignore[arg-type]
        self.assertEqual(out, payload)

        leftover = recv_exact(sock, len(tail))  # type: ignore[arg-type]
        self.assertEqual(leftover, tail)

    def test_eof_raises_peer_disconnected_not_timeout(self) -> None:
        sock = _ScriptedSocket(recv_chunks=[b"\x00\x00", b""])
        with self.assertRaises(PeerDisconnectedError):
            recv_exact(sock, 4)  # type: ignore[arg-type]

    def test_socket_timeout_propagates_distinct_from_eof(self) -> None:
        sock = _ScriptedSocket(recv_chunks=[b"\x00\x00\x00", socket.timeout("timed out")])
        with self.assertRaises(socket.timeout):
            recv_exact(sock, 4)  # type: ignore[arg-type]

    def test_t9_premature_tcp_eof_is_failed_upload(self) -> None:
        receiver, sender = socket.socketpair()
        sender.close()
        try:
            receiver.settimeout(1.0)
            result = recv_upload_payload(receiver, 10)
            self.assertFalse(result.ok)
            self.assertEqual(result.bytes_transferred, 0)
            self.assertEqual(result.error, "premature EOF")
        finally:
            receiver.close()

    def test_read_frame_rejects_oversized_header(self) -> None:
        bad_header = LEN_STRUCT.pack(MAX_FRAME_BYTES + 1)
        sock = _ScriptedSocket(recv_chunks=[bad_header])
        with self.assertRaises(FrameTooLargeError):
            read_frame(sock)  # type: ignore[arg-type]

    def test_write_frame_rejects_oversized_payload(self) -> None:
        sock = _ScriptedSocket()
        with self.assertRaises(FrameTooLargeError):
            write_frame(sock, b"x" * (MAX_FRAME_BYTES + 1))  # type: ignore[arg-type]

    def test_send_all_handles_partial_writes(self) -> None:
        data = b"abcdefghij"
        sock = _ScriptedSocket(send_limits=[2, 3, 5])
        send_all(sock, data)  # type: ignore[arg-type]
        self.assertEqual(bytes(sock.sent), data)

    def test_socketpair_roundtrip_two_frames(self) -> None:
        left, right = socket.socketpair()
        try:
            left.settimeout(2.0)
            right.settimeout(2.0)
            msg1 = b'{"seq":1}'
            msg2 = b'{"seq":2}'
            write_frame(left, msg1)
            write_frame(left, msg2)
            self.assertEqual(read_frame(right), msg1)
            self.assertEqual(read_frame(right), msg2)
        finally:
            left.close()
            right.close()


if __name__ == "__main__":
    unittest.main()
