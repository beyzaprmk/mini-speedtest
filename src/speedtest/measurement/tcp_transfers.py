from __future__ import annotations

from dataclasses import dataclass
import socket
import time

CHUNK_SIZE = 65536
DUMMY_CHUNK = b"\x00" * CHUNK_SIZE


@dataclass(slots=True)
class TransferResult:
    ok: bool
    bytes_transferred: int
    elapsed_s: float
    throughput_mbps: float
    error: str | None = None


def compute_throughput_mbps(payload_bytes: int, elapsed_s: float) -> float:
    if elapsed_s <= 0.0:
        return 0.0
    return (8.0 * payload_bytes) / (elapsed_s * 1e6)


def send_download_payload(conn: socket.socket, total_bytes: int) -> TransferResult:
    remaining = total_bytes
    sent = 0
    start = time.perf_counter()
    try:
        while remaining > 0:
            view = memoryview(DUMMY_CHUNK)[: min(CHUNK_SIZE, remaining)]
            n = conn.send(view)
            if n == 0:
                elapsed = time.perf_counter() - start
                return TransferResult(False, sent, elapsed, 0.0, "EOF during send")
            sent += n
            remaining -= n
        elapsed = time.perf_counter() - start
        return TransferResult(True, sent, elapsed, compute_throughput_mbps(sent, elapsed))
    except (socket.timeout, OSError) as exc:
        elapsed = time.perf_counter() - start
        return TransferResult(False, sent, elapsed, 0.0, f"download failed: {exc}")


def recv_upload_payload(conn: socket.socket, total_bytes: int) -> TransferResult:
    remaining = total_bytes
    received = 0
    buf = bytearray(CHUNK_SIZE)
    view = memoryview(buf)
    started = False
    start = 0.0
    try:
        while remaining > 0:
            to_read = min(CHUNK_SIZE, remaining)
            if not started:
                start = time.perf_counter()
                started = True
            n = conn.recv_into(view[:to_read])
            if n == 0:
                elapsed = (time.perf_counter() - start) if started else 0.0
                return TransferResult(False, received, elapsed, 0.0, "premature EOF")
            received += n
            remaining -= n
        elapsed = time.perf_counter() - start
        return TransferResult(True, received, elapsed, compute_throughput_mbps(received, elapsed))
    except (socket.timeout, OSError) as exc:
        elapsed = (time.perf_counter() - start) if started else 0.0
        return TransferResult(False, received, elapsed, 0.0, f"upload failed: {exc}")
