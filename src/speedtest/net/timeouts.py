from __future__ import annotations

from dataclasses import dataclass
import socket
import time


@dataclass(frozen=True, slots=True)
class TimeoutConfig:
    connect_s: float = 5.0
    control_s: float = 5.0
    transfer_s: float = 10.0
    idle_session_s: float = 30.0
    udp_probe_s: float = 0.5


class Deadline:
    def __init__(self, timeout_s: float) -> None:
        self._end = time.monotonic() + max(0.0, timeout_s)

    def remaining(self) -> float:
        return max(0.0, self._end - time.monotonic())

    def expired(self) -> bool:
        return time.monotonic() >= self._end

    def apply_to_socket(self, sock: socket.socket) -> float:
        rem = self.remaining()
        sock.settimeout(rem if rem > 0.0 else 0.0001)
        return rem
