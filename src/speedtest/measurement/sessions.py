from __future__ import annotations

from dataclasses import dataclass, field
import threading
import time
from typing import TYPE_CHECKING
import uuid

if TYPE_CHECKING:
    from speedtest.measurement.udp_responder import LossDelayPolicy


@dataclass(slots=True)
class Session:
    session_id: str
    client_addr: tuple[str, int]
    created_at: float = field(default_factory=time.monotonic)
    last_seen: float = field(default_factory=time.monotonic)
    udp_active: bool = False
    udp_expected_probes: int = 0
    udp_received_probes: int = 0
    udp_seen_sequences: set[int] = field(default_factory=set)
    udp_policy: LossDelayPolicy | None = None

    def touch(self) -> None:
        self.last_seen = time.monotonic()


class SessionStore:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sessions: dict[str, Session] = {}

    def create(self, client_addr: tuple[str, int]) -> Session:
        sid = uuid.uuid4().hex[:16]
        session = Session(session_id=sid, client_addr=client_addr)
        with self._lock:
            self._sessions[sid] = session
        return session

    def get(self, session_id: str) -> Session | None:
        with self._lock:
            return self._sessions.get(session_id)

    def touch(self, session_id: str) -> bool:
        with self._lock:
            s = self._sessions.get(session_id)
            if s is None:
                return False
            s.touch()
            return True

    def set_udp_window(
        self,
        session_id: str,
        expected_probes: int,
        policy: LossDelayPolicy | None = None,
    ) -> bool:
        with self._lock:
            s = self._sessions.get(session_id)
            if s is None:
                return False
            s.udp_active = True
            s.udp_expected_probes = expected_probes
            s.udp_received_probes = 0
            s.udp_seen_sequences.clear()
            s.udp_policy = policy
            s.touch()
            return True

    def record_udp_probe(self, session_id: str, seq: int) -> bool:
        """Accepts each expected sequence number once per UDP test."""
        with self._lock:
            s = self._sessions.get(session_id)
            if s is None or not s.udp_active:
                return False
            if not 0 <= seq < s.udp_expected_probes or seq in s.udp_seen_sequences:
                return False
            s.udp_seen_sequences.add(seq)
            s.udp_received_probes += 1
            s.touch()
            return True

    def remove(self, session_id: str) -> Session | None:
        with self._lock:
            return self._sessions.pop(session_id, None)

    def reap_idle(self, idle_timeout_s: float) -> list[Session]:
        now = time.monotonic()
        expired: list[Session] = []
        with self._lock:
            stale_ids = [
                sid for sid, s in self._sessions.items()
                if (now - s.last_seen) > idle_timeout_s
            ]
            for sid in stale_ids:
                expired.append(self._sessions.pop(sid))
        return expired
