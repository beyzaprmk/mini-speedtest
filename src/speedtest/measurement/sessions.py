from __future__ import annotations

from dataclasses import dataclass, field
import random
import threading
import time
from typing import Callable
import uuid


@dataclass(frozen=True, slots=True)
class SessionSnapshot:
    session_id: str
    client_addr: tuple[str, int]
    created_at: float
    last_seen: float
    udp_active: bool
    udp_expected_probes: int
    udp_received_probes: int
    udp_replied_probes: int
    udp_drop_prob: float | None
    udp_delay_ms: float | None
    udp_seed: int | None


@dataclass(slots=True)
class Session:
    session_id: str
    client_addr: tuple[str, int]
    created_at: float = field(default_factory=time.monotonic)
    last_seen: float = field(default_factory=time.monotonic)
    udp_active: bool = False
    udp_expected_probes: int = 0
    udp_received_probes: int = 0
    udp_replied_probes: int = 0
    udp_drop_prob: float | None = None
    udp_delay_ms: float | None = None
    udp_seed: int | None = None
    udp_rng: random.Random | None = None
    udp_seen_sequences: set[int] = field(default_factory=set)
    udp_completed_sequences: set[int] = field(default_factory=set)
    udp_completion: threading.Event = field(default_factory=threading.Event)

    def touch(self) -> None:
        self.last_seen = time.monotonic()


class SessionStore:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sessions: dict[str, Session] = {}

    @staticmethod
    def _snapshot(session: Session) -> SessionSnapshot:
        return SessionSnapshot(
            session_id=session.session_id,
            client_addr=session.client_addr,
            created_at=session.created_at,
            last_seen=session.last_seen,
            udp_active=session.udp_active,
            udp_expected_probes=session.udp_expected_probes,
            udp_received_probes=session.udp_received_probes,
            udp_replied_probes=session.udp_replied_probes,
            udp_drop_prob=session.udp_drop_prob,
            udp_delay_ms=session.udp_delay_ms,
            udp_seed=session.udp_seed,
        )

    def create(self, client_addr: tuple[str, int]) -> SessionSnapshot:
        sid = uuid.uuid4().hex[:16]
        session = Session(session_id=sid, client_addr=client_addr)
        with self._lock:
            self._sessions[sid] = session
            return self._snapshot(session)

    def get(self, session_id: str) -> SessionSnapshot | None:
        with self._lock:
            session = self._sessions.get(session_id)
            return None if session is None else self._snapshot(session)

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
        *,
        drop_prob: float | None = None,
        delay_ms: float | None = None,
        seed: int | None = None,
    ) -> bool:
        with self._lock:
            s = self._sessions.get(session_id)
            if s is None:
                return False
            s.udp_active = True
            s.udp_expected_probes = expected_probes
            s.udp_received_probes = 0
            s.udp_replied_probes = 0
            s.udp_drop_prob = drop_prob
            s.udp_delay_ms = delay_ms
            s.udp_seed = seed
            s.udp_rng = random.Random(seed)
            s.udp_seen_sequences.clear()
            s.udp_completed_sequences.clear()
            s.udp_completion = threading.Event()
            s.touch()
            return True

    def record_udp_probe(self, session_id: str, seq: int) -> bool:
        with self._lock:
            s = self._sessions.get(session_id)
            if (
                s is None
                or not s.udp_active
                or seq < 0
                or seq >= s.udp_expected_probes
                or seq in s.udp_seen_sequences
            ):
                return False
            s.udp_seen_sequences.add(seq)
            s.udp_received_probes += 1
            s.touch()
            return True

    def should_drop_udp_probe(self, session_id: str, fallback: Callable[[], bool]) -> bool:
        with self._lock:
            s = self._sessions.get(session_id)
            if s is None or not s.udp_active:
                return True
            if s.udp_drop_prob is None or s.udp_rng is None:
                return fallback()
            if s.udp_drop_prob <= 0.0:
                return False
            if s.udp_drop_prob >= 100.0:
                return True
            return (s.udp_rng.random() * 100.0) < s.udp_drop_prob

    def complete_udp_probe(self, session_id: str, seq: int, *, replied: bool) -> bool:
        with self._lock:
            s = self._sessions.get(session_id)
            if (
                s is None
                or not s.udp_active
                or seq not in s.udp_seen_sequences
                or seq in s.udp_completed_sequences
            ):
                return False
            s.udp_completed_sequences.add(seq)
            if replied:
                s.udp_replied_probes += 1
            s.touch()
            if len(s.udp_completed_sequences) >= s.udp_expected_probes:
                s.udp_completion.set()
            return True

    def wait_for_udp_completion(self, session_id: str, timeout_s: float) -> bool:
        with self._lock:
            s = self._sessions.get(session_id)
            if s is None or not s.udp_active:
                return False
            completion = s.udp_completion
        return completion.wait(timeout_s)

    def finish_udp_window(self, session_id: str) -> SessionSnapshot | None:
        with self._lock:
            s = self._sessions.get(session_id)
            if s is None:
                return None
            s.udp_active = False
            s.udp_rng = None
            s.touch()
            return self._snapshot(s)

    def remove(self, session_id: str) -> Session | None:
        with self._lock:
            return self._sessions.pop(session_id, None)

    def reap_idle(self, idle_timeout_s: float) -> list[SessionSnapshot]:
        now = time.monotonic()
        expired: list[SessionSnapshot] = []
        with self._lock:
            stale_ids = [
                sid for sid, s in self._sessions.items()
                if not s.udp_active and (now - s.last_seen) > idle_timeout_s
            ]
            for sid in stale_ids:
                expired.append(self._snapshot(self._sessions.pop(sid)))
        return expired
