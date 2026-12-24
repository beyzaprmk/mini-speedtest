from __future__ import annotations

import random
import socket
import threading
from typing import Callable

from speedtest.measurement.sessions import SessionStore

MAX_DELAY_MS = 60_000.0


class LossDelayPolicy:

    def __init__(
        self,
        drop_prob: float = 0.0,
        delay_ms: float = 0.0,
        seed: int | None = None,
    ) -> None:
        if not (0.0 <= drop_prob <= 100.0):
            raise ValueError("drop_prob must be in [0.0, 100.0]")
        if not (0.0 <= delay_ms <= MAX_DELAY_MS):
            raise ValueError(f"delay_ms must be in [0.0, {MAX_DELAY_MS}]")
        self.drop_prob = float(drop_prob)
        self.delay_ms = float(delay_ms)
        self._rng = random.Random(seed)
        self._lock = threading.Lock()

    def should_drop(self) -> bool:
        if self.drop_prob <= 0.0:
            return False
        if self.drop_prob >= 100.0:
            return True
        with self._lock:
            return (self._rng.random() * 100.0) < self.drop_prob


class UdpResponder:

    def __init__(
        self,
        sock: socket.socket,
        sessions: SessionStore,
        policy: LossDelayPolicy,
        pack_reply: Callable[[str, int, bytes], bytes],
        unpack_probe: Callable[[bytes], tuple[str, int, bytes] | None],
    ) -> None:
        self._sock = sock
        self._sessions = sessions
        self._policy = policy
        self._pack_reply = pack_reply
        self._unpack_probe = unpack_probe
        self._stop = threading.Event()
        self._timers_lock = threading.Lock()
        self._timers: set[threading.Timer] = set()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._sock.settimeout(0.5)
        self._thread = threading.Thread(target=self._loop, name="udp-responder", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None
        with self._timers_lock:
            for timer in self._timers:
                timer.cancel()
            self._timers.clear()

    def _send_reply(
        self,
        payload: bytes,
        addr: tuple[str, int],
        timer: threading.Timer | None,
    ) -> None:
        if timer is not None:
            with self._timers_lock:
                self._timers.discard(timer)
        if self._stop.is_set():
            return
        try:
            self._sock.sendto(payload, addr)
        except OSError:
            pass

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self._sock.recvfrom(4096)
            except socket.timeout:
                continue
            except OSError:
                break

            parsed = self._unpack_probe(data)
            if parsed is None:
                continue
            session_id, seq, echo = parsed

            session = self._sessions.get(session_id)
            if session is None or not session.udp_active:
                continue
            if not self._sessions.record_udp_probe(session_id):
                continue

            effective_policy = self._policy
            if session.udp_drop_prob is not None or session.udp_delay_ms is not None:
                drop = self._policy.drop_prob if session.udp_drop_prob is None else session.udp_drop_prob
                delay = self._policy.delay_ms if session.udp_delay_ms is None else session.udp_delay_ms
                seed = session.udp_seed if session.udp_seed is not None else None
                effective_policy = LossDelayPolicy(drop_prob=drop, delay_ms=delay, seed=seed)

            if effective_policy.should_drop():
                continue

            reply = self._pack_reply(session_id, seq, echo)
            delay_s = effective_policy.delay_ms / 1000.0
            if delay_s <= 0.0:
                self._send_reply(reply, addr, None)
                continue

            holder: list[threading.Timer] = []

            def _fire() -> None:
                self._send_reply(reply, addr, holder[0] if holder else None)

            timer = threading.Timer(delay_s, _fire)
            holder.append(timer)
            timer.daemon = True
            with self._timers_lock:
                self._timers.add(timer)
            timer.start()
