from __future__ import annotations

import logging
import random
import socket
import threading
from typing import Callable

from speedtest.measurement.sessions import SessionStore

logger = logging.getLogger(__name__)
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

    def derive(
        self,
        drop_prob: float | None = None,
        delay_ms: float | None = None,
        seed: int | None = None,
    ) -> LossDelayPolicy:
        """Policy for one UDP test; omitted values fall back to this policy.

        The result owns its random generator, so a seed reproduces the drop
        pattern of the whole test and concurrent tests do not disturb it.
        """
        if seed is None:
            with self._lock:
                seed = self._rng.getrandbits(64)
        return LossDelayPolicy(
            drop_prob=self.drop_prob if drop_prob is None else drop_prob,
            delay_ms=self.delay_ms if delay_ms is None else delay_ms,
            seed=seed,
        )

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

    def _schedule_reply(self, payload: bytes, addr: tuple[str, int], delay_s: float) -> None:
        # Separate scope per reply: each timer must keep its own payload and address.
        def _fire() -> None:
            self._send_reply(payload, addr, timer)

        timer = threading.Timer(delay_s, _fire)
        timer.daemon = True
        with self._timers_lock:
            self._timers.add(timer)
        timer.start()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self._sock.recvfrom(4096)
            except socket.timeout:
                continue
            except OSError:
                if self._stop.is_set() or self._sock.fileno() == -1:
                    break
                # e.g. Windows reports an earlier ICMP "port unreachable" here.
                continue

            try:
                self._handle_datagram(data, addr)
            except Exception:
                # One bad datagram must never stop UDP service for everyone.
                logger.exception("Failed to process UDP datagram from %s", addr)

    def _handle_datagram(self, data: bytes, addr: tuple[str, int]) -> None:
        parsed = self._unpack_probe(data)
        if parsed is None:
            return
        session_id, seq, echo = parsed

        session = self._sessions.get(session_id)
        if session is None or not self._sessions.record_udp_probe(session_id, seq):
            return

        policy = session.udp_policy if session.udp_policy is not None else self._policy
        if policy.should_drop():
            return

        reply = self._pack_reply(session_id, seq, echo)
        if policy.delay_ms <= 0.0:
            self._send_reply(reply, addr, None)
        else:
            self._schedule_reply(reply, addr, policy.delay_ms / 1000.0)
