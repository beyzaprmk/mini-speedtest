from __future__ import annotations

from dataclasses import dataclass, field
import socket
import time

from speedtest.protocol.udp_packet import KIND_PROBE, KIND_REPLY, UdpPacket

PROBE_ECHO = b"probe"


@dataclass(slots=True)
class ProbeStats:
    sent: int = 0
    late_replies_ignored: int = 0
    elapsed_s: float = 0.0
    rtts_ms: list[float] = field(default_factory=list)

    @property
    def timely(self) -> int:
        return len(self.rtts_ms)

    @property
    def unsuccessful(self) -> int:
        return self.sent - self.timely

    @property
    def loss_pct(self) -> float | None:
        return 100.0 * self.unsuccessful / self.sent if self.sent else None

    @property
    def rtt_min_ms(self) -> float | None:
        return min(self.rtts_ms) if self.rtts_ms else None

    @property
    def rtt_avg_ms(self) -> float | None:
        return sum(self.rtts_ms) / len(self.rtts_ms) if self.rtts_ms else None

    @property
    def rtt_max_ms(self) -> float | None:
        return max(self.rtts_ms) if self.rtts_ms else None

    @property
    def jitter_ms(self) -> float | None:
        """Mean absolute difference between consecutive RTT samples."""
        if len(self.rtts_ms) < 2:
            return None
        diffs = [abs(b - a) for a, b in zip(self.rtts_ms, self.rtts_ms[1:])]
        return sum(diffs) / len(diffs)


def run_probes(
    target: tuple[str, int],
    session_id: str,
    *,
    count: int,
    timeout_s: float,
    interval_s: float = 0.0,
) -> ProbeStats:
    """Sends probes one at a time; each has its own fixed deadline."""
    stats = ProbeStats()
    start = time.perf_counter()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        for seq in range(count):
            _probe_once(sock, target, session_id, seq, timeout_s, stats)
            if interval_s > 0.0 and seq + 1 < count:
                time.sleep(interval_s)
    stats.elapsed_s = time.perf_counter() - start
    return stats


def _probe_once(
    sock: socket.socket,
    target: tuple[str, int],
    session_id: str,
    seq: int,
    timeout_s: float,
    stats: ProbeStats,
) -> None:
    packet = UdpPacket(session_id=session_id, seq=seq, kind=KIND_PROBE, echo=PROBE_ECHO).pack()
    stats.sent += 1
    send_t = time.perf_counter()
    deadline = send_t + timeout_s
    try:
        sock.sendto(packet, target)
    except OSError:
        return  # e.g. network briefly unreachable: this probe failed, keep testing

    while True:
        # Always the time left until the original deadline, so unrelated,
        # duplicate and late datagrams cannot extend it.
        remaining = deadline - time.perf_counter()
        if remaining <= 0.0:
            return
        sock.settimeout(remaining)
        try:
            raw, _ = sock.recvfrom(4096)
        except socket.timeout:
            return
        except OSError:
            continue  # e.g. ICMP "port unreachable" on Windows; wait for the deadline
        now = time.perf_counter()

        reply = UdpPacket.unpack(raw)
        if reply is None or reply.kind != KIND_REPLY or reply.session_id != session_id:
            continue
        if reply.seq == seq and now <= deadline:
            stats.rtts_ms.append((now - send_t) * 1000.0)
            return
        stats.late_replies_ignored += 1
