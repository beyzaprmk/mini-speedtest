from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import logging
import signal
import socket
import sys
import threading

from speedtest.measurement.handler import MeasurementConnectionHandler
from speedtest.measurement.registrar import DirectoryRegistrar
from speedtest.measurement.sessions import SessionStore
from speedtest.measurement.udp_responder import LossDelayPolicy, UdpResponder
from speedtest.net.timeouts import TimeoutConfig
from speedtest.protocol.codec import JsonFrameCodec
from speedtest.protocol.messages import ServerEndpoint
from speedtest.protocol.udp_packet import KIND_PROBE, KIND_REPLY, UdpPacket

logger = logging.getLogger(__name__)


def _resolve_advertise_host(host: str, directory_addr: tuple[str, int] | None) -> str:
    """Address clients should use when bound to all interfaces.

    Connecting a UDP socket sends no traffic; it only makes the OS choose the
    local address it would use to reach the Directory Server.
    """
    if host != "0.0.0.0":
        return host
    if directory_addr is not None:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                probe.connect(directory_addr)
                return str(probe.getsockname()[0])
        except OSError as exc:
            logger.warning("Could not determine a local address for %s: %s", directory_addr, exc)
    return "127.0.0.1"


def _unpack_probe(data: bytes) -> tuple[str, int, bytes] | None:
    pkt = UdpPacket.unpack(data)
    if pkt is None or pkt.kind != KIND_PROBE or not pkt.session_id:
        return None
    return (pkt.session_id, pkt.seq, pkt.echo)


def _pack_reply(session_id: str, seq: int, echo: bytes) -> bytes:
    return UdpPacket(session_id=session_id, seq=seq, kind=KIND_REPLY, echo=echo).pack()


class MeasurementServer:
    """Multithreaded TCP/UDP Measurement Server."""

    def __init__(
        self,
        host: str,
        tcp_port: int,
        udp_port: int,
        *,
        server_id: str = "meas-1",
        advertise_host: str | None = None,
        directory_addr: tuple[str, int] | None = None,
        max_workers: int = 32,
        loss_policy: LossDelayPolicy | None = None,
        timeouts: TimeoutConfig | None = None,
    ) -> None:
        self._host = host
        self._tcp_port = tcp_port
        self._udp_port = udp_port
        self._server_id = server_id
        self._advertise_host = advertise_host or _resolve_advertise_host(host, directory_addr)
        self._directory_addr = directory_addr
        self._max_workers = max_workers
        self._timeouts = timeouts if timeouts is not None else TimeoutConfig()
        self._loss_policy = loss_policy if loss_policy is not None else LossDelayPolicy()

        self._sessions = SessionStore()
        self._codec = JsonFrameCodec()
        self._stop_event = threading.Event()
        self._tcp_sock: socket.socket | None = None
        self._udp_sock: socket.socket | None = None
        self._responder: UdpResponder | None = None
        self._reaper_thread: threading.Thread | None = None
        self._registrar: DirectoryRegistrar | None = None

    @property
    def bound_ports(self) -> tuple[int, int]:
        tcp_p = int(self._tcp_sock.getsockname()[1]) if self._tcp_sock is not None else self._tcp_port
        udp_p = int(self._udp_sock.getsockname()[1]) if self._udp_sock is not None else self._udp_port
        return (tcp_p, udp_p)

    def _reap_loop(self) -> None:
        interval = max(0.5, min(5.0, self._timeouts.idle_session_s / 2.0))
        while not self._stop_event.wait(timeout=interval):
            expired = self._sessions.reap_idle(self._timeouts.idle_session_s)
            if expired:
                logger.debug("Reaped %d idle measurement sessions", len(expired))

    def serve_forever(self) -> None:
        tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        tcp_sock.bind((self._host, self._tcp_port))
        tcp_sock.listen(128)
        tcp_sock.settimeout(0.5)

        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_sock.bind((self._host, self._udp_port))

        self._tcp_sock = tcp_sock
        self._udp_sock = udp_sock

        actual_tcp, actual_udp = self.bound_ports
        handler = MeasurementConnectionHandler(
            self._sessions,
            self._codec,
            udp_port=actual_udp,
            control_timeout_s=self._timeouts.control_s,
            transfer_timeout_s=self._timeouts.transfer_s,
            loss_policy=self._loss_policy,
            stop_event=self._stop_event,
        )

        self._responder = UdpResponder(
            sock=udp_sock,
            sessions=self._sessions,
            policy=self._loss_policy,
            pack_reply=_pack_reply,
            unpack_probe=_unpack_probe,
        )
        self._responder.start()

        self._reaper_thread = threading.Thread(target=self._reap_loop, name="session-reaper", daemon=True)
        self._reaper_thread.start()

        if self._directory_addr is not None:
            endpoint = ServerEndpoint(
                server_id=self._server_id,
                host=self._advertise_host,
                tcp_port=actual_tcp,
                udp_port=actual_udp,
            )
            self._registrar = DirectoryRegistrar(
                self._directory_addr,
                endpoint,
                codec=self._codec,
                timeout_s=self._timeouts.control_s,
            )
            if self._host == "0.0.0.0" and self._advertise_host.startswith("127."):
                logger.warning(
                    "Advertising %s: clients on other machines cannot reach this server. "
                    "Pass --advertise-host with this machine's network address.",
                    self._advertise_host,
                )
            self._registrar.register()

        logger.info("Measurement Server listening TCP=%s:%d UDP=%s:%d", self._host, actual_tcp, self._host, actual_udp)

        pool = ThreadPoolExecutor(max_workers=self._max_workers, thread_name_prefix="meas-worker")
        try:
            while not self._stop_event.is_set():
                try:
                    conn, addr = tcp_sock.accept()
                except socket.timeout:
                    continue
                except OSError:
                    if self._stop_event.is_set():
                        break
                    raise
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                pool.submit(handler.handle_connection, conn, addr)
        finally:
            self._stop_event.set()
            if self._registrar is not None:
                self._registrar.deregister()
            if self._responder is not None:
                self._responder.stop()
            pool.shutdown(wait=False, cancel_futures=True)
            for sock in (tcp_sock, udp_sock):
                try:
                    sock.close()
                except OSError:
                    pass
            self._tcp_sock = None
            self._udp_sock = None
            logger.info("Measurement Server stopped")

    def shutdown(self) -> None:
        self._stop_event.set()
        if self._tcp_sock is not None:
            try:
                self._tcp_sock.close()
            except OSError:
                pass


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Mini-Speedtest Measurement Server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--tcp-port", type=int, default=6000)
    parser.add_argument("--udp-port", type=int, default=6001)
    parser.add_argument("--server-id", default="meas-1")
    parser.add_argument(
        "--advertise-host",
        default=None,
        help="Address registered for clients (default: detected from the route to the directory)",
    )
    parser.add_argument("--directory-host", default=None)
    parser.add_argument("--directory-port", type=int, default=5000)
    parser.add_argument("--workers", type=int, default=32)
    parser.add_argument("--drop-prob", type=float, default=0.0)
    parser.add_argument("--delay-ms", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--idle-timeout", type=float, default=30.0)
    parser.add_argument("--log-level", default="INFO")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(threadName)s %(name)s: %(message)s",
    )

    dir_addr = (args.directory_host, args.directory_port) if args.directory_host else None
    policy = LossDelayPolicy(drop_prob=args.drop_prob, delay_ms=args.delay_ms, seed=args.seed)
    timeouts = TimeoutConfig(idle_session_s=args.idle_timeout)

    server = MeasurementServer(
        host=args.host,
        tcp_port=args.tcp_port,
        udp_port=args.udp_port,
        server_id=args.server_id,
        advertise_host=args.advertise_host,
        directory_addr=dir_addr,
        max_workers=args.workers,
        loss_policy=policy,
        timeouts=timeouts,
    )

    def _on_signal(signum: int, _frame: object) -> None:
        logger.info("Received signal %s, shutting down", signum)
        server.shutdown()

    signal.signal(signal.SIGINT, _on_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _on_signal)

    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
