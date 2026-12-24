from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import logging
import signal
import socket
import sys
import threading

from speedtest.directory.handler import DirectoryRequestHandler
from speedtest.directory.registry import Registry
from speedtest.net.timeouts import TimeoutConfig
from speedtest.protocol.codec import JsonFrameCodec

logger = logging.getLogger(__name__)


class DirectoryServer:
    """Multithreaded TCP Directory Server for measurement server discovery."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        max_workers: int = 32,
        allow_replace: bool = False,
        timeouts: TimeoutConfig | None = None,
    ) -> None:
        self._host = host
        self._port = port
        self._max_workers = max_workers
        self._timeouts = timeouts if timeouts is not None else TimeoutConfig()
        self._registry = Registry(allow_replace=allow_replace)
        self._codec = JsonFrameCodec()
        self._handler = DirectoryRequestHandler(
            self._registry,
            self._codec,
            control_timeout_s=self._timeouts.control_s,
        )
        self._stop_event = threading.Event()
        self._sock: socket.socket | None = None

    @property
    def bound_address(self) -> tuple[str, int]:
        if self._sock is None:
            return (self._host, self._port)
        addr = self._sock.getsockname()
        return (str(addr[0]), int(addr[1]))

    def serve_forever(self) -> None:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self._host, self._port))
        listener.listen(128)
        listener.settimeout(0.5)
        self._sock = listener

        actual_host, actual_port = self.bound_address
        logger.info("Directory Server listening on %s:%d", actual_host, actual_port)

        pool = ThreadPoolExecutor(max_workers=self._max_workers, thread_name_prefix="dir-worker")
        try:
            while not self._stop_event.is_set():
                try:
                    conn, addr = listener.accept()
                except socket.timeout:
                    continue
                except OSError:
                    if self._stop_event.is_set():
                        break
                    raise
                pool.submit(self._handler.handle_connection, conn, addr)
        finally:
            self._stop_event.set()
            pool.shutdown(wait=False, cancel_futures=True)
            try:
                listener.close()
            except OSError:
                pass
            self._sock = None
            logger.info("Directory Server stopped")

    def shutdown(self) -> None:
        self._stop_event.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Mini-Speedtest Directory Server")
    parser.add_argument("--host", default="0.0.0.0", help="Bind IP/host (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=5000, help="TCP listen port (default: 5000)")
    parser.add_argument("--workers", type=int, default=32, help="Worker thread pool size (default: 32)")
    parser.add_argument("--control-timeout", type=float, default=5.0, help="TCP control timeout in seconds")
    parser.add_argument("--allow-replace", action="store_true", help="Allow overwriting duplicate server_id")
    parser.add_argument("--log-level", default="INFO", help="Logging level (DEBUG, INFO, WARNING, ERROR)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(threadName)s %(name)s: %(message)s",
    )

    timeouts = TimeoutConfig(control_s=args.control_timeout)
    server = DirectoryServer(
        host=args.host,
        port=args.port,
        max_workers=args.workers,
        allow_replace=args.allow_replace,
        timeouts=timeouts,
    )

    def _handle_signal(signum: int, _frame: object) -> None:
        logger.info("Received signal %s, initiating shutdown", signum)
        server.shutdown()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
