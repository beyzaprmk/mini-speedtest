from __future__ import annotations

import logging
import socket
import uuid

from speedtest.net.framing import PeerDisconnectedError
from speedtest.protocol.codec import JsonFrameCodec
from speedtest.protocol.messages import (
    DeregisterMessage,
    DirectoryAckMessage,
    ErrorMessage,
    RegisterMessage,
    ServerEndpoint,
)

logger = logging.getLogger(__name__)


class DirectoryRegistrar:
    """Registers and deregisters a measurement node with the Directory Server."""

    def __init__(
        self,
        directory_addr: tuple[str, int],
        endpoint: ServerEndpoint,
        *,
        codec: JsonFrameCodec | None = None,
        timeout_s: float = 5.0,
    ) -> None:
        self._directory_addr = directory_addr
        self._endpoint = endpoint
        self._codec = codec if codec is not None else JsonFrameCodec()
        self._timeout_s = timeout_s
        self._registered = False

    @property
    def registered(self) -> bool:
        return self._registered

    def register(self) -> bool:
        req_id = f"reg-{uuid.uuid4().hex[:12]}"
        msg = RegisterMessage(request_id=req_id, server=self._endpoint)
        try:
            with socket.create_connection(self._directory_addr, timeout=self._timeout_s) as sock:
                sock.settimeout(self._timeout_s)
                self._codec.send_message(sock, msg)
                resp = self._codec.recv_message(sock)
        except (OSError, PeerDisconnectedError, ValueError) as exc:
            logger.warning(
                "Directory REGISTER failed for %s -> %s: %s",
                self._endpoint.server_id,
                self._directory_addr,
                exc,
            )
            return False

        if isinstance(resp, DirectoryAckMessage):
            self._registered = True
            logger.info("Registered %s with Directory (%s)", self._endpoint.server_id, resp.status)
            return True

        if isinstance(resp, ErrorMessage):
            logger.warning(
                "Directory rejected REGISTER for %s: [%s] %s",
                self._endpoint.server_id,
                resp.code.value,
                resp.message,
            )
            return False

        logger.warning("Unexpected Directory REGISTER response: %r", resp)
        return False

    def deregister(self) -> bool:
        if not self._registered:
            return False
        req_id = f"dereg-{uuid.uuid4().hex[:12]}"
        msg = DeregisterMessage(request_id=req_id, server_id=self._endpoint.server_id)
        try:
            with socket.create_connection(self._directory_addr, timeout=self._timeout_s) as sock:
                sock.settimeout(self._timeout_s)
                self._codec.send_message(sock, msg)
                resp = self._codec.recv_message(sock)
        except (OSError, PeerDisconnectedError, ValueError) as exc:
            logger.warning(
                "Directory DEREGISTER failed for %s -> %s: %s",
                self._endpoint.server_id,
                self._directory_addr,
                exc,
            )
            return False

        self._registered = False
        if isinstance(resp, DirectoryAckMessage):
            logger.info("Deregistered %s from Directory (%s)", self._endpoint.server_id, resp.status)
            return True
        if isinstance(resp, ErrorMessage):
            logger.warning(
                "Directory DEREGISTER note for %s: [%s] %s",
                self._endpoint.server_id,
                resp.code.value,
                resp.message,
            )
        return False
