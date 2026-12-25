from __future__ import annotations

from dataclasses import dataclass
import socket
from typing import Protocol
import uuid

from speedtest.protocol.codec import JsonFrameCodec
from speedtest.protocol.messages import (
    DirectoryServersMessage,
    DiscoverMessage,
    ErrorMessage,
    ServerEndpoint,
)


class DiscoveryError(RuntimeError):
    """Raised when server discovery fails or returns no usable servers."""


class ServerSelector(Protocol):
    def select(self, servers: tuple[ServerEndpoint, ...], preferred_id: str | None = None) -> ServerEndpoint:
        ...


class FirstOrPreferredSelector:
    """Selects preferred server_id if present, otherwise the first advertised endpoint."""

    def select(self, servers: tuple[ServerEndpoint, ...], preferred_id: str | None = None) -> ServerEndpoint:
        if not servers:
            raise DiscoveryError("Directory returned an empty server list")
        if preferred_id is not None:
            for srv in servers:
                if srv.server_id == preferred_id:
                    return srv
            raise DiscoveryError(f"Preferred server_id not found: {preferred_id}")
        return servers[0]


@dataclass(frozen=True, slots=True)
class DiscoveryClient:
    directory_addr: tuple[str, int]
    timeout_s: float = 5.0
    codec: JsonFrameCodec | None = None

    def discover(self) -> tuple[ServerEndpoint, ...]:
        codec = self.codec if self.codec is not None else JsonFrameCodec()
        req_id = f"disc-{uuid.uuid4().hex[:12]}"
        try:
            with socket.create_connection(self.directory_addr, timeout=self.timeout_s) as sock:
                sock.settimeout(self.timeout_s)
                codec.send_message(sock, DiscoverMessage(request_id=req_id))
                resp = codec.recv_message(sock)
        except (OSError, ValueError) as exc:
            raise DiscoveryError(f"Failed to query Directory {self.directory_addr}: {exc}") from exc

        if isinstance(resp, ErrorMessage):
            raise DiscoveryError(f"Directory error [{resp.code.value}]: {resp.message}")
        if not isinstance(resp, DirectoryServersMessage):
            raise DiscoveryError(f"Unexpected discovery response: {type(resp).__name__}")
        return resp.servers

    def discover_and_select(
        self,
        *,
        preferred_id: str | None = None,
        selector: ServerSelector | None = None,
    ) -> ServerEndpoint:
        servers = self.discover()
        chosen_selector = selector if selector is not None else FirstOrPreferredSelector()
        return chosen_selector.select(servers, preferred_id=preferred_id)
