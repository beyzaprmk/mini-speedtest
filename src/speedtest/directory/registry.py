from __future__ import annotations

from dataclasses import dataclass
import threading


@dataclass(frozen=True, slots=True)
class ServerRecord:
    server_id: str
    host: str
    tcp_port: int
    udp_port: int


class Registry:
    def __init__(self, *, allow_replace: bool = False) -> None:
        self._lock = threading.Lock()
        self._allow_replace = allow_replace
        self._records: dict[str, ServerRecord] = {}

    def register(self, record: ServerRecord) -> tuple[bool, str]:
        with self._lock:
            if record.server_id in self._records and not self._allow_replace:
                return False, "DUPLICATE_ID"
            self._records[record.server_id] = record
            return True, "REGISTERED"

    def deregister(self, server_id: str) -> bool:
        with self._lock:
            return self._records.pop(server_id, None) is not None

    def list_servers(self) -> list[ServerRecord]:
        with self._lock:
            return list(self._records.values())
