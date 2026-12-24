# Mini-Speedtest Protocol Specification (v1)

## Pinned Wire Contracts (Person A -> Person B & Person C)

Do not alter these signatures without a joint PR across A, B, and C.

### TCP Control Framing (`speedtest.net.framing`)
- **Frame layout:** 4-byte big-endian unsigned integer length prefix (`!I`, `LEN_STRUCT`), followed by `length` UTF-8 JSON bytes (`MAX_FRAME_BYTES = 1_048_576`).
- **Functions:**
  - `write_frame(sock: socket.socket, payload: bytes) -> None`
  - `read_frame(sock: socket.socket) -> bytes`
  - `recv_exact(sock: socket.socket, length: int) -> bytes`
  - `send_all(sock: socket.socket, data: bytes | bytearray | memoryview) -> None`
- **Exceptions:**
  - `PeerDisconnectedError` on `recv_into == 0` (EOF; **not** a timeout).
  - `socket.timeout` on deadline expiration.
  - `FrameTooLargeError` when frame length exceeds `MAX_FRAME_BYTES`.
- **Payload separation:** After `TEST_READY`, TCP upload/download streams exactly `N` raw payload bytes directly on the socket without length-prefix framing[cite: 1, 2].

### UDP Probe Datagram (`speedtest.protocol.udp_packet`)
- **Header:** `struct.Struct("!16sIB")` (21 bytes)
  - `session_id`: 16-byte ASCII null-padded identifier (`[A-Za-z0-9_-]{1,16}`).
  - `seq`: `uint32` probe sequence number.
  - `kind`: `uint8` (`KIND_PROBE = 1`, `KIND_REPLY = 2`).
- **Body:** `echo: bytes` (optional).
- **Contract:**
  - `UdpPacket(session_id, seq, kind, echo=b"").pack() -> bytes`
  - `UdpPacket.unpack(data: bytes) -> UdpPacket | None`

## Control Messages Summary
- **Directory (TCP):** `REGISTER`, `DEREGISTER`, `DISCOVER` -> `DIR_ACK`, `DIR_SERVERS`, or `ERROR` (`DUPLICATE_SERVER_ID`, `UNKNOWN_SERVER_ID`, `INVALID_JSON`, `INVALID_PAYLOAD`, `UNSUPPORTED_VERSION`)[cite: 1].
- **Measurement (TCP):** `SESSION_OPEN` -> `SESSION_ACK`, `TEST_REQUEST` -> `TEST_READY` -> raw payload (for `UPLOAD`/`DOWNLOAD`) -> `TEST_RESULT`, `SESSION_CLOSE`[cite: 1, 2].

## Sequence Diagrams

### 1. TCP Measurement Flow (Download / Upload)

```text
Client                    Measurement Server (TCP)
  |                               |
  |--- SESSION_OPEN ------------->|  (creates session_id, lock only on map)
  |<-- SESSION_ACK(session_id) ---|
  |                               |
  |--- TEST_REQUEST(DOWNLOAD,N) ->|
  |<-- TEST_READY(DOWNLOAD,N) ----|
  |                               |  [server: t0 = monotonic(); send N bytes]
  |<== N raw payload bytes =======|  [client: t0 = monotonic() on 1st byte]
  |                               |  [both: partial reads/writes, EOF=fail]
  |<-- TEST_RESULT(ok,Mbps,N) ----|
  |                               |
  |--- SESSION_CLOSE ------------>|
