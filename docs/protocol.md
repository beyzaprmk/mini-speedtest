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
- **Payload separation:** After `TEST_READY`, TCP upload/download streams exactly `N` raw payload bytes directly on the socket without length-prefix framing.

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
- **Directory (TCP):** `REGISTER`, `DEREGISTER`, `DISCOVER` -> `DIR_ACK`, `DIR_SERVERS`, or `ERROR` (`DUPLICATE_SERVER_ID`, `UNKNOWN_SERVER_ID`, `INVALID_JSON`, `INVALID_PAYLOAD`, `UNSUPPORTED_VERSION`).
- **Measurement (TCP):** `SESSION_OPEN` -> `SESSION_ACK`, `TEST_REQUEST` -> `TEST_READY` -> raw payload (for `UPLOAD`/`DOWNLOAD`) -> `TEST_RESULT`, `SESSION_CLOSE`.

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
```

## TCP Measurement & Failure Rules

- **Receiver measures:** the client's timing is used for `DOWNLOAD`; for `UPLOAD` the client reports the byte count, duration and throughput from the server's `TEST_RESULT`.
- **Failed `DOWNLOAD`:** the server closes the connection without a `TEST_RESULT`, because the client would count that frame as payload. The client sees a premature EOF and marks the transfer as failed.
- **Failed `UPLOAD`:** the server sends `TEST_RESULT` with `ok=false` if it still can, then closes the connection, because leftover payload could be mistaken for frames.

## Session Ownership

A session belongs to the TCP connection that opened it. `TEST_REQUEST` or `SESSION_CLOSE` for any other session returns `ERROR` with `UNKNOWN_SESSION` and leaves that session untouched.

## UDP Probe / Reply Timing & Semantics

- **Packet format:** `UdpPacket` (`session_id`, `seq`, `kind` ∈ {`KIND_PROBE`, `KIND_REPLY`}, `echo`).
- **Deadline rule:** For each outgoing probe `seq`, the client records `send_t = time.perf_counter()` and computes `deadline = send_t + probe_timeout_ms / 1000.0`.
- **Non-extending receive loop:** `recvfrom` timeouts are clamped to `max(0.0, deadline - time.perf_counter())`. Late replies (`now > deadline`) or mismatched sequence/session packets are **not** counted as timely replies and **do not** extend `deadline`.
- **Server-side impairment:** `LossDelayPolicy` drops packets with probability `drop_prob` (`[0.0, 100.0]`) and schedules delayed replies asynchronously via non-blocking timers (`delay_ms`, clamped/cancelled on shutdown).
- **Impairment parameters:** `drop_prob`, `delay_ms` and `seed` in `TEST_REQUEST` are optional (`null` or absent). An omitted value falls back to the server's `--drop-prob`, `--delay-ms` and `--seed`. Each UDP test has its own random generator, so a seed reproduces the loss pattern of the whole test. Client-requested delays are capped at 5000 ms.
- **End of a UDP test:** the server keeps the session open until all `probe_count` probes have arrived, the client sends its next control message, or `probe_count * (probe_timeout_ms + probe_interval_ms)` plus the control timeout has passed. It then sends `TEST_RESULT` with `probes_received`. RTT and loss are measured only by the client. If no `TEST_RESULT` arrives, the client marks the test as failed.
- **Malformed datagrams** (too short, unknown `kind`, non-ASCII `session_id`) and probes for unknown sessions are ignored.
- **Duplicate or out-of-range probes:** the server answers each `seq` in `0 .. probe_count - 1` once per test and ignores all others.
- **Derived metrics:** `loss_pct = (unsuccessful_probes / probes_sent) * 100.0`, RTT min/avg/max in milliseconds, and consecutive-sample mean absolute jitter (`|RTT[i] - RTT[i-1]|`).

## Two-Host Lab Runbook

Example addresses: host A is `192.168.1.10`, host B is `192.168.1.11`. Replace them with your own.
Allow TCP 5000, 7001 and 7101 and UDP 7002 and 7102 through the firewalls, and disconnect any VPN.

1. **Host A: Directory Server**
   ```bash
   PYTHONPATH=src python3 -m speedtest.directory.server --host 0.0.0.0 --port 5000
   ```
2. **Host A: Measurement Server 1** (the server under test)
   ```bash
   PYTHONPATH=src python3 -m speedtest.measurement.server \
     --host 0.0.0.0 --tcp-port 7001 --udp-port 7002 --server-id meas-1 \
     --directory-host 192.168.1.10 --advertise-host 192.168.1.10
   ```
3. **Host B: Measurement Server 2** (for comparison)
   ```bash
   PYTHONPATH=src python3 -m speedtest.measurement.server \
     --host 0.0.0.0 --tcp-port 7101 --udp-port 7102 --server-id meas-2 \
     --directory-host 192.168.1.10 --advertise-host 192.168.1.11
   ```
4. **Host B: client** (T9, then E1-E3 against the server on host A)
   ```bash
   PYTHONPATH=src python3 -m speedtest.client.cli --directory-host 192.168.1.10 --server meas-1
   python3 scripts/run_experiments.py --directory-host 192.168.1.10 --server meas-1
   ```

See [README.md](../README.md) for Windows commands, all options and output formats.
