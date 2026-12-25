# Mini-Speedtest

A threaded TCP/UDP network measurement project for CSE4074 Computer Networks.
It contains a TCP Directory Server, TCP/UDP Measurement Servers, and a CLI client
that measures TCP upload/download throughput and UDP loss/RTT.

## Requirements

- Python 3.11 or newer (standard library only).
- Open TCP/UDP ports between the client and measurement servers.
- `PYTHONPATH=src` when running the package from the repository root.

Create and activate a virtual environment on Windows:

```powershell
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
$env:PYTHONPATH = "src"
```

The Directory Server defaults to TCP `5000`; the Measurement Server process
defaults to TCP/UDP `6000/6001`. The lab examples explicitly use Measurement
Server 1 TCP/UDP `7001/7002` and Measurement Server 2 `7101/7102`. Override
ports with command-line arguments when they are unavailable.

## Start the services

Run each command in its own PowerShell window. Start the Directory Server first:

```powershell
$env:PYTHONPATH = "src"
python -m speedtest.directory.server --host 0.0.0.0 --port 5000
```

Start Measurement Server 1 (replace the advertised address with the machine's
reachable IP for multi-host runs):

```powershell
$env:PYTHONPATH = "src"
python -m speedtest.measurement.server --host 0.0.0.0 --tcp-port 7001 --udp-port 7002 `
  --server-id MS1 --directory-host 127.0.0.1 --directory-port 5000 --advertise-host 127.0.0.1
```

Start Measurement Server 2:

```powershell
$env:PYTHONPATH = "src"
python -m speedtest.measurement.server --host 0.0.0.0 --tcp-port 7101 --udp-port 7102 `
  --server-id MS2 --directory-host 127.0.0.1 --directory-port 5000 --advertise-host 127.0.0.1
```

For two-host testing, use the Directory Server's reachable IP in
`--directory-host` and each Measurement Server's reachable IP in
`--advertise-host`. The Directory Server and Measurement Servers support
`Ctrl+C` shutdown; Measurement Servers attempt to deregister on shutdown.

## Run the client

Run the configured download, upload, and UDP scenarios against one server:

```powershell
python -m speedtest.client.cli --config configs/local.json --server-id MS1
```

Compare selected servers concurrently by repeating `--server-id`, or compare all
servers currently discovered by the Directory:

```powershell
python -m speedtest.client.cli --server-id MS1 --server-id MS2
python -m speedtest.client.cli --compare
```

Example timeout overrides and explicit output paths:

```powershell
python -m speedtest.client.cli --server-id MS1 --connect-timeout 5 `
  --transfer-timeout 20 --probe-timeout-ms 500 `
  --out-json results/run.json --out-csv results/run.csv
```

### Service CLI defaults

| Service | Argument | Default |
| --- | --- | --- |
| Directory | `--host`, `--port` | `0.0.0.0`, `5000` |
| Directory | `--workers`, `--control-timeout` | `32`, `5` seconds |
| Directory | `--allow-replace`, `--log-level` | off, `INFO` |
| Measurement | `--host`, `--tcp-port`, `--udp-port` | `0.0.0.0`, `6000`, `6001` |
| Measurement | `--server-id`, `--advertise-host` | `meas-1`, inferred |
| Measurement | `--directory-host`, `--directory-port` | unset (registration off), `5000` |
| Measurement | `--workers`, `--idle-timeout` | `32`, `30` seconds |
| Measurement | `--drop-prob`, `--delay-ms`, `--seed` | `0`, `0`, unset |
| Measurement | `--log-level` | `INFO` |

Use `--advertise-host` whenever the Measurement Server binds to `0.0.0.0` and
clients connect over another machine or network interface. Otherwise the server
advertises loopback, which is not reachable remotely.

### Client CLI arguments

| Argument | Default | Description |
| --- | --- | --- |
| `--config` | none | JSON experiment configuration; scenario payload/probe settings live here |
| `--directory-host` | `127.0.0.1` | Directory Server address (a config value takes precedence) |
| `--directory-port` | `5000` | Directory Server TCP port (a config value takes precedence) |
| `--server-id ID` | config value or first discovered | Select a server; repeat the flag to compare selected servers |
| `--compare` | off | Compare every discovered server; requires at least two |
| `--repeats N` | config value or `1` | Number of repetitions |
| `--connect-timeout SEC` | config value or `5` | TCP connection timeout |
| `--transfer-timeout SEC` | config value or `20` | TCP payload/control result timeout |
| `--probe-timeout-ms MS` | scenario value or `500` | UDP reply deadline for every configured UDP scenario |
| `--out-json PATH` | `results/run.json` | JSON measurements output |
| `--out-csv PATH` | `results/run.csv` | CSV measurements output |

Top-level JSON configuration keys `connect_timeout_s`, `transfer_timeout_s`, and
`probe_timeout_ms` set the corresponding defaults. Command-line timeout options
override configuration values. Individual UDP scenarios can set their own
`probe_timeout_ms`; the CLI option overrides those scenario values.

## Repeat the T1-T9 tests

The test runner sets `PYTHONPATH` and runs the complete discovered unittest suite:

```powershell
python scripts/run_t1_t9.py
```

Equivalent direct command:

```powershell
$env:PYTHONPATH = "src"
python -m unittest discover -s tests -v
```

The named regression tests cover:

| Test | Coverage |
| --- | --- |
| T1 | Directory discovery, registration lifecycle, malformed registration, and deregistration |
| T2 | Exact TCP download payload length |
| T3 | Exact TCP upload byte count and throughput calculation |
| T4 | UDP reply session ID and sequence number |
| T5 | Concurrent clients running TCP and UDP tests |
| T6 | CLI comparison across multiple discovered servers |
| T7 | Failed server result remains isolated from a healthy server |
| T8 | Unknown, unbound, and foreign session operations are rejected |
| T9 | Premature TCP EOF fails an incomplete upload |

## Repeat E1-E3 experiments

Start the Directory Server and at least one Measurement Server, then run:

```powershell
python scripts/run_experiments.py --directory-host 127.0.0.1 --directory-port 5000 `
  --server-id MS1 --repeats 3 --out-json results/experiments.json `
  --out-csv results/experiments-averages.csv
```

The script performs these matrices, with three repetitions by default:

- **E1:** TCP upload and download at 1,000,000-byte and 10,000,000-byte transfers, with 1 and 3 concurrent clients.
- **E2:** UDP simulated loss of 0%, 10%, and 20%, with 100 probes per run by default.
- **E3:** UDP artificial delay of 0 ms and 100 ms against 50 ms and 500 ms probe deadlines.

JSON contains per-client records and averaged summaries. CSV contains the
averages; a matching summary table is printed to the terminal. Use
`--probe-count`, `--connect-timeout`, `--transfer-timeout`, and `--seed` to
adapt run time, transport timeouts, or the repeatable impairment sequence.
E2/E3 loss, delay, and probe deadlines are the fixed experiment conditions above.

## Protocol and configuration references

- [Protocol and two-host notes](docs/protocol.md)
- [Local configuration](configs/local.json)
- [Two-host configuration](configs/lab_two_host.json)