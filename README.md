# Mini-Speedtest

A distributed network performance measurement system for CSE4074 Computer Networks.
It has three programs that talk over plain TCP and UDP sockets:

- **Directory Server** (TCP): keeps the list of measurement servers.
- **Measurement Server** (TCP + UDP): runs upload, download and UDP probe tests.
- **Client**: finds servers, measures one, or compares several at the same time.

## Requirements

- Python 3.11 or newer. There is nothing to build, and only the standard library is used.
- `PYTHONPATH=src`, set in the project folder in every terminal:

| Shell | Command |
| --- | --- |
| Linux/macOS | `export PYTHONPATH=src` |
| Windows PowerShell | `$env:PYTHONPATH = "src"` |

The commands below use `python3`; on Windows use `python`.

## Quick start on one machine

Run each server in its own terminal, in this order:

```bash
python3 -m speedtest.directory.server --port 5000
python3 -m speedtest.measurement.server --tcp-port 7001 --udp-port 7002 --server-id meas-1 --directory-host 127.0.0.1
python3 -m speedtest.measurement.server --tcp-port 7101 --udp-port 7102 --server-id meas-2 --directory-host 127.0.0.1
```

Then run the client:

```bash
python3 -m speedtest.client.cli --list                                   # show registered servers
python3 -m speedtest.client.cli --server meas-1                          # all tests on one server
python3 -m speedtest.client.cli --server meas-1 --test upload --size 1000000
python3 -m speedtest.client.cli --compare                                # all servers concurrently
```

Stop a server with `Ctrl+C`; a Measurement Server then deregisters itself.

## Two machines

Use the Directory Server's network address for `--directory-host`, and give each
Measurement Server its own network address with `--advertise-host`. Open the ports in
the firewall and disconnect any VPN. The full steps are in the
[two-host runbook](docs/protocol.md#two-host-lab-runbook).

## Command-line options

### Directory Server (`speedtest.directory.server`)

| Option | Default | Meaning |
| --- | --- | --- |
| `--host`, `--port` | `0.0.0.0`, `5000` | Listening address and TCP port |
| `--workers` | `32` | Worker threads |
| `--control-timeout` | `5` | Seconds before an inactive connection is closed |
| `--allow-replace` | off | Let a registration replace one with the same ID (otherwise rejected) |
| `--log-level` | `INFO` | Log detail |

### Measurement Server (`speedtest.measurement.server`)

| Option | Default | Meaning |
| --- | --- | --- |
| `--host` | `0.0.0.0` | Listening address |
| `--tcp-port`, `--udp-port` | `6000`, `6001` | Listening ports |
| `--server-id` | `meas-1` | Unique ID in the directory |
| `--directory-host`, `--directory-port` | none, `5000` | Directory Server; without a host the server does not register |
| `--advertise-host` | detected | Address given to clients |
| `--workers` | `32` | Worker threads, one per connected client |
| `--drop-prob` | `0` | Simulated reply loss in percent |
| `--delay-ms` | `0` | Simulated reply delay |
| `--seed` | none | Seed for a reproducible loss pattern |
| `--idle-timeout` | `30` | Seconds before an idle session is removed |
| `--log-level` | `INFO` | Log detail |

Fixed timeouts: 5 s for control messages and 10 s for a stalled transfer.

### Client (`speedtest.client.cli`)

| Option | Default | Meaning |
| --- | --- | --- |
| `--directory-host`, `--directory-port` | `127.0.0.1`, `5000` | Directory Server |
| `--list` | | List servers and exit |
| `--server ID` | ask, or the first one | Server to measure |
| `--compare [ID ...]` | all registered | Measure at least two servers, one thread each |
| `--test` | `all` | `download`, `upload`, `udp` or `all` |
| `--repeats` | `1` | Times to repeat each test |
| `--size` | `10000000` | TCP transfer size in bytes |
| `--timeout` | `5` | TCP connect and control timeout in seconds |
| `--transfer-timeout` | `20` | Longest stall in a transfer, in seconds |
| `--probes` | `100` | Number of UDP probes |
| `--probe-timeout` | `500` | Deadline for each probe in ms |
| `--probe-interval` | `10` | Pause between probes in ms |
| `--drop-prob`, `--delay` | server setting | Simulated loss (%) and delay (ms) for this test |
| `--seed` | none | Seed for a reproducible loss pattern |
| `--config FILE` | none | Run the scenarios in a JSON file, e.g. `configs/local.json` |
| `--out-json`, `--out-csv` | none | Save results (`results/run.*` with `--config`) |

The exit code is 0 if every test succeeded, 1 if a test failed, and 2 for a usage or directory error.

## Test scenarios T1-T9

Run the automated tests, which cover T1-T8 on one machine:

```bash
python3 scripts/run_t1_t9.py
```

To show a scenario by hand, start the servers as above. `cli` stands for
`python3 -m speedtest.client.cli`.

| Scenario | Command | Expected |
| --- | --- | --- |
| T1 Discovery | `cli --list`, then stop the servers one by one and repeat | Both servers, then one, then none |
| T2 TCP | `cli --server meas-1 --test upload --size 1000000`, then `--test download` | Exactly 1,000,000 bytes, with duration and Mbps |
| T3 UDP | `cli --server meas-1 --test udp` | RTT statistics; no simulated loss |
| T4 Loss / delay | `cli --server meas-1 --test udp --drop-prob 20`, then `--delay 100 --probe-timeout 50` | About 20% loss; then 100% loss, as every reply is late |
| T5 Concurrency | `cli --server meas-1` in three terminals at once | Each client prints its own results |
| T6 Comparison | `cli --compare` | A separate section for each server |
| T7 Failure | `cli --compare --test udp --delay 50`, and stop `meas-2` while it runs | `meas-2` is reported as failed; `meas-1` completes |
| T8 Invalid messages | `python3 scripts/run_t1_t9.py` | Malformed messages and foreign sessions are rejected |
| T9 Real network | `cli --directory-host SERVER_IP --server meas-1` from another machine | All three tests succeed |

## Experiments E1-E3

Run this on the client machine. The Measurement Server must be on another machine:

```bash
python3 scripts/run_experiments.py --directory-host SERVER_IP --server meas-1
```

- **E1:** 1 MB and 10 MB uploads and downloads, with one and three concurrent clients.
- **E2:** 0%, 10% and 20% simulated loss with 100 probes.
- **E3:** 0 and 100 ms delay with 50 and 500 ms probe timeouts.

Each configuration runs three times. The output folder, `results/experiments-<time>`, contains
`runs.csv` (every run), `results.json` (runs and setup) and `summary.md` (means and standard
deviations). If the three-client transfers overlap too little, use larger `--sizes`. For a dry run
on one machine, add `--allow-same-machine`. See `--help` for the other options.

## More

- [Protocol](docs/protocol.md)
- [Folder structure](docs/ARC.md)
