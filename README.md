# RustyDropper

A small UDP packet-loss meter that works like iperf, with a client and a server. It sends a steady UDP stream, for example at the rate of an RTP voice or video stream. It measures loss, burst loss, reordering, duplicates, jitter and outages. It can run for days and logs to file.

*Made By Ravelund*

## Usage

```sh
# Receiver
rustydropper server --port 5004 --log-dir ./logs

# Sender: G.711-like voice for 72 hours, marked EF
rustydropper client 10.0.0.5 --port 5004 --profile g711 --duration 72h --dscp 46

# Reverse: the server sends, the client measures
rustydropper client 10.0.0.5 --profile video4m --reverse

# Custom rate
rustydropper client 10.0.0.5 --pps 1000 --size 1200
rustydropper client 10.0.0.5 --bitrate 2M --size 1200
```

The client shows live statistics in both modes. In normal mode the numbers come from the server's reports. In reverse mode the client measures them itself.

| Profile | pps | UDP payload |
|---|---|---|
| g711 (default) | 50 | 172 B |
| g729 | 50 | 32 B |
| opus | 50 | 132 B |
| video1m | 104 | 1200 B |
| video4m | 417 | 1200 B |

**Main options:**
- `-i/--interval`: console interval (default 1s)
- `--log-interval`: log file interval (default 10s)
- `--outage`: shortest silence logged as an outage (default 500ms)
- `--peer-timeout`: how long to wait before giving up on the peer (default 30s)
- `-q/--quiet`: no interval lines

Durations are written as `500ms`, `30s`, `10m`, `72h` or `3d`. `0` means run until Ctrl+C. The first Ctrl+C stops cleanly and prints a summary. A second Ctrl+C aborts at once.

## Logs

With `--log-dir`, two files are written. Both rotate at UTC midnight and are flushed after every line.

- `rustydropper-<role>-intervals-YYYY-MM-DD.csv`: one row per log interval, with both interval and running totals
- `rustydropper-<role>-events-YYYY-MM-DD.log`: outages, session start and end, restarts and summaries

## What the numbers mean

- **lost**: sequence numbers that never arrived. A gap shows up at once. If the packet arrives later but within the reorder window (about 0.5 s of packets), it is counted as *reordered* instead.
- **burst / burst lengths**: the length of consecutive losses. The histogram becomes final once the window has passed.
- **late**: packets that arrived after the window had passed. They are already counted as lost, since they are too late for real-time media.
- **jitter**: interarrival jitter as in RFC 3550. It does not need synchronized clocks.
- **outages**: silences longer than `--outage`, logged with their duration and the sequence numbers that went missing.
- **rtt**: round-trip time, measured with keepalives and reports.

## Robustness

The control protocol assumes that any packet can be lost:

- HELLO and BYE are resent until they are acknowledged.
- Reports carry running totals, so a lost report costs nothing.
- **Session recovery:** a session can be created from any packet, even after a server restart. In reverse mode the server resumes from the sequence number the client has reached.
- **Peer timeout:** in reverse mode the server stops sending if it has not heard from the client within `--peer-timeout`.
- **Tail loss:** loss at the very end of a test is counted from the sender's totals in the BYE. If no BYE gets through, the summary says that the end of the stream is unconfirmed.
- **NAT rebinding:** sessions are identified by session ID, not by address. If a NAT gives the client a new port after an outage, counting continues.

### Limitations

- **Long outages in reverse mode:** the server stops sending after `--peer-timeout` without hearing from the client. An outage longer than that only counts as loss for the first `--peer-timeout` seconds. The rest is logged as an outage while the sender was paused. Raise `--peer-timeout` if you expect long outages.
- **Idle sessions:** a session with no traffic for `--session-timeout` (default 24h) is closed. Data arriving after that starts a new session.
- **No authentication:** in reverse mode the server sends to the address the request came from. A forged request could therefore make it send to another address. `--max-reverse-mbps` limits the rate (default 100; 0 disables reverse mode). Do not expose the server to the internet.
- **Hidden test options:** these let you verify the measurements.
  - `--inject-drop/--inject-dup/--inject-swap N` act on the sender.
  - `--inject-rx-drop PERCENT` acts on the receiver and also drops control packets.

## Building

```sh
cargo build --release --target x86_64-unknown-linux-musl   # Linux, static: runs on any distro
cargo build --release --target x86_64-pc-windows-gnu       # Windows (needs mingw-w64)
cargo build --release                                      # Linux, dynamic (glibc 2.34+)
cargo test
```

The release profile uses fat LTO, a single codegen unit and stripped binaries.
Pre-built binaries are attached to each GitHub release.

Notes on Windows:

- **Timer:** the timer resolution is raised to 1 ms (`timeBeginPeriod`) so pacing stays accurate.
- **Peer restarts:** `SIO_UDP_CONNRESET` is disabled so a peer restart can't stop the program.
- **DSCP:** Windows usually ignores DSCP set by applications. Use a QoS policy (`New-NetQosPolicy`) and verify the marking with a packet capture.

Linux caps the receive buffer at `net.core.rmem_max`. At high rates, raise it, for example with `sysctl -w net.core.rmem_max=8388608`.

## License

MIT, see [LICENSE](LICENSE).
