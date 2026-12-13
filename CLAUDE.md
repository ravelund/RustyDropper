# CLAUDE.md

Guidance for Claude (and other contributors) working on RustyDropper.

## What this is

RustyDropper is a UDP packet-loss meter that works like iperf: a `server` and a `client`, written in Rust, with a CLI only. It runs on Linux and Windows.

- **Traffic:** the client sends a paced UDP stream with RTP-like profiles or a custom pps, size or bitrate.
- **Reverse mode:** with `--reverse`, the server sends and the client measures.
- **Measurements:** loss, burst lengths, reordering, duplicates, late packets, RFC 3550 jitter, outages and RTT.
- **Live view:** the client shows live statistics in both modes.
- **Long runs:** tests can run for days, with daily-rotated CSV and event logs.

## Project rules

- **Everything in the project is in English:** code, comments, CLI output, README, docs, commit messages, GitHub descriptions and release notes. The owner may chat in Norwegian, but project artifacts stay English.
- **The credit string is exactly "Made By Ravelund".** It appears in `--version`, `--help`, the startup banner and the end-of-test summary. Keep it out of CSV data rows so the logs stay machine-readable.
- **Never put personal data in the repo.** No email addresses, local paths, hostnames or tokens. The repo is public.
- **License:** MIT.

## Core design constraint: the control protocol must survive loss

This tool measures packet loss, so the network under test is lossy by definition. Any new control feature must still work if any single packet, or a long burst of packets, is lost.

- **Resend and idempotency:** control messages are resent until acknowledged, and receiving one twice must be harmless. HELLO is resent with backoff, and BYE is repeated until a BYE_ACK arrives.
- **Running totals:** reports carry totals since the session started, never deltas, so a lost report costs nothing.
- **Self-describing packets:** a session can be created from any packet. DATA carries the session id and a params hash, and KEEPALIVE carries the full params.
  - If the server restarts while sending in reverse mode, it resumes at the client's highest received seq.
- **Timeouts instead of trust:** never rely on a BYE arriving.
  - In reverse mode the server stops sending after `--peer-timeout` without hearing from the client.
  - Idle sessions close after `--session-timeout`.
- **Session identity:** sessions are keyed by session id only, not by address, so NAT rebinding is followed.
- **Tail loss:** loss after the last received packet can only be counted from the sender's `next_seq`, sent in BYE and BYE_ACK. Without it, the summary must say that the end of the stream is unconfirmed.

## Source layout (`src/`)

| File | Role |
|---|---|
| `main.rs` | Entry point, Ctrl+C handling (first press: clean stop; second: abort), Windows timer guard |
| `cli.rs` | clap definitions, traffic profiles, duration and bitrate parsers, `CREDIT` and `VERSION_LINE` |
| `packet.rs` | Wire format (big-endian). 24 B header; DATA minimum 28 B, so the 32 B `g729` profile fits. All 7 packet types are defined. |
| `stats.rs` | **Pure** receiver statistics engine: no sockets, no clocks. Fixed-size sliding bitmap. Unit-tested with synthetic sequences. |
| `sender.rs` | Paced DATA sender thread, shared by the client (normal mode) and the server (reverse mode). Fault injection. |
| `pacing.rs` | Absolute-deadline pacing (no drift); sleep followed by a short spin; resync instead of bursting after a stall; `timeBeginPeriod(1)` on Windows |
| `net.rs` | socket2 setup (large buffers, DSCP), Windows `SIO_UDP_CONNRESET` off, transient-error classification, `RxDrop` test aid |
| `client.rs` | Handshake, forward and reverse loops, keepalive and RTT, BYE exchange, summaries |
| `server.rs` | Single socket, many sessions, session recovery, peer and session timeouts, `--max-reverse-mbps` cap |
| `report.rs` | Interval rows (console and CSV), `Ticker`, final summary |
| `logger.rs` | Daily-rotated (UTC) CSV and event logs, flushed after every line |

### Key invariants

- **`ts_ns` in packets** is the sender's monotonic clock since its session started. Never use wall-clock time for it: an NTP step during a multi-day run would corrupt jitter.
- **Sequence numbers are u64**, so they never wrap.
- **Loss is counted twice over time.** A gap is "open" loss immediately. A seq becomes final loss when it slides out of the window, and only then does it go into the burst histogram. The window is `window_for_pps` (about 0.5 s of packets, 64 to 65536).
- **Huge sequence jumps** must be handled arithmetically, never with a loop per packet.
- **Transient socket errors are never fatal:** ECONNREFUSED, network down and similar must not stop a long run.

## Build, test, release

```sh
cargo test                                                   # unit tests (packet, stats, cli, pacing)
cargo clippy                                                 # keep it warning-free
cargo clippy --target x86_64-pc-windows-gnu                  # Windows-only code must also be checked
cargo build --release --target x86_64-unknown-linux-musl     # static Linux binary (release artifact)
cargo build --release --target x86_64-pc-windows-gnu         # Windows .exe (needs mingw-w64)
```

The release profile uses fat LTO, `codegen-units = 1` and `strip = true`. Do not use `target-cpu=native`, because release binaries must be portable.

Release process:
1. Bump `version` in `Cargo.toml` and commit.
2. Build both targets above.
3. Package into `dist/` (gitignored):
   - `rustydropper-vX.Y.Z-x86_64-linux.tar.gz`
   - `rustydropper-vX.Y.Z-x86_64-windows.zip`
   - Each archive holds the binary, `README.md` and `LICENSE`.
4. Write `SHA256SUMS`.
5. Create an annotated tag `vX.Y.Z`, push it, then run `gh release create` with English release notes.
6. Download the assets again and check them with `sha256sum -c`.

## How to verify changes

A loopback run has zero real loss, so it proves nothing on its own. Use the hidden fault-injection flags and check that the counts match **exactly**.

- **Sender side** (client in normal mode):
  - `--inject-drop N` should give exactly that many lost.
  - `--inject-dup N` should give duplicates.
  - `--inject-swap N` should give reordered.
  - Overlaps: when a seq is hit by several flags, drop wins over the others, and swap wins over dup.
- **Receiver side:** `--inject-rx-drop PERCENT` on either role drops every packet type, control included.
  - Reported `lost` must equal the "dropped N DATA" count that is printed at exit.
  - Both the handshake and BYE must still complete, even at 50 %.
- **Also exercise:**
  - Starting the client before the server (HELLO retry).
  - `kill -9` and restart of the server in both modes.
  - `kill -STOP`/`kill -CONT` to freeze a process (outage with no loss, pacing resync).
  - Killing the client in reverse mode (peer timeout).
- **Windows:** the binary can be smoke-tested with `wine` against a Linux peer. Wine is not real Windows, though, so test timer accuracy, CONNRESET handling and DSCP on a real machine.

## Platform notes

- **Windows timer:** the default tick is 15.6 ms, which would ruin 20 ms pacing. `pacing::TimerResolution` raises it to 1 ms, and `sleep_until` spins for the last ~1.5 ms.
- **Windows CONNRESET:** an ICMP port-unreachable message turns into WSAECONNRESET on the next `recv`. It is disabled with `SIO_UDP_CONNRESET`.
- **Windows DSCP:** Windows usually ignores DSCP set by applications (a QoS policy is needed), and there is no IPv6 traffic class there. The program prints a warning.
- **Linux receive buffer:** it is capped by `net.core.rmem_max`. Raise it for high rates.

## Known limitations and ideas

- **Long outages in reverse mode:** an outage longer than `--peer-timeout` is only counted as loss for the first `--peer-timeout` seconds, because the server pauses.
- **No authentication:** a forged reverse request can make the server send to another address. This is capped by `--max-reverse-mbps`. An echoed cookie would close the gap, but it must survive the server-restart resume path.
- **Ideas:**
  - GitHub Actions CI with build and release artifacts on tags.
  - An optional `--tui` dashboard.
  - Bidirectional mode (both directions at once).
  - Running as a systemd unit or Windows service.
