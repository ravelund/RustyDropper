//! Client: sends the stream (normal mode) or receives it (reverse mode), and
//! shows live statistics either way.

use std::hash::{BuildHasher, RandomState};
use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use crate::cli::ClientArgs;
use crate::logger::Logger;
use crate::net::{self, is_timeout, is_transient};
use crate::packet::{self, Body, Params, Report, Snapshot, Status};
use crate::report::{IntervalRow, Ticker, summary};
use crate::sender::{self, Inject, TxCounters, TxJob};
use crate::stats::{RxStats, window_for_pps};

const KEEPALIVE_EVERY: Duration = Duration::from_secs(1);
/// Keep resending BYE this long before giving up on a BYE_ACK.
const BYE_FOR: Duration = Duration::from_secs(3);
const BYE_EVERY: Duration = Duration::from_millis(250);
/// After BYE_ACK in reverse mode, keep reading data still in flight.
const DRAIN: Duration = Duration::from_millis(300);
/// Warn about a silent peer once it has lasted this long.
const SILENCE_WARN: Duration = Duration::from_secs(5);

struct Ctl {
    sock: UdpSocket,
    session: u32,
    epoch: Instant,
    seq: u64,
    drop: net::RxDrop,
}

impl Ctl {
    /// Receive one packet (subject to --inject-rx-drop).
    fn recv(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.sock.recv(buf)?;
        if self.drop.hit(&buf[..n]) {
            return Err(net::dropped_err());
        }
        Ok(n)
    }

    fn now_ns(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }
    fn send(&mut self, body: Body) {
        let bytes = packet::encode(self.session, self.seq, self.now_ns(), &body);
        self.seq += 1;
        // Control packets are as unreliable as everything else; all of them
        // are repeated, so a failed send is simply one more lost packet.
        let _ = self.sock.send(&bytes);
    }
}

#[derive(Default)]
struct Rtt {
    last_ms: Option<f64>,
}

impl Rtt {
    fn update(&mut self, now_ns: u64, echo_ns: u64) {
        if echo_ns <= now_ns {
            self.last_ms = Some((now_ns - echo_ns) as f64 / 1e6);
        }
    }
}

fn new_session_id() -> u32 {
    let h = RandomState::new().hash_one((std::process::id(), Instant::now(), std::time::SystemTime::now()));
    (h as u32) | 1 // never 0
}

fn fmt_duration(d: Duration) -> String {
    if d.is_zero() { "until stopped".into() } else { crate::report::hms(d) }
}

pub fn run(args: ClientArgs, stop: Arc<AtomicBool>) -> Result<(), String> {
    let (pps, size) = args.rate()?;
    let c = args.common.clone();
    let server: SocketAddr = (args.host.as_str(), c.port)
        .to_socket_addrs()
        .map_err(|e| format!("cannot resolve {}: {e}", args.host))?
        .next()
        .ok_or_else(|| format!("no address for {}", args.host))?;
    let bind: SocketAddr = if server.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" }.parse().unwrap();
    let sock = net::udp_socket(bind, args.dscp).map_err(|e| format!("socket: {e}"))?;
    sock.connect(server).map_err(|e| format!("connect {server}: {e}"))?;

    let params = Params {
        pps,
        size,
        dscp: args.dscp,
        reverse: args.reverse,
        duration_s: args.duration.as_secs(),
    };
    let session = new_session_id();
    let mut log = Logger::new(c.log_dir.clone(), "client").map_err(|e| format!("log dir: {e}"))?;
    let kbps = pps as f64 * size as f64 * 8.0 / 1000.0;
    log.event(&format!(
        "session {session:08x} -> {server}: {pps} pps x {size} B = {kbps:.1} kbit/s, dscp {}, {}, {}",
        args.dscp,
        if args.reverse { "reverse (server sends)" } else { "client sends" },
        fmt_duration(args.duration),
    ));

    let mut ctl = Ctl { sock: sock.try_clone().map_err(|e| e.to_string())?, session,
        epoch: Instant::now(),
        seq: 0,
        drop: net::RxDrop::new(c.inject_rx_drop),
    };
    let mut buf = vec![0u8; 65536];

    // ---- Handshake: repeat HELLO with backoff until the server answers. ----
    let mut backoff = Duration::from_millis(250);
    let mut next_hello = Instant::now();
    let mut attempts = 0u32;
    let mut first_data: Option<(u64, u64, usize, Instant)> = None;
    'hs: loop {
        if stop.load(Relaxed) {
            log.event("stopped before the server answered");
            return Ok(());
        }
        let now = Instant::now();
        if now >= next_hello {
            ctl.send(Body::Hello(params));
            attempts += 1;
            if attempts == 4 {
                log.event(&format!("waiting for server {server} (retrying)..."));
            }
            next_hello = now + backoff;
            backoff = (backoff * 2).min(Duration::from_secs(5));
        }
        match ctl.recv(&mut buf) {
            Ok(n) => {
                let Some(p) = packet::decode(&buf[..n]) else { continue };
                if p.header.session != session {
                    continue;
                }
                match p.body {
                    Body::HelloAck(_) => break 'hs,
                    // Reverse: data counts as an answer even if the ACK was lost.
                    Body::Data { len, .. } if args.reverse => {
                        first_data = Some((p.header.seq, p.header.ts_ns, len, Instant::now()));
                        break 'hs;
                    }
                    _ => {}
                }
            }
            Err(e) if is_timeout(&e) || is_transient(&e) => {}
            Err(e) => return Err(format!("recv: {e}")),
        }
    }
    log.event(&format!("server {server} answered, test running. Made By Ravelund"));

    if args.reverse {
        run_reverse(&args, &c, params, ctl, &mut log, stop, first_data, buf)
    } else {
        run_forward(&args, &c, params, sock, ctl, &mut log, stop, buf)
    }
}

#[allow(clippy::too_many_arguments)]
fn run_forward(
    args: &ClientArgs,
    c: &crate::cli::Common,
    params: Params,
    sock: UdpSocket,
    mut ctl: Ctl,
    log: &mut Logger,
    stop: Arc<AtomicBool>,
    mut buf: Vec<u8>,
) -> Result<(), String> {
    let session = ctl.session;
    let peer = args.host.clone();
    let counters = Arc::new(TxCounters::default());
    let tx_stop = Arc::new(AtomicBool::new(false));
    let job = TxJob {
        sock: sock.try_clone().map_err(|e| e.to_string())?,
        dest: None,
        session,
        params,
        start_seq: 0,
        epoch: ctl.epoch,
        duration: (!args.duration.is_zero()).then_some(args.duration),
        stop: tx_stop.clone(),
        counters: counters.clone(),
        inject: Inject { drop_every: args.inject_drop, dup_every: args.inject_dup, swap_every: args.inject_swap },
    };
    let handle = std::thread::Builder::new().name("sender".into()).spawn(move || sender::run(job)).unwrap();

    let start = Instant::now();
    let mut console = Ticker::new(c.interval, start);
    let mut logt = Ticker::new(c.log_interval, start);
    let mut next_ka = start;
    let mut rtt = Rtt::default();
    let mut latest: Option<Snapshot> = None;
    // Server clock (REPORT header ts) at the last report and at the last
    // console / log row, so interval lengths are the server's real ones.
    let mut latest_ts = 0u64;
    let (mut console_ts, mut log_ts) = (None::<u64>, None::<u64>);
    let server_iv = |prev: Option<u64>, now_ts: u64, fallback: Duration| {
        prev.map(|p| Duration::from_nanos(now_ts.saturating_sub(p))).unwrap_or(fallback)
    };
    let mut last_report = start;
    let mut report_warned = false;
    let mut server_reset = false;
    // Each REPORT answers a KEEPALIVE; ask at least once per console interval
    // and print a line when a fresh report lands, so the view is never stale.
    let ka_every = KEEPALIVE_EVERY.min(c.interval);
    let (mut fresh_console, mut fresh_log) = (false, false);
    if !c.quiet {
        println!("{}", IntervalRow::console_header());
    }

    let status = |counters: &TxCounters| Status {
        params,
        sent: counters.sent.load(Relaxed),
        next_seq: counters.next_seq.load(Relaxed),
        rx: Snapshot::default(),
    };

    while !stop.load(Relaxed) && !counters.finished.load(Relaxed) {
        let now = Instant::now();
        if now >= next_ka {
            ctl.send(Body::Keepalive(status(&counters)));
            next_ka += ka_every;
            if next_ka < now {
                next_ka = now + ka_every;
            }
        }
        match ctl.recv(&mut buf) {
            Ok(n) => {
                if let Some(p) = packet::decode(&buf[..n])
                    && p.header.session == session
                    && let Body::Report(r) = p.body
                {
                    rtt.update(ctl.now_ns(), r.echo_ts_ns);
                    if let Some(prev) = latest {
                        if r.rx.received < prev.received {
                            log.event("server statistics went backwards: server restarted? Counting from its new numbers.");
                            server_reset = true;
                            console_ts = None;
                            log_ts = None;
                            console = Ticker::new(c.interval, now);
                            logt = Ticker::new(c.log_interval, now);
                        } else if r.rx.outages > prev.outages {
                            log.event(&format!(
                                "server saw an outage (total {} outages, {} ms)",
                                r.rx.outages, r.rx.outage_ms_total
                            ));
                        }
                    }
                    latest = Some(r.rx);
                    latest_ts = p.header.ts_ns;
                    last_report = now;
                    fresh_console = true;
                    fresh_log = true;
                    if report_warned {
                        log.event("reports from the server are back");
                        report_warned = false;
                    }
                }
            }
            Err(e) if is_timeout(&e) || is_transient(&e) => {}
            Err(e) => {
                log.event(&format!("recv error: {e}"));
                std::thread::sleep(Duration::from_millis(100));
            }
        }

        let now = Instant::now();
        let silent = now.duration_since(last_report);
        if silent >= SILENCE_WARN && !report_warned {
            log.event(&format!(
                "no report from the server for {}s (return path down or server gone); still sending",
                silent.as_secs()
            ));
            report_warned = true;
        }
        if let Some(cur) = latest {
            if console.due(now) && fresh_console {
                fresh_console = false;
                let (prev, iv) = console.take(now, cur);
                let iv = server_iv(console_ts.replace(latest_ts), latest_ts, iv);
                if !c.quiet {
                    let row = IntervalRow::new(&prev, &cur, now - start, iv, rtt.last_ms);
                    println!("{}", row.console());
                }
            }
            if logt.due(now) && fresh_log {
                fresh_log = false;
                let (prev, iv) = logt.take(now, cur);
                let iv = server_iv(log_ts.replace(latest_ts), latest_ts, iv);
                log.interval(session, &peer, &IntervalRow::new(&prev, &cur, now - start, iv, rtt.last_ms));
            }
        }
    }

    tx_stop.store(true, Relaxed);
    let _ = handle.join();
    // Let the last DATA packets land before the BYE, or the server would
    // finalize first and count them as lost.
    let rtt_wait = rtt.last_ms.map(|r| Duration::from_secs_f64(r * 2.0 / 1000.0)).unwrap_or_default();
    std::thread::sleep((rtt_wait + Duration::from_millis(100)).min(Duration::from_secs(1)));
    let sent = counters.sent.load(Relaxed);
    let errors = counters.send_errors.load(Relaxed);
    let resyncs = counters.resyncs.load(Relaxed);
    let elapsed = start.elapsed();

    // ---- BYE: repeat until acknowledged or we give up. ----
    let ack = bye_exchange(&mut ctl, &mut buf, status(&counters), BYE_FOR, |_, _, _| {});
    if errors > 0 {
        log.event(&format!("{errors} send errors (network down or unreachable at the time)"));
    }
    if resyncs > 0 {
        log.event(&format!("pacing restarted {resyncs} time(s) after the sender fell behind (system busy or suspended)"));
    }
    let text = match (ack, latest) {
        (Some(r), _) => {
            if let Some(prev) = latest {
                log.interval(session, &peer, &IntervalRow::new(&prev, &r.rx, elapsed, Duration::ZERO, rtt.last_ms));
            }
            summary("Server received (client -> server)", &r.rx, elapsed, Some(sent), true)
        }
        (None, Some(last)) => {
            log.event("no BYE_ACK from the server: using its last report");
            summary("Server received, last report (client -> server)", &last, elapsed, Some(sent), false)
        }
        (None, None) => {
            log.event("never got a report from the server");
            return Ok(());
        }
    };
    if let Some(r) = ctl.drop.report() {
        log.event(&r);
    }
    let text = if server_reset {
        format!(
            "{text}note: the server restarted during the test, so its numbers only cover the time \
             since then, and loss while it was down is not counted. 'sent' is the whole test.\n"
        )
    } else {
        text
    };
    println!("{text}");
    log.note_block(&text);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_reverse(
    args: &ClientArgs,
    c: &crate::cli::Common,
    params: Params,
    mut ctl: Ctl,
    log: &mut Logger,
    stop: Arc<AtomicBool>,
    first_data: Option<(u64, u64, usize, Instant)>,
    mut buf: Vec<u8>,
) -> Result<(), String> {
    let session = ctl.session;
    let peer = args.host.clone();
    let start = Instant::now();
    let rx_epoch = start;
    let outage_ns = c.outage.as_nanos() as u64;
    let mut stats = RxStats::new(window_for_pps(params.pps), Some(0), outage_ns);
    let ns = |t: Instant| t.saturating_duration_since(rx_epoch).as_nanos() as u64;

    let on_data = |stats: &mut RxStats, log: &mut Logger, seq, ts, len, at: Instant| {
        if let Some(o) = stats.on_packet(seq, ts, ns(at), len) {
            log.event(&format!(
                "outage: no data for {:.3}s, {}",
                o.duration_ns as f64 / 1e9,
                o.describe()
            ));
        }
    };
    if let Some((seq, ts, len, at)) = first_data {
        on_data(&mut stats, log, seq, ts, len, at);
    }

    let mut console = Ticker::new(c.interval, start);
    let mut logt = Ticker::new(c.log_interval, start);
    let mut next_ka = start;
    let mut rtt = Rtt::default();
    let mut silence_warned = false;
    let mut server_sent: Option<Report> = None;
    if !c.quiet {
        println!("{}", IntervalRow::console_header());
    }

    loop {
        let now = Instant::now();
        if stop.load(Relaxed) || (!args.duration.is_zero() && now - start >= args.duration) {
            break;
        }
        if now >= next_ka {
            ctl.send(Body::Keepalive(Status { params, sent: 0, next_seq: 0, rx: stats.snapshot() }));
            next_ka += KEEPALIVE_EVERY;
            if next_ka < now {
                next_ka = now + KEEPALIVE_EVERY;
            }
        }
        match ctl.recv(&mut buf) {
            Ok(n) => {
                let at = Instant::now();
                if let Some(p) = packet::decode(&buf[..n])
                    && p.header.session == session
                {
                    match p.body {
                        Body::Data { len, .. } => {
                            on_data(&mut stats, log, p.header.seq, p.header.ts_ns, len, at);
                            if silence_warned {
                                silence_warned = false;
                            }
                        }
                        Body::Report(r) => {
                            rtt.update(ctl.now_ns(), r.echo_ts_ns);
                            server_sent = Some(r);
                        }
                        _ => {}
                    }
                }
            }
            Err(e) if is_timeout(&e) || is_transient(&e) => {}
            Err(e) => {
                log.event(&format!("recv error: {e}"));
                std::thread::sleep(Duration::from_millis(100));
            }
        }

        let now = Instant::now();
        let silence = Duration::from_nanos(stats.silence_ns(ns(now)).unwrap_or(ns(now)));
        if silence >= SILENCE_WARN && !silence_warned {
            log.event(&format!("no data from the server for {}s (outage in progress)", silence.as_secs()));
            silence_warned = true;
        }
        if console.due(now) || logt.due(now) {
            let cur = stats.snapshot();
            if console.due(now) {
                let (prev, iv) = console.take(now, cur);
                if !c.quiet {
                    println!("{}", IntervalRow::new(&prev, &cur, now - start, iv, rtt.last_ms).console());
                }
            }
            if logt.due(now) {
                let (prev, iv) = logt.take(now, cur);
                log.interval(session, &peer, &IntervalRow::new(&prev, &cur, now - start, iv, rtt.last_ms));
            }
        }
    }

    // ---- BYE: the ACK tells us how far the server really sent. ----
    let elapsed = start.elapsed();
    let st = Status { params, sent: 0, next_seq: 0, rx: stats.snapshot() };
    let ack = bye_exchange(&mut ctl, &mut buf, st, BYE_FOR, |seq, ts, len| {
        on_data(&mut stats, log, seq, ts, len, Instant::now());
    });
    if ack.is_some() {
        // Data sent just before the server stopped may still be on its way.
        let until = Instant::now() + DRAIN;
        while Instant::now() < until {
            if let Ok(n) = ctl.recv(&mut buf)
                && let Some(p) = packet::decode(&buf[..n])
                && p.header.session == session
                && let Body::Data { len, .. } = p.body
            {
                on_data(&mut stats, log, p.header.seq, p.header.ts_ns, len, Instant::now());
            }
        }
    }
    let sent_info = ack.or(server_sent);
    let tail_known = stats.finish(ack.map(|a| a.next_seq));
    if ack.is_none() {
        log.event("no BYE_ACK from the server: loss in the last moments may be uncounted");
    }
    if let Some(r) = ctl.drop.report() {
        log.event(&r);
    }
    let snap = stats.snapshot();
    log.interval(session, &peer, &IntervalRow::new(&Snapshot::default(), &snap, elapsed, elapsed, rtt.last_ms));
    let text = summary("Client received (server -> client)", &snap, elapsed, sent_info.map(|r| r.sent), tail_known);
    println!("{text}");
    log.note_block(&text);
    Ok(())
}

/// Send BYE repeatedly until a BYE_ACK arrives or `give_up` passes. DATA that
/// arrives meanwhile is handed to `on_data`.
fn bye_exchange(
    ctl: &mut Ctl,
    buf: &mut [u8],
    status: Status,
    give_up: Duration,
    mut on_data: impl FnMut(u64, u64, usize),
) -> Option<Report> {
    let end = Instant::now() + give_up;
    let mut next = Instant::now();
    while Instant::now() < end {
        if Instant::now() >= next {
            ctl.send(Body::Bye(status));
            next += BYE_EVERY;
        }
        if let Ok(n) = ctl.recv(buf)
            && let Some(p) = packet::decode(&buf[..n])
            && p.header.session == ctl.session
        {
            match p.body {
                Body::ByeAck(r) => return Some(r),
                Body::Data { len, .. } => on_data(p.header.seq, p.header.ts_ns, len),
                _ => {}
            }
        }
    }
    None
}
