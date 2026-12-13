//! Server: one UDP socket, any number of client sessions keyed by
//! (address, session id). Receives streams, or sends one per reverse session.
//!
//! Nothing here assumes a packet arrives. Sessions are created from whichever
//! packet gets through first (HELLO, DATA or KEEPALIVE), every reply is
//! repeatable, and sessions end by BYE *or* by timeout.

use std::collections::{HashMap, HashSet};
use std::net::{SocketAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::cli::ServerArgs;
use crate::logger::Logger;
use crate::net::{self, is_timeout, is_transient};
use crate::packet::{self, Body, Header, Params, Report, Snapshot, Status};
use crate::report::{IntervalRow, Ticker, summary};
use crate::sender::{self, Inject, TxCounters, TxJob};
use crate::stats::{RxStats, window_for_pps};

/// Reorder window when we joined without knowing the packet rate.
const UNKNOWN_RATE_WINDOW: usize = 1024;
/// Keep a finished session around this long to re-answer repeated BYEs.
const CLOSED_LINGER: Duration = Duration::from_secs(30);
const SILENCE_WARN: Duration = Duration::from_secs(5);

enum Kind {
    Rx { stats: RxStats, silence_warned: bool },
    Tx { stop: Arc<AtomicBool>, counters: Arc<TxCounters>, handle: Option<JoinHandle<()>>, peer_rx: Snapshot, timed_out: bool },
}

struct Session {
    id: u32,
    peer: SocketAddr,
    peer_str: String,
    params: Option<Params>,
    epoch: Instant,
    last_heard: Instant,
    kind: Kind,
    console: Ticker,
    logt: Ticker,
    closed: Option<(Report, Instant)>,
    hash_warned: bool,
}

impl Session {
    fn tag(&self) -> String {
        format!("[{:08x} {}]", self.id, self.peer)
    }

    fn snapshot(&self) -> Snapshot {
        match &self.kind {
            Kind::Rx { stats, .. } => stats.snapshot(),
            Kind::Tx { peer_rx, .. } => *peer_rx,
        }
    }
}

struct Server {
    sock: UdpSocket,
    /// Keyed by session id alone: if a NAT rebinds the client to a new
    /// address/port (e.g. after an outage) the session and its counts go on.
    sessions: HashMap<u32, Session>,
    refused: HashSet<u32>,
    max_reverse_mbps: f64,
    drop: net::RxDrop,
    log: Logger,
    quiet: bool,
    interval: Duration,
    log_interval: Duration,
    outage_ns: u64,
    peer_timeout: Duration,
    session_timeout: Duration,
    ctl_seq: u64,
    epoch: Instant,
}

pub fn run(args: ServerArgs, stop: Arc<AtomicBool>) -> Result<(), String> {
    let c = &args.common;
    let bind: SocketAddr = format!(
        "{}:{}",
        if args.bind.contains(':') { format!("[{}]", args.bind) } else { args.bind.clone() },
        c.port
    )
    .parse()
    .map_err(|e| format!("bad --bind {}: {e}", args.bind))?;
    let sock = net::udp_socket(bind, 0).map_err(|e| format!("bind {bind}: {e}"))?;
    let mut log = Logger::new(c.log_dir.clone(), "server").map_err(|e| format!("log dir: {e}"))?;
    log.event(&format!("server listening on udp {bind}. Made By Ravelund"));

    let mut srv = Server {
        sock,
        sessions: HashMap::new(),
        refused: HashSet::new(),
        max_reverse_mbps: args.max_reverse_mbps,
        drop: net::RxDrop::new(c.inject_rx_drop),
        log,
        quiet: c.quiet,
        interval: c.interval,
        log_interval: c.log_interval,
        outage_ns: c.outage.as_nanos() as u64,
        peer_timeout: c.peer_timeout,
        session_timeout: args.session_timeout,
        ctl_seq: 0,
        epoch: Instant::now(),
    };
    let mut buf = vec![0u8; 65536];
    while !stop.load(Relaxed) {
        match srv.sock.recv_from(&mut buf) {
            Ok((n, from)) => {
                if srv.drop.hit(&buf[..n]) {
                    continue;
                }
                if let Some(p) = packet::decode(&buf[..n]) {
                    srv.handle(from, p.header, p.body, Instant::now());
                }
            }
            Err(e) if is_timeout(&e) || is_transient(&e) => {}
            Err(e) => {
                srv.log.event(&format!("recv error: {e}"));
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        srv.housekeeping(Instant::now());
    }
    srv.shutdown();
    Ok(())
}

impl Server {
    fn reply(&mut self, to: SocketAddr, session: u32, body: Body) {
        let ts = self.epoch.elapsed().as_nanos() as u64;
        let bytes = packet::encode(session, self.ctl_seq, ts, &body);
        self.ctl_seq += 1;
        let _ = self.sock.send_to(&bytes, to);
    }

    fn new_session(&mut self, peer: SocketAddr, id: u32, params: Option<Params>, kind: Kind, now: Instant, how: &str) {
        let s = Session {
            id,
            peer,
            peer_str: peer.to_string(),
            params,
            epoch: now,
            last_heard: now,
            kind,
            console: Ticker::new(self.interval, now),
            logt: Ticker::new(self.log_interval, now),
            closed: None,
            hash_warned: false,
        };
        let desc = match params {
            Some(p) => format!(
                "{} pps x {} B, dscp {}, {}",
                p.pps,
                p.size,
                p.dscp,
                if p.reverse { "reverse: server sends" } else { "client sends" }
            ),
            None => "parameters unknown".into(),
        };
        self.log.event(&format!("{} new session ({how}): {desc}", s.tag()));
        if !self.quiet {
            println!("{:>19} {}", "session", IntervalRow::console_header());
        }
        self.sessions.insert(id, s);
    }

    fn rx_kind(&self, params: Option<Params>, start_seq: Option<u64>) -> Kind {
        let window = params.map(|p| window_for_pps(p.pps)).unwrap_or(UNKNOWN_RATE_WINDOW);
        Kind::Rx { stats: RxStats::new(window, start_seq, self.outage_ns), silence_warned: false }
    }

    fn tx_kind(&self, peer: SocketAddr, id: u32, params: Params, start_seq: u64, now: Instant) -> Kind {
        let stop = Arc::new(AtomicBool::new(false));
        let counters = Arc::new(TxCounters::default());
        counters.next_seq.store(start_seq, Relaxed);
        // When resuming, earlier seqs were sent by our previous incarnation.
        counters.sent.store(start_seq, Relaxed);
        let job = TxJob {
            sock: self.sock.try_clone().expect("clone socket"),
            dest: Some(peer),
            session: id,
            params,
            start_seq,
            epoch: now,
            duration: None, // the client decides when to stop; peer timeout guards us
            stop: stop.clone(),
            counters: counters.clone(),
            inject: Inject::default(),
        };
        if params.dscp != 0 {
            // Shared socket: also marks our control replies, which is harmless.
            net::apply_dscp(&self.sock, params.dscp);
        }
        let handle = std::thread::Builder::new()
            .name(format!("tx-{id:08x}"))
            .spawn(move || sender::run(job))
            .expect("spawn sender");
        Kind::Tx { stop, counters, handle: Some(handle), peer_rx: Snapshot::default(), timed_out: false }
    }

    fn handle(&mut self, from: SocketAddr, h: Header, body: Body, now: Instant) {
        let key = h.session;
        if let Some(s) = self.sessions.get(&key)
            && s.peer != from
            && s.closed.is_none()
        {
            self.migrate(key, from, now);
        }
        match body {
            Body::Hello(p) => {
                if !self.sessions.contains_key(&key) && p.reverse && !self.reverse_allowed(&p, key, from) {
                    return;
                }
                if !self.sessions.contains_key(&key) {
                    let kind = if p.reverse { self.tx_kind(from, h.session, p, 0, now) } else { self.rx_kind(Some(p), Some(0)) };
                    self.new_session(from, h.session, Some(p), kind, now, "hello");
                }
                // Repeated HELLO (our ACK was lost): just answer again.
                if let Some(s) = self.sessions.get_mut(&key) {
                    s.last_heard = now;
                }
                self.reply(from, h.session, Body::HelloAck(p));
            }

            Body::Data { params_hash, len } => {
                if !self.sessions.contains_key(&key) {
                    // HELLO lost, or we restarted mid-test: count from here on.
                    let kind = self.rx_kind(None, None);
                    self.new_session(from, h.session, None, kind, now, "joined mid-stream");
                }
                let s = self.sessions.get_mut(&key).unwrap();
                if s.closed.is_some() {
                    return;
                }
                s.last_heard = now;
                if let Some(p) = s.params
                    && p.hash() != params_hash
                    && !s.hash_warned
                {
                    s.hash_warned = true;
                    let tag = s.tag();
                    self.log.event(&format!("{tag} data parameters differ from the HELLO (client changed?)"));
                }
                let s = self.sessions.get_mut(&key).unwrap();
                if let Kind::Rx { stats, silence_warned } = &mut s.kind {
                    let arrival = now.saturating_duration_since(s.epoch).as_nanos() as u64;
                    *silence_warned = false;
                    if let Some(o) = stats.on_packet(h.seq, h.ts_ns, arrival, len) {
                        let msg = format!(
                            "{} outage: no data for {:.3}s, {}",
                            s.tag(),
                            o.duration_ns as f64 / 1e9,
                            o.describe()
                        );
                        self.log.event(&msg);
                    }
                }
            }

            Body::Keepalive(st) => {
                if !self.sessions.contains_key(&key) {
                    if st.params.reverse && !self.reverse_allowed(&st.params, key, from) {
                        return;
                    }
                    self.session_from_keepalive(from, h.session, st, now);
                }
                let s = self.sessions.get_mut(&key).unwrap();
                if s.closed.is_some() {
                    return;
                }
                s.last_heard = now;
                if s.params.is_none() {
                    s.params = Some(st.params);
                }
                let mut resume: Option<(Params, u64)> = None;
                let rep = match &mut s.kind {
                    Kind::Rx { stats, .. } => Report { echo_ts_ns: h.ts_ns, sent: 0, next_seq: 0, rx: stats.snapshot() },
                    Kind::Tx { counters, peer_rx, timed_out, .. } => {
                        *peer_rx = st.rx;
                        if *timed_out {
                            resume = Some((st.params, counters.next_seq.load(Relaxed)));
                        }
                        Report {
                            echo_ts_ns: h.ts_ns,
                            sent: counters.sent.load(Relaxed),
                            next_seq: counters.next_seq.load(Relaxed),
                            rx: Snapshot::default(),
                        }
                    }
                };
                if let Some((p, seq)) = resume {
                    // The client came back after we gave up on it.
                    let tag = s.tag();
                    let peer_rx = st.rx;
                    let mut kind = self.tx_kind(from, h.session, p, seq, now);
                    if let Kind::Tx { peer_rx: pr, .. } = &mut kind {
                        *pr = peer_rx;
                    }
                    self.sessions.get_mut(&key).unwrap().kind = kind;
                    self.log.event(&format!("{tag} client is back, sending again from seq {seq}"));
                }
                self.reply(from, h.session, Body::Report(rep));
            }

            Body::Bye(st) => {
                let Some(s) = self.sessions.get_mut(&key) else {
                    // We don't know this session (we restarted): nothing true to say.
                    return;
                };
                if let Some((mut rep, _)) = s.closed {
                    rep.echo_ts_ns = h.ts_ns;
                    self.reply(from, h.session, Body::ByeAck(rep));
                    return;
                }
                let rep = self.close(key, Some(st), h.ts_ns, now, "client said bye");
                self.reply(from, h.session, Body::ByeAck(rep));
            }

            Body::HelloAck(_) | Body::Report(_) | Body::ByeAck(_) => {}
        }
    }

    /// Refuse reverse streams above the configured rate cap.
    fn reverse_allowed(&mut self, p: &Params, id: u32, from: SocketAddr) -> bool {
        let mbps = p.pps as f64 * p.size as f64 * 8.0 / 1e6;
        if mbps <= self.max_reverse_mbps {
            return true;
        }
        if self.refused.insert(id) {
            self.log.event(&format!(
                "[{id:08x} {from}] refused reverse stream of {mbps:.1} Mbit/s (limit --max-reverse-mbps {})",
                self.max_reverse_mbps
            ));
        }
        false
    }

    /// The client's address changed (NAT rebinding): follow it.
    fn migrate(&mut self, key: u32, to: SocketAddr, now: Instant) {
        let s = self.sessions.get_mut(&key).unwrap();
        let old = std::mem::replace(&mut s.peer, to);
        s.peer_str = to.to_string();
        let tag = s.tag();
        let mut restart = None;
        if let Kind::Tx { stop, counters, handle, peer_rx, timed_out } = &mut s.kind
            && !*timed_out
        {
            stop.store(true, Relaxed);
            if let Some(h) = handle.take() {
                let _ = h.join();
            }
            restart = Some((counters.next_seq.load(Relaxed), *peer_rx));
        }
        if let Some((seq, peer_rx)) = restart {
            let params = s.params.expect("tx session has params");
            let mut kind = self.tx_kind(to, key, params, seq, now);
            if let Kind::Tx { peer_rx: pr, .. } = &mut kind {
                *pr = peer_rx;
            }
            self.sessions.get_mut(&key).unwrap().kind = kind;
        }
        self.log.event(&format!("{tag} client address changed from {old} (NAT rebinding?), following it"));
    }

    fn session_from_keepalive(&mut self, from: SocketAddr, id: u32, st: Status, now: Instant) {
        if st.params.reverse {
            // We restarted while sending: carry on from what the client has.
            let seq = st.rx.next_seq;
            let mut kind = self.tx_kind(from, id, st.params, seq, now);
            if let Kind::Tx { peer_rx, .. } = &mut kind {
                *peer_rx = st.rx;
            }
            self.new_session(from, id, Some(st.params), kind, now, &format!("resumed from keepalive at seq {seq}"));
        } else {
            let kind = self.rx_kind(Some(st.params), None);
            self.new_session(from, id, Some(st.params), kind, now, "joined from keepalive");
        }
    }

    /// Finish a session: final numbers, summary, CSV row. Returns the BYE_ACK.
    fn close(&mut self, key: u32, bye: Option<Status>, echo: u64, now: Instant, why: &str) -> Report {
        let s = self.sessions.get_mut(&key).unwrap();
        let elapsed = now.duration_since(s.epoch);
        let tag = s.tag();
        let (rep, text, final_snap) = match &mut s.kind {
            Kind::Rx { stats, .. } => {
                let tail_known = stats.finish(bye.map(|b| b.next_seq));
                let snap = stats.snapshot();
                let rep = Report { echo_ts_ns: echo, sent: 0, next_seq: 0, rx: snap };
                let text = summary(&format!("{tag} received"), &snap, elapsed, bye.map(|b| b.sent), tail_known);
                (rep, text, snap)
            }
            Kind::Tx { stop, counters, handle, peer_rx, .. } => {
                stop.store(true, Relaxed);
                if let Some(h) = handle.take() {
                    let _ = h.join();
                }
                if let Some(b) = bye {
                    *peer_rx = b.rx;
                }
                let sent = counters.sent.load(Relaxed);
                let rep = Report { echo_ts_ns: echo, sent, next_seq: counters.next_seq.load(Relaxed), rx: Snapshot::default() };
                let text = summary(&format!("{tag} sent; client's view at bye"), peer_rx, elapsed, Some(sent), false);
                (rep, text, *peer_rx)
            }
        };
        let (prev, iv) = s.logt.take(now, final_snap);
        let row = IntervalRow::new(&prev, &final_snap, elapsed, iv, None);
        let peer_str = s.peer_str.clone();
        let id = s.id;
        s.closed = Some((rep, now));
        self.log.interval(id, &peer_str, &row);
        self.log.event(&format!("{tag} session ended: {why}"));
        println!("{text}");
        self.log.note_block(&text);
        rep
    }

    fn housekeeping(&mut self, now: Instant) {
        let mut to_close = Vec::new();
        let mut to_remove = Vec::new();
        let mut events = Vec::new();
        for (key, s) in self.sessions.iter_mut() {
            if let Some((_, at)) = s.closed {
                if now.duration_since(at) > CLOSED_LINGER {
                    to_remove.push(*key);
                }
                continue;
            }
            let cur = s.snapshot();
            if s.console.due(now) {
                let (prev, iv) = s.console.take(now, cur);
                if !self.quiet {
                    let row = IntervalRow::new(&prev, &cur, now.duration_since(s.epoch), iv, None);
                    println!("{:>8x} {:>10} {}", s.id, short_peer(&s.peer), row.console());
                }
            }
            if s.logt.due(now) {
                let (prev, iv) = s.logt.take(now, cur);
                let row = IntervalRow::new(&prev, &cur, now.duration_since(s.epoch), iv, None);
                self.log.interval(s.id, &s.peer_str, &row);
            }
            let quiet_for = now.duration_since(s.last_heard);
            match &mut s.kind {
                Kind::Rx { silence_warned, .. } => {
                    if quiet_for >= SILENCE_WARN && !*silence_warned {
                        *silence_warned = true;
                        events.push(format!("{} no data for {}s (outage in progress)", s.tag(), quiet_for.as_secs()));
                    }
                    if quiet_for >= self.session_timeout {
                        to_close.push((*key, "idle timeout"));
                    }
                }
                Kind::Tx { stop, timed_out, .. } => {
                    if quiet_for >= self.peer_timeout && !*timed_out {
                        // Never keep blasting a peer that may be gone.
                        stop.store(true, Relaxed);
                        *timed_out = true;
                        events.push(format!(
                            "{} nothing from the client for {}s: stopped sending (resumes if it comes back)",
                            s.tag(),
                            quiet_for.as_secs()
                        ));
                    }
                    if quiet_for >= self.session_timeout {
                        to_close.push((*key, "idle timeout"));
                    }
                }
            }
        }
        for e in events {
            self.log.event(&e);
        }
        for (key, why) in to_close {
            self.close(key, None, 0, now, why);
        }
        for key in to_remove {
            self.sessions.remove(&key);
        }
    }

    fn shutdown(&mut self) {
        let now = Instant::now();
        let open: Vec<_> = self.sessions.iter().filter(|(_, s)| s.closed.is_none()).map(|(k, _)| *k).collect();
        for key in open {
            self.close(key, None, 0, now, "server stopped");
        }
        if let Some(r) = self.drop.report() {
            self.log.event(&r);
        }
        self.log.event("server stopped");
    }
}

fn short_peer(p: &SocketAddr) -> String {
    let s = p.ip().to_string();
    if s.len() > 10 { format!("…{}", &s[s.len() - 9..]) } else { s }
}
