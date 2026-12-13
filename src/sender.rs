//! The paced DATA sender, shared by the client (normal mode) and the server
//! (reverse mode). Runs in its own thread.

use std::net::{SocketAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use crate::net::is_transient;
use crate::pacing::Pacer;
use crate::packet::{Params, write_data};

#[derive(Default)]
pub struct TxCounters {
    pub sent: AtomicU64,
    /// Highest seq sent + 1.
    pub next_seq: AtomicU64,
    pub send_errors: AtomicU64,
    pub resyncs: AtomicU64,
    pub finished: AtomicBool,
}

/// Fault injection for testing the measurement end to end.
#[derive(Debug, Clone, Copy, Default)]
pub struct Inject {
    pub drop_every: u64,
    pub dup_every: u64,
    pub swap_every: u64,
}

impl Inject {
    fn hits(every: u64, seq: u64) -> bool {
        every > 0 && seq % every == every - 1
    }
}

pub struct TxJob {
    pub sock: UdpSocket,
    /// `None`: the socket is connected (client). `Some`: send_to (server).
    pub dest: Option<SocketAddr>,
    pub session: u32,
    pub params: Params,
    pub start_seq: u64,
    /// Sender clock origin for DATA timestamps.
    pub epoch: Instant,
    /// Stop after this long (None = until `stop`).
    pub duration: Option<Duration>,
    pub stop: Arc<AtomicBool>,
    pub counters: Arc<TxCounters>,
    pub inject: Inject,
}

pub fn run(job: TxJob) {
    let TxJob { sock, dest, session, params, start_seq, epoch, duration, stop, counters, inject } = job;
    let hash = params.hash();
    let mut buf = vec![0u8; params.size as usize];
    let mut held: Option<Vec<u8>> = None;
    let mut pacer = Pacer::new(params.pps);
    let mut seq = start_seq;

    let send = |b: &[u8]| {
        let r = match dest {
            Some(d) => sock.send_to(b, d),
            None => sock.send(b),
        };
        if let Err(e) = r {
            // Network down, ICMP unreachable reflected back, ...: keep going,
            // the receiver will see it as loss, which is the truth.
            counters.send_errors.fetch_add(1, Relaxed);
            if !is_transient(&e) {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    };

    while !stop.load(Relaxed) {
        if let Some(d) = duration
            && pacer.elapsed() >= d
        {
            break;
        }
        pacer.wait();
        let ts = epoch.elapsed().as_nanos() as u64;
        write_data(&mut buf, session, seq, ts, hash);

        if Inject::hits(inject.drop_every, seq) {
            // simulated loss: seq is used up but nothing goes out
        } else if Inject::hits(inject.swap_every, seq) && held.is_none() {
            held = Some(buf.clone());
        } else {
            send(&buf);
            if Inject::hits(inject.dup_every, seq) {
                send(&buf);
            }
        }
        if let Some(h) = held.take_if(|_| !Inject::hits(inject.swap_every, seq)) {
            send(&h);
        }

        seq += 1;
        counters.sent.fetch_add(1, Relaxed);
        counters.next_seq.store(seq, Relaxed);
        counters.resyncs.store(pacer.resyncs, Relaxed);
    }
    if let Some(h) = held.take() {
        send(&h);
    }
    counters.finished.store(true, Relaxed);
}
