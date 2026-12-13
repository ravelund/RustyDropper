//! Turning cumulative snapshots into interval rows, console lines, CSV and
//! the final summary.

use std::time::{Duration, Instant};

use crate::packet::{BURST_BUCKET_LABELS, Snapshot};

pub const CSV_HEADER: &str = "timestamp_utc,session,peer,elapsed_s,interval_s,received,lost,loss_pct,\
reordered,duplicates,late,jitter_ms,rtt_ms,mbps,total_received,total_lost,total_loss_pct,max_burst,\
outages,outage_ms_total";

pub fn pct(lost: u64, received: u64) -> f64 {
    let total = lost + received;
    if total == 0 { 0.0 } else { lost as f64 * 100.0 / total as f64 }
}

/// Difference between two cumulative snapshots.
#[derive(Debug, Clone)]
pub struct IntervalRow {
    pub elapsed: Duration,
    pub interval: Duration,
    pub received: u64,
    pub lost: u64,
    pub reordered: u64,
    pub duplicates: u64,
    pub late: u64,
    pub rtt_ms: Option<f64>,
    pub mbps: f64,
    pub total: Snapshot,
}

impl IntervalRow {
    pub fn new(prev: &Snapshot, cur: &Snapshot, elapsed: Duration, interval: Duration, rtt_ms: Option<f64>) -> Self {
        let secs = interval.as_secs_f64().max(1e-9);
        Self {
            elapsed,
            interval,
            received: cur.received.saturating_sub(prev.received),
            // A late packet filling an old hole can make cumulative loss
            // shrink; the interval then shows 0 and the totals stay exact.
            lost: cur.lost.saturating_sub(prev.lost),
            reordered: cur.reordered.saturating_sub(prev.reordered),
            duplicates: cur.duplicates.saturating_sub(prev.duplicates),
            late: cur.late.saturating_sub(prev.late),
            rtt_ms,
            mbps: cur.bytes.saturating_sub(prev.bytes) as f64 * 8.0 / secs / 1e6,
            total: *cur,
        }
    }

    pub fn console_header() -> String {
        format!(
            "{:>10} {:>8} {:>6} {:>7} {:>5} {:>4} {:>5} {:>8} {:>8} {:>8} {:>9}",
            "time", "rx", "lost", "loss%", "reord", "dup", "burst", "jitter", "rtt", "Mbit/s", "tot.loss%"
        )
    }

    pub fn console(&self) -> String {
        let rtt = self.rtt_ms.map(|r| format!("{r:.1}ms")).unwrap_or_else(|| "-".into());
        format!(
            "{:>10} {:>8} {:>6} {:>6.2}% {:>5} {:>4} {:>5} {:>6.2}ms {:>8} {:>8.3} {:>8.3}%",
            hms(self.elapsed),
            self.received,
            self.lost,
            pct(self.lost, self.received),
            self.reordered,
            self.duplicates,
            self.total.max_burst,
            self.total.jitter_ns as f64 / 1e6,
            rtt,
            self.mbps,
            pct(self.total.lost, self.total.received),
        )
    }

    pub fn csv(&self, ts: &str, session: u32, peer: &str) -> String {
        let t = &self.total;
        format!(
            "{ts},{session:08x},{peer},{:.3},{:.3},{},{},{:.4},{},{},{},{:.3},{},{:.4},{},{},{:.5},{},{},{}",
            self.elapsed.as_secs_f64(),
            self.interval.as_secs_f64(),
            self.received,
            self.lost,
            pct(self.lost, self.received),
            self.reordered,
            self.duplicates,
            self.late,
            t.jitter_ns as f64 / 1e6,
            self.rtt_ms.map(|r| format!("{r:.3}")).unwrap_or_default(),
            self.mbps,
            t.received,
            t.lost,
            pct(t.lost, t.received),
            t.max_burst,
            t.outages,
            t.outage_ms_total,
        )
    }
}

/// Fires every `every`, handing out the previous snapshot to diff against.
pub struct Ticker {
    every: Duration,
    next_due: Instant,
    prev: Snapshot,
    prev_at: Instant,
}

impl Ticker {
    pub fn new(every: Duration, now: Instant) -> Self {
        Self { every, next_due: now + every, prev: Snapshot::default(), prev_at: now }
    }

    pub fn due(&self, now: Instant) -> bool {
        now >= self.next_due
    }

    /// Returns (previous snapshot, time since it) and moves on to `cur`.
    pub fn take(&mut self, now: Instant, cur: Snapshot) -> (Snapshot, Duration) {
        let prev = std::mem::replace(&mut self.prev, cur);
        let iv = now.duration_since(self.prev_at);
        self.prev_at = now;
        // Keep a steady cadence; after a long stall start afresh from now.
        self.next_due += self.every;
        if self.next_due <= now {
            self.next_due = now + self.every;
        }
        (prev, iv)
    }
}

pub fn hms(d: Duration) -> String {
    let s = d.as_secs();
    format!("{:02}:{:02}:{:02}", s / 3600, (s / 60) % 60, s % 60)
}

/// Multi-line end-of-test summary.
pub fn summary(title: &str, s: &Snapshot, elapsed: Duration, sent: Option<u64>, tail_known: bool) -> String {
    let mut out = String::new();
    out += &format!("\n=== {title} ===\n");
    out += &format!("duration      {}\n", hms(elapsed));
    if let Some(sent) = sent {
        out += &format!("sent          {sent}\n");
    }
    out += &format!("received      {}\n", s.received);
    out += &format!(
        "lost          {} ({:.4}%){}\n",
        s.lost,
        pct(s.lost, s.received),
        if tail_known { "" } else { "  [end of stream unconfirmed: loss in the last moments may be missing]" }
    );
    out += &format!("reordered     {}\n", s.reordered);
    out += &format!("duplicates    {}\n", s.duplicates);
    out += &format!("late          {}\n", s.late);
    out += &format!("jitter        {:.3} ms\n", s.jitter_ns as f64 / 1e6);
    out += &format!("outages       {} ({} ms total)\n", s.outages, s.outage_ms_total);
    out += &format!("max burst     {}\n", s.max_burst);
    out += "burst lengths ";
    let parts: Vec<String> = BURST_BUCKET_LABELS
        .iter()
        .zip(s.burst_hist.iter())
        .map(|(l, n)| format!("{l}:{n}"))
        .collect();
    out += &parts.join("  ");
    out += &format!("\n{}\n", crate::cli::CREDIT);
    out
}
