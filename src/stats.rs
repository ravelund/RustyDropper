//! Receiver statistics engine. Pure: it is fed `(seq, send_ts, arrival)` and
//! never touches sockets or clocks, so every edge case is unit-testable.
//!
//! Loss detection uses a sliding bitmap of the last `window` sequence numbers.
//! A gap is counted as *open* (provisionally lost) at once, so live numbers
//! react immediately. A packet that arrives late but inside the window fills
//! its hole and is counted as reordered. When a sequence number slides out of
//! the window without having arrived it is *final* lost, and only then does it
//! count toward the burst-length histogram. Memory is fixed no matter how long
//! the run is.

use crate::packet::{BURST_BUCKETS, BURST_BUCKET_LIMITS, Snapshot};

/// A completed silence: no packets for at least the outage threshold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Outage {
    /// Receiver-clock ns of the last packet before the silence.
    pub start_ns: u64,
    pub duration_ns: u64,
    /// Sequence numbers that did not arrive across it: `first..end`.
    pub first_missing: u64,
    pub end_missing: u64,
}

impl Outage {
    pub fn describe(&self) -> String {
        match self.end_missing - self.first_missing {
            0 => "no sequence gap (the sender paused)".into(),
            1 => format!("seq {} lost", self.first_missing),
            n => format!("{n} packets lost (seq {}..={})", self.first_missing, self.end_missing - 1),
        }
    }
}

pub struct RxStats {
    window: u64,
    bits: Vec<u64>,
    /// Sequence numbers below this are not part of the session.
    floor: Option<u64>,
    /// Highest seq seen + 1 (or the expected start before anything arrived).
    next: u64,

    received: u64,
    bytes: u64,
    open_missing: u64,
    final_lost: u64,
    reordered: u64,
    duplicates: u64,
    late: u64,

    cur_run: u64,
    max_burst: u64,
    burst_hist: [u64; BURST_BUCKETS],

    jitter_ns: f64,
    prev_transit: Option<i64>,

    last_arrival: Option<u64>,
    outage_threshold_ns: u64,
    outages: u64,
    outage_ns_total: u64,
}

/// Reorder window for a given packet rate: about half a second of packets,
/// so burst statistics are final within ~0.5 s while still tolerating
/// normal reordering. Power of two, 64..=65536.
pub fn window_for_pps(pps: u32) -> usize {
    ((pps / 2) as usize).clamp(64, 65536).next_power_of_two()
}

impl RxStats {
    /// `start_seq`: `Some(0)` when we know the stream starts at 0 (we got the
    /// HELLO), so loss of the very first packets is counted. `None` when we
    /// joined mid-stream: counting begins at the first packet that arrives.
    pub fn new(window: usize, start_seq: Option<u64>, outage_threshold_ns: u64) -> Self {
        assert!(window.is_power_of_two() && window >= 64);
        Self {
            window: window as u64,
            bits: vec![0; window / 64],
            floor: start_seq,
            next: start_seq.unwrap_or(0),
            received: 0,
            bytes: 0,
            open_missing: 0,
            final_lost: 0,
            reordered: 0,
            duplicates: 0,
            late: 0,
            cur_run: 0,
            max_burst: 0,
            burst_hist: [0; BURST_BUCKETS],
            jitter_ns: 0.0,
            prev_transit: None,
            last_arrival: None,
            outage_threshold_ns,
            outages: 0,
            outage_ns_total: 0,
        }
    }

    fn slot(&self, seq: u64) -> (usize, u64) {
        let i = seq & (self.window - 1);
        ((i / 64) as usize, 1u64 << (i % 64))
    }
    fn test_and_clear(&mut self, seq: u64) -> bool {
        let (w, m) = self.slot(seq);
        let was = self.bits[w] & m != 0;
        self.bits[w] &= !m;
        was
    }
    fn test(&self, seq: u64) -> bool {
        let (w, m) = self.slot(seq);
        self.bits[w] & m != 0
    }
    fn set(&mut self, seq: u64) {
        let (w, m) = self.slot(seq);
        self.bits[w] |= m;
    }

    fn end_run(&mut self) {
        if self.cur_run > 0 {
            let run = self.cur_run;
            self.max_burst = self.max_burst.max(run);
            let b = BURST_BUCKET_LIMITS.iter().position(|&lim| run <= lim).unwrap();
            self.burst_hist[b] += 1;
            self.cur_run = 0;
        }
    }

    fn lose(&mut self, n: u64) {
        self.cur_run += n;
        self.final_lost += n;
        self.open_missing -= n;
    }

    /// Finalize every seq in `lo..hi`, all of which must be below `self.next`.
    fn finalize(&mut self, lo: u64, hi: u64) {
        let lo = lo.max(self.floor.unwrap_or(0));
        if hi <= lo {
            return;
        }
        // Part still covered by the bitmap.
        let win_lo = lo.max(self.next.saturating_sub(self.window));
        // Anything below the bitmap (only possible after a huge jump) never
        // arrived: handled arithmetically, no per-packet loop.
        if win_lo > lo {
            self.lose(win_lo - lo);
        }
        for seq in win_lo..hi {
            if self.test_and_clear(seq) {
                self.end_run();
            } else {
                self.lose(1);
            }
        }
    }

    /// Move the top of the window to `new_next`, finalizing what slides out.
    fn advance(&mut self, new_next: u64) {
        let old_next = self.next;
        // Seqs old_next..new_next-1 are the new gap (the packet at new_next-1
        // is the one arriving now and is not missing).
        self.open_missing += new_next - 1 - old_next;
        let leave_lo = old_next.saturating_sub(self.window);
        let leave_hi = new_next.saturating_sub(self.window);
        if leave_hi > leave_lo {
            // Seqs in old_next..leave_hi were never seen and have no bits.
            let in_window_hi = leave_hi.min(old_next);
            self.finalize(leave_lo, in_window_hi);
            let floor = self.floor.unwrap_or(0);
            let never_lo = old_next.max(floor);
            if leave_hi > never_lo {
                self.lose(leave_hi - never_lo);
            }
        }
        self.next = new_next;
    }

    /// Feed one DATA packet. Returns a completed outage if this packet ended
    /// a silence longer than the threshold.
    pub fn on_packet(&mut self, seq: u64, send_ts_ns: u64, arrival_ns: u64, len: usize) -> Option<Outage> {
        if self.floor.is_none() {
            self.floor = Some(seq);
            self.next = seq;
        }
        let floor = self.floor.unwrap();

        let mut outage = None;
        if let Some(last) = self.last_arrival {
            let gap = arrival_ns.saturating_sub(last);
            if gap >= self.outage_threshold_ns {
                self.outages += 1;
                self.outage_ns_total += gap;
                outage = Some(Outage {
                    start_ns: last,
                    duration_ns: gap,
                    first_missing: self.next,
                    end_missing: seq.max(self.next),
                });
            }
        }
        self.last_arrival = Some(arrival_ns.max(self.last_arrival.unwrap_or(0)));

        if seq < floor {
            self.late += 1;
            return outage;
        }

        if seq >= self.next {
            self.advance(seq + 1);
            self.set(seq);
        } else if self.next - seq <= self.window {
            if self.test(seq) {
                self.duplicates += 1;
                return outage;
            }
            self.set(seq);
            self.reordered += 1;
            self.open_missing -= 1;
        } else {
            // Older than the window: it was already counted lost and we can't
            // tell a duplicate from a very late packet. For real-time media
            // it is lost either way.
            self.late += 1;
            return outage;
        }

        self.received += 1;
        self.bytes += len as u64;

        let transit = (arrival_ns as i64).wrapping_sub(send_ts_ns as i64);
        if let Some(prev) = self.prev_transit {
            let d = transit.wrapping_sub(prev).unsigned_abs() as f64;
            self.jitter_ns += (d - self.jitter_ns) / 16.0; // RFC 3550 §6.4.1
        }
        self.prev_transit = Some(transit);
        outage
    }

    /// End of stream. `sender_next` is the sender's highest seq + 1 if we
    /// learned it (from BYE / REPORT): packets lost at the very end leave no
    /// gap behind them and can only be counted this way. Returns false when
    /// the tail is unknown.
    pub fn finish(&mut self, sender_next: Option<u64>) -> bool {
        if self.floor.is_none() {
            self.floor = Some(0);
        }
        // Finalize what is still in the window, then the unseen tail after it
        // (in that order, so a burst running into the tail stays one burst).
        let old = self.next;
        self.finalize(old.saturating_sub(self.window), old);
        if let Some(sn) = sender_next
            && sn > old
        {
            let n = sn - old;
            self.open_missing += n;
            self.lose(n);
            self.next = sn;
        }
        self.end_run();
        sender_next.is_some()
    }

    /// Nanoseconds since the last packet (for "silent for X" in live output).
    pub fn silence_ns(&self, now_ns: u64) -> Option<u64> {
        self.last_arrival.map(|l| now_ns.saturating_sub(l))
    }

    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            received: self.received,
            bytes: self.bytes,
            lost: self.final_lost + self.open_missing,
            reordered: self.reordered,
            duplicates: self.duplicates,
            late: self.late,
            max_burst: self.max_burst.max(self.cur_run),
            burst_hist: self.burst_hist,
            jitter_ns: self.jitter_ns as u64,
            outages: self.outages,
            outage_ms_total: self.outage_ns_total / 1_000_000,
            next_seq: if self.received > 0 || self.final_lost + self.open_missing > 0 { self.next } else { 0 },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const W: usize = 64;
    const MS: u64 = 1_000_000;

    /// Feed seqs at 20 ms spacing with zero network delay.
    fn feed(st: &mut RxStats, seqs: &[u64]) {
        for (i, &s) in seqs.iter().enumerate() {
            st.on_packet(s, s.wrapping_mul(20 * MS), (i as u64 + 1000) * 20 * MS, 172);
        }
    }

    fn new() -> RxStats {
        RxStats::new(W, Some(0), 10_000 * MS)
    }

    #[test]
    fn no_loss() {
        let mut st = new();
        feed(&mut st, &(0..1000).collect::<Vec<_>>());
        st.finish(Some(1000));
        let s = st.snapshot();
        assert_eq!((s.received, s.lost, s.reordered, s.duplicates, s.max_burst), (1000, 0, 0, 0, 0));
        assert_eq!(s.burst_hist, [0; 7]);
    }

    #[test]
    fn single_loss_is_immediate_and_final() {
        let mut st = new();
        let seqs: Vec<u64> = (0..200).filter(|&s| s != 50).collect();
        feed(&mut st, &seqs[..60]);
        assert_eq!(st.snapshot().lost, 1, "open loss visible at once");
        feed(&mut st, &seqs[60..]);
        st.finish(Some(200));
        let s = st.snapshot();
        assert_eq!((s.received, s.lost, s.max_burst), (199, 1, 1));
        assert_eq!(s.burst_hist[0], 1);
    }

    #[test]
    fn burst_loss_histogram() {
        let mut st = new();
        // bursts of 1, 2, 4, 20
        let drop = |s: u64| s == 10 || (30..32).contains(&s) || (60..64).contains(&s) || (100..120).contains(&s);
        let seqs: Vec<u64> = (0..300).filter(|&s| !drop(s)).collect();
        feed(&mut st, &seqs);
        st.finish(Some(300));
        let s = st.snapshot();
        assert_eq!(s.lost, 27);
        assert_eq!(s.max_burst, 20);
        assert_eq!(s.burst_hist, [1, 1, 1, 0, 1, 0, 0]);
    }

    #[test]
    fn reorder_inside_window_is_not_loss() {
        let mut st = new();
        let mut seqs: Vec<u64> = (0..100).collect();
        seqs.swap(10, 11);
        seqs.remove(40);
        seqs.insert(70, 40); // 30 positions late, inside 64-window
        feed(&mut st, &seqs);
        st.finish(Some(100));
        let s = st.snapshot();
        assert_eq!((s.received, s.lost, s.reordered, s.late), (100, 0, 2, 0));
        assert_eq!(s.burst_hist, [0; 7]);
    }

    #[test]
    fn reorder_outside_window_is_lost_and_late() {
        let mut st = new();
        let mut seqs: Vec<u64> = (0..300).collect();
        seqs.remove(5);
        seqs.push(5); // arrives ~295 packets late
        feed(&mut st, &seqs);
        st.finish(Some(300));
        let s = st.snapshot();
        assert_eq!((s.received, s.lost, s.reordered, s.late), (299, 1, 0, 1));
    }

    #[test]
    fn duplicates() {
        let mut st = new();
        feed(&mut st, &[0, 1, 2, 2, 3, 1, 4]);
        st.finish(Some(5));
        let s = st.snapshot();
        assert_eq!((s.received, s.duplicates, s.lost), (5, 2, 0));
    }

    #[test]
    fn huge_forward_jump_is_arithmetic() {
        let mut st = new();
        feed(&mut st, &[0, 1, 2]);
        // Jump ~10^12 ahead: must not loop per packet.
        let far = 1_000_000_000_003u64;
        feed(&mut st, &[far, far + 1]);
        st.finish(Some(far + 2));
        let s = st.snapshot();
        assert_eq!(s.lost, far - 3);
        assert_eq!(s.max_burst, far - 3);
        assert_eq!(s.burst_hist[6], 1);
        assert_eq!(s.received, 5);
    }

    #[test]
    fn leading_loss_counted_when_start_known() {
        let mut st = new();
        feed(&mut st, &(5..100).collect::<Vec<_>>());
        st.finish(Some(100));
        assert_eq!(st.snapshot().lost, 5);
    }

    #[test]
    fn joined_mid_stream_does_not_count_history() {
        let mut st = RxStats::new(W, None, 10_000 * MS);
        feed(&mut st, &(5000..5100).collect::<Vec<_>>());
        st.finish(Some(5100));
        let s = st.snapshot();
        assert_eq!((s.received, s.lost), (100, 0));
    }

    #[test]
    fn tail_loss_needs_sender_count() {
        let mut st = new();
        feed(&mut st, &(0..90).collect::<Vec<_>>());
        assert!(st.finish(Some(100)));
        let s = st.snapshot();
        assert_eq!((s.lost, s.max_burst), (10, 10));

        let mut st = new();
        feed(&mut st, &(0..90).collect::<Vec<_>>());
        assert!(!st.finish(None));
        assert_eq!(st.snapshot().lost, 0);
    }

    #[test]
    fn jitter_constant_delay_is_zero_and_variable_is_not() {
        let mut st = new();
        for s in 0..100u64 {
            st.on_packet(s, s * 20 * MS, s * 20 * MS + 5 * MS, 100);
        }
        assert_eq!(st.snapshot().jitter_ns, 0);
        let mut st = new();
        for s in 0..1000u64 {
            let extra = if s % 2 == 0 { 0 } else { 4 * MS };
            st.on_packet(s, s * 20 * MS, s * 20 * MS + extra, 100);
        }
        // Alternating 4 ms swings converge towards 4 ms.
        let j = st.snapshot().jitter_ns;
        assert!((3 * MS..=4 * MS).contains(&j), "jitter {j}");
    }

    #[test]
    fn outage_detected() {
        let mut st = RxStats::new(W, Some(0), 500 * MS);
        for s in 0..10u64 {
            assert!(st.on_packet(s, s * 20 * MS, s * 20 * MS, 100).is_none());
        }
        // 1.2 s silence, seqs 10..70 lost
        let o = st.on_packet(70, 70 * 20 * MS, 9 * 20 * MS + 1200 * MS, 100).unwrap();
        assert_eq!((o.first_missing, o.end_missing, o.duration_ns), (10, 70, 1200 * MS));
        let s = st.snapshot();
        assert_eq!((s.outages, s.outage_ms_total, s.lost), (1, 1200, 60));
    }

    #[test]
    fn window_sizing() {
        assert_eq!(window_for_pps(50), 64);
        assert_eq!(window_for_pps(1000), 512);
        assert_eq!(window_for_pps(10_000_000), 65536);
    }
}
