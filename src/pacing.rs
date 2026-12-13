//! Precise packet pacing.
//!
//! Packets are scheduled against absolute deadlines (`start + n * interval`),
//! so small sleep errors never accumulate into drift over days. Waiting is a
//! coarse OS sleep followed by a short spin, which gives sub-millisecond
//! accuracy even on Windows (default timer tick 15.6 ms, 1 ms after
//! `timeBeginPeriod(1)`).

use std::time::{Duration, Instant};

/// If we fall this far behind (system suspended, VM paused, CPU starved)
/// we restart the schedule instead of bursting out the backlog.
const MAX_LAG: Duration = Duration::from_millis(200);

#[cfg(windows)]
const SPIN: Duration = Duration::from_micros(1500);
#[cfg(not(windows))]
const SPIN: Duration = Duration::from_micros(200);

pub struct Pacer {
    start: Instant,
    interval: Duration,
    n: u32,
    base: Instant,
    pub resyncs: u64,
}

impl Pacer {
    pub fn new(pps: u32) -> Self {
        let now = Instant::now();
        Self { start: now, interval: Duration::from_secs_f64(1.0 / pps as f64), n: 0, base: now, resyncs: 0 }
    }

    /// Block until the next packet is due.
    pub fn wait(&mut self) {
        // n is reset at every resync and every ~1M packets, so `interval * n`
        // stays exact in Duration arithmetic.
        let deadline = self.base + self.interval * self.n;
        let now = Instant::now();
        if now > deadline + MAX_LAG {
            self.resyncs += 1;
            self.base = now;
            self.n = 1;
            return;
        }
        sleep_until(deadline);
        self.n += 1;
        if self.n >= 1 << 20 {
            self.base += self.interval * self.n;
            self.n = 0;
        }
    }

    pub fn elapsed(&self) -> Duration {
        self.start.elapsed()
    }
}

pub fn sleep_until(deadline: Instant) {
    loop {
        let now = Instant::now();
        if now >= deadline {
            return;
        }
        let left = deadline - now;
        if left > SPIN {
            std::thread::sleep(left - SPIN);
        } else {
            std::hint::spin_loop();
            std::thread::yield_now();
        }
    }
}

/// Raise the Windows timer resolution to 1 ms for the life of the guard.
pub struct TimerResolution;

impl TimerResolution {
    pub fn raise() -> Self {
        #[cfg(windows)]
        // SAFETY: plain winmm call, paired with timeEndPeriod in Drop.
        unsafe {
            windows_sys::Win32::Media::timeBeginPeriod(1);
        }
        TimerResolution
    }
}

impl Drop for TimerResolution {
    fn drop(&mut self) {
        #[cfg(windows)]
        // SAFETY: matches the timeBeginPeriod(1) in raise().
        unsafe {
            windows_sys::Win32::Media::timeEndPeriod(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paces_without_drift() {
        let mut p = Pacer::new(1000);
        let t0 = Instant::now();
        for _ in 0..200 {
            p.wait();
        }
        let el = t0.elapsed();
        // 200 packets at 1 kpps: first is immediate, so ~199 ms.
        assert!(el >= Duration::from_millis(198) && el < Duration::from_millis(230), "{el:?}");
    }
}
