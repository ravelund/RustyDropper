use std::path::PathBuf;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};

use crate::packet::{DATA_MIN_LEN, MAX_PAYLOAD};

pub const CREDIT: &str = "Made By Ravelund";
pub const VERSION_LINE: &str = concat!(env!("CARGO_PKG_VERSION"), " - Made By Ravelund");

#[derive(Parser, Debug)]
#[command(
    name = "rustydropper",
    version = VERSION_LINE,
    about = "UDP packet-loss meter: send a paced UDP stream (e.g. RTP-like) and measure loss, \
             bursts, reordering, jitter and outages. Made By Ravelund",
    after_help = "Examples:\n  \
        rustydropper server --port 5004 --log-dir ./logs\n  \
        rustydropper client 10.0.0.5 --port 5004 --profile g711 --duration 72h --dscp 46\n  \
        rustydropper client 10.0.0.5 --pps 1000 --size 1200 --reverse\n\n\
        Made By Ravelund"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Listen for clients. Receives their stream, or sends one in reverse mode.
    Server(ServerArgs),
    /// Connect to a server and send a stream (or receive one with --reverse).
    Client(ClientArgs),
}

#[derive(Args, Debug, Clone)]
pub struct Common {
    /// UDP port.
    #[arg(short, long, default_value_t = 5004)]
    pub port: u16,

    /// Directory for interval CSV and event logs (rotated daily, UTC).
    #[arg(long)]
    pub log_dir: Option<PathBuf>,

    /// Console report interval.
    #[arg(short, long, default_value = "1s", value_parser = parse_duration)]
    pub interval: Duration,

    /// Log file report interval.
    #[arg(long, default_value = "10s", value_parser = parse_duration)]
    pub log_interval: Duration,

    /// A silence at least this long is logged as an outage.
    #[arg(long, default_value = "500ms", value_parser = parse_duration)]
    pub outage: Duration,

    /// Stop sending (reverse mode) after hearing nothing from the peer for this long.
    #[arg(long, default_value = "30s", value_parser = parse_duration)]
    pub peer_timeout: Duration,

    /// Do not print interval lines (events and summary are still printed).
    #[arg(short, long)]
    pub quiet: bool,

    /// Testing aid: drop this percentage of all received packets, control included.
    #[arg(long, hide = true, default_value_t = 0.0)]
    pub inject_rx_drop: f64,
}

#[derive(Args, Debug)]
pub struct ServerArgs {
    #[command(flatten)]
    pub common: Common,

    /// Address to bind to ("::" for IPv6).
    #[arg(short, long, default_value = "0.0.0.0")]
    pub bind: String,

    /// Forget a session after this long without any packet. Data arriving
    /// after that starts a new session, so loss across the gap is not counted.
    #[arg(long, default_value = "24h", value_parser = parse_duration)]
    pub session_timeout: Duration,

    /// Refuse reverse streams above this rate (Mbit/s), so a stray or forged
    /// request can't make the server flood an address. 0 = refuse reverse.
    #[arg(long, default_value_t = 100.0)]
    pub max_reverse_mbps: f64,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum Profile {
    /// G.711 voice, 20 ms ptime: 50 pps, 172 B (~69 kbit/s).
    G711,
    /// G.729 voice, 20 ms ptime: 50 pps, 32 B.
    G729,
    /// Opus voice, 20 ms: 50 pps, 132 B (~53 kbit/s).
    Opus,
    /// Video ~1 Mbit/s: 1200 B packets.
    Video1m,
    /// Video ~4 Mbit/s: 1200 B packets.
    Video4m,
}

impl Profile {
    /// (pps, UDP payload bytes)
    pub fn rate(self) -> (u32, u16) {
        match self {
            Profile::G711 => (50, 172),
            Profile::G729 => (50, 32),
            Profile::Opus => (50, 132),
            Profile::Video1m => (104, 1200),
            Profile::Video4m => (417, 1200),
        }
    }
}

#[derive(Args, Debug)]
pub struct ClientArgs {
    /// Server host name or IP address.
    pub host: String,

    #[command(flatten)]
    pub common: Common,

    /// Traffic profile. --pps / --size / --bitrate override parts of it.
    #[arg(long, value_enum, default_value_t = Profile::G711)]
    pub profile: Profile,

    /// Packets per second.
    #[arg(long)]
    pub pps: Option<u32>,

    /// UDP payload size in bytes (like an RTP packet: 12 B header + media).
    #[arg(long)]
    pub size: Option<u16>,

    /// Target bitrate (UDP payload), e.g. 2M, 512k. Sets pps from --size.
    #[arg(long, value_parser = parse_bitrate, conflicts_with = "pps")]
    pub bitrate: Option<u64>,

    /// Test length, e.g. 30s, 10m, 72h, 3d. 0 = until Ctrl+C.
    #[arg(short = 't', long, default_value = "0", value_parser = parse_duration)]
    pub duration: Duration,

    /// DSCP value for the data packets (46 = EF, as for voice).
    #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(u8).range(0..64))]
    pub dscp: u8,

    /// Reverse: the server sends, this client receives and measures.
    #[arg(short = 'R', long)]
    pub reverse: bool,

    /// Testing aid: skip sending every Nth packet (simulated loss).
    #[arg(long, hide = true, default_value_t = 0)]
    pub inject_drop: u64,

    /// Testing aid: send every Nth packet twice.
    #[arg(long, hide = true, default_value_t = 0)]
    pub inject_dup: u64,

    /// Testing aid: swap every Nth packet with the one after it.
    #[arg(long, hide = true, default_value_t = 0)]
    pub inject_swap: u64,
}

impl ClientArgs {
    /// Resolve profile + overrides into (pps, size).
    pub fn rate(&self) -> Result<(u32, u16), String> {
        let (mut pps, mut size) = self.profile.rate();
        if let Some(s) = self.size {
            size = s;
        }
        if let Some(p) = self.pps {
            pps = p;
        }
        if let Some(bps) = self.bitrate {
            pps = ((bps as f64 / 8.0 / size as f64).round() as u32).max(1);
        }
        if (size as usize) < DATA_MIN_LEN || size as usize > MAX_PAYLOAD {
            return Err(format!("--size must be {DATA_MIN_LEN}..={MAX_PAYLOAD} bytes"));
        }
        if pps == 0 || pps > 1_000_000 {
            return Err("--pps must be 1..=1000000".into());
        }
        Ok((pps, size))
    }
}

/// "500ms", "10", "10s", "5m", "72h", "3d".
pub fn parse_duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit() && c != '.').unwrap_or(s.len());
    let (num, unit) = s.split_at(split);
    let n: f64 = num.parse().map_err(|_| format!("bad duration '{s}'"))?;
    let secs = match unit.trim() {
        "ms" => n / 1000.0,
        "" | "s" => n,
        "m" => n * 60.0,
        "h" => n * 3600.0,
        "d" => n * 86400.0,
        u => return Err(format!("unknown unit '{u}' (use ms, s, m, h, d)")),
    };
    Ok(Duration::from_secs_f64(secs))
}

/// "2M", "512k", "64000".
pub fn parse_bitrate(s: &str) -> Result<u64, String> {
    let s = s.trim();
    let (num, mult) = match s.chars().last() {
        Some('k' | 'K') => (&s[..s.len() - 1], 1e3),
        Some('m' | 'M') => (&s[..s.len() - 1], 1e6),
        Some('g' | 'G') => (&s[..s.len() - 1], 1e9),
        _ => (s, 1.0),
    };
    let n: f64 = num.parse().map_err(|_| format!("bad bitrate '{s}'"))?;
    Ok((n * mult) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(parse_duration("72h").unwrap(), Duration::from_secs(72 * 3600));
        assert_eq!(parse_duration("3d").unwrap(), Duration::from_secs(3 * 86400));
        assert_eq!(parse_duration("0").unwrap(), Duration::ZERO);
        assert!(parse_duration("5y").is_err());
    }

    #[test]
    fn bitrates() {
        assert_eq!(parse_bitrate("2M").unwrap(), 2_000_000);
        assert_eq!(parse_bitrate("512k").unwrap(), 512_000);
    }

    #[test]
    fn credit_in_version() {
        assert!(VERSION_LINE.contains(CREDIT));
    }
}
