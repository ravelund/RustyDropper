//! Wire format. All integers are big-endian.
//!
//! Common header (24 bytes):
//!   magic u16 | version u8 | type u8 | session u32 | seq u64 | ts_ns u64
//!
//! `ts_ns` is nanoseconds on the *sender's* monotonic clock since its session
//! started, never wall-clock time, so an NTP step during a multi-day run can't
//! distort jitter. For control packets `seq` is a separate control counter.
//!
//! Every control message is idempotent and carries cumulative state, so a lost
//! packet never leaves the protocol in a wrong state: the next one has it all.

pub const MAGIC: u16 = 0x5244; // "RD"
pub const VERSION: u8 = 1;
pub const HEADER_LEN: usize = 24;
/// DATA = header + params hash. This is the smallest allowed `--size`.
pub const DATA_MIN_LEN: usize = HEADER_LEN + 4;
pub const MAX_PAYLOAD: usize = 65507;
pub const BURST_BUCKETS: usize = 7;
/// Upper bound (inclusive) of each burst-length bucket; the last is open.
pub const BURST_BUCKET_LIMITS: [u64; BURST_BUCKETS] = [1, 2, 5, 10, 50, 100, u64::MAX];
pub const BURST_BUCKET_LABELS: [&str; BURST_BUCKETS] =
    ["1", "2", "3-5", "6-10", "11-50", "51-100", "101+"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PacketType {
    Hello = 1,
    HelloAck = 2,
    Data = 3,
    Keepalive = 4,
    Report = 5,
    Bye = 6,
    ByeAck = 7,
}

impl PacketType {
    fn from_u8(v: u8) -> Option<Self> {
        Some(match v {
            1 => Self::Hello,
            2 => Self::HelloAck,
            3 => Self::Data,
            4 => Self::Keepalive,
            5 => Self::Report,
            6 => Self::Bye,
            7 => Self::ByeAck,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    pub ptype: PacketType,
    pub session: u32,
    pub seq: u64,
    pub ts_ns: u64,
}

/// Stream parameters, sent in HELLO and in every KEEPALIVE / BYE so the peer
/// can (re)create a session from any one of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Params {
    pub pps: u32,
    /// UDP payload size in bytes (comparable to an RTP packet's UDP payload).
    pub size: u16,
    pub dscp: u8,
    pub reverse: bool,
    /// 0 = run until stopped.
    pub duration_s: u64,
}

impl Params {
    const LEN: usize = 16;

    fn write(&self, w: &mut Vec<u8>) {
        w.extend_from_slice(&self.pps.to_be_bytes());
        w.extend_from_slice(&self.size.to_be_bytes());
        w.push(self.dscp);
        w.push(self.reverse as u8);
        w.extend_from_slice(&self.duration_s.to_be_bytes());
    }

    fn read(r: &mut Reader) -> Option<Self> {
        Some(Self {
            pps: r.u32()?,
            size: r.u16()?,
            dscp: r.u8()?,
            reverse: r.u8()? != 0,
            duration_s: r.u64()?,
        })
    }

    /// FNV-1a over the encoded params; carried in every DATA packet.
    pub fn hash(&self) -> u32 {
        let mut buf = Vec::with_capacity(Self::LEN);
        self.write(&mut buf);
        let mut h: u32 = 0x811c_9dc5;
        for b in buf {
            h ^= b as u32;
            h = h.wrapping_mul(0x0100_0193);
        }
        h
    }
}

/// Cumulative receiver statistics. Always totals since the session started,
/// never deltas, so a lost REPORT costs nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Snapshot {
    pub received: u64,
    pub bytes: u64,
    pub lost: u64,
    pub reordered: u64,
    pub duplicates: u64,
    /// Arrived too late to tell apart (older than the reorder window).
    pub late: u64,
    pub max_burst: u64,
    pub burst_hist: [u64; BURST_BUCKETS],
    pub jitter_ns: u64,
    pub outages: u64,
    pub outage_ms_total: u64,
    /// Highest sequence number + 1 seen so far (0 = nothing yet).
    pub next_seq: u64,
}

impl Snapshot {
    const FIELDS: usize = 11 + BURST_BUCKETS;

    fn write(&self, w: &mut Vec<u8>) {
        for v in [
            self.received,
            self.bytes,
            self.lost,
            self.reordered,
            self.duplicates,
            self.late,
            self.max_burst,
            self.jitter_ns,
            self.outages,
            self.outage_ms_total,
            self.next_seq,
        ] {
            w.extend_from_slice(&v.to_be_bytes());
        }
        for v in self.burst_hist {
            w.extend_from_slice(&v.to_be_bytes());
        }
    }

    fn read(r: &mut Reader) -> Option<Self> {
        let mut s = Self {
            received: r.u64()?,
            bytes: r.u64()?,
            lost: r.u64()?,
            reordered: r.u64()?,
            duplicates: r.u64()?,
            late: r.u64()?,
            max_burst: r.u64()?,
            jitter_ns: r.u64()?,
            outages: r.u64()?,
            outage_ms_total: r.u64()?,
            next_seq: r.u64()?,
            ..Default::default()
        };
        for b in s.burst_hist.iter_mut() {
            *b = r.u64()?;
        }
        Some(s)
    }
}

/// Sender-side status: who I am, how far I've sent, and (when I'm also a
/// receiver, as the client is in reverse mode) what I've received.
/// Used by KEEPALIVE and BYE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Status {
    pub params: Params,
    pub sent: u64,
    /// Highest DATA seq sent + 1 (0 = nothing sent).
    pub next_seq: u64,
    pub rx: Snapshot,
}

/// Answer to KEEPALIVE (REPORT) and BYE (BYE_ACK).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Report {
    /// `ts_ns` of the KEEPALIVE/BYE being answered, for RTT.
    pub echo_ts_ns: u64,
    pub sent: u64,
    pub next_seq: u64,
    pub rx: Snapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Body {
    Hello(Params),
    HelloAck(Params),
    Data { params_hash: u32, len: usize },
    Keepalive(Status),
    Report(Report),
    Bye(Status),
    ByeAck(Report),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Packet {
    pub header: Header,
    pub body: Body,
}

fn write_header(w: &mut Vec<u8>, ptype: PacketType, session: u32, seq: u64, ts_ns: u64) {
    w.extend_from_slice(&MAGIC.to_be_bytes());
    w.push(VERSION);
    w.push(ptype as u8);
    w.extend_from_slice(&session.to_be_bytes());
    w.extend_from_slice(&seq.to_be_bytes());
    w.extend_from_slice(&ts_ns.to_be_bytes());
}

/// Write a DATA packet of exactly `buf.len()` bytes into `buf` (padding is
/// left as whatever is already in the buffer; zero it once up front).
pub fn write_data(buf: &mut [u8], session: u32, seq: u64, ts_ns: u64, params_hash: u32) {
    debug_assert!(buf.len() >= DATA_MIN_LEN);
    buf[0..2].copy_from_slice(&MAGIC.to_be_bytes());
    buf[2] = VERSION;
    buf[3] = PacketType::Data as u8;
    buf[4..8].copy_from_slice(&session.to_be_bytes());
    buf[8..16].copy_from_slice(&seq.to_be_bytes());
    buf[16..24].copy_from_slice(&ts_ns.to_be_bytes());
    buf[24..28].copy_from_slice(&params_hash.to_be_bytes());
}

/// Encode a control packet.
pub fn encode(session: u32, seq: u64, ts_ns: u64, body: &Body) -> Vec<u8> {
    let mut w = Vec::with_capacity(HEADER_LEN + 256);
    let ptype = match body {
        Body::Hello(_) => PacketType::Hello,
        Body::HelloAck(_) => PacketType::HelloAck,
        Body::Data { .. } => panic!("use write_data for DATA"),
        Body::Keepalive(_) => PacketType::Keepalive,
        Body::Report(_) => PacketType::Report,
        Body::Bye(_) => PacketType::Bye,
        Body::ByeAck(_) => PacketType::ByeAck,
    };
    write_header(&mut w, ptype, session, seq, ts_ns);
    match body {
        Body::Hello(p) | Body::HelloAck(p) => p.write(&mut w),
        Body::Keepalive(s) | Body::Bye(s) => {
            s.params.write(&mut w);
            w.extend_from_slice(&s.sent.to_be_bytes());
            w.extend_from_slice(&s.next_seq.to_be_bytes());
            s.rx.write(&mut w);
        }
        Body::Report(r) | Body::ByeAck(r) => {
            w.extend_from_slice(&r.echo_ts_ns.to_be_bytes());
            w.extend_from_slice(&r.sent.to_be_bytes());
            w.extend_from_slice(&r.next_seq.to_be_bytes());
            r.rx.write(&mut w);
        }
        Body::Data { .. } => unreachable!(),
    }
    w
}

/// Decode any packet; `None` for anything foreign, truncated or from another
/// protocol version.
pub fn decode(buf: &[u8]) -> Option<Packet> {
    let mut r = Reader { buf, pos: 0 };
    if r.u16()? != MAGIC || r.u8()? != VERSION {
        return None;
    }
    let ptype = PacketType::from_u8(r.u8()?)?;
    let header = Header { ptype, session: r.u32()?, seq: r.u64()?, ts_ns: r.u64()? };
    let body = match ptype {
        PacketType::Hello => Body::Hello(Params::read(&mut r)?),
        PacketType::HelloAck => Body::HelloAck(Params::read(&mut r)?),
        PacketType::Data => Body::Data { params_hash: r.u32()?, len: buf.len() },
        PacketType::Keepalive | PacketType::Bye => {
            let s = Status {
                params: Params::read(&mut r)?,
                sent: r.u64()?,
                next_seq: r.u64()?,
                rx: Snapshot::read(&mut r)?,
            };
            if ptype == PacketType::Keepalive { Body::Keepalive(s) } else { Body::Bye(s) }
        }
        PacketType::Report | PacketType::ByeAck => {
            let rep = Report {
                echo_ts_ns: r.u64()?,
                sent: r.u64()?,
                next_seq: r.u64()?,
                rx: Snapshot::read(&mut r)?,
            };
            if ptype == PacketType::Report { Body::Report(rep) } else { Body::ByeAck(rep) }
        }
    };
    Some(Packet { header, body })
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let s = self.buf.get(self.pos..self.pos + N)?;
        self.pos += N;
        Some(s.try_into().unwrap())
    }
    fn u8(&mut self) -> Option<u8> {
        Some(self.take::<1>()?[0])
    }
    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_be_bytes(self.take()?))
    }
    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_be_bytes(self.take()?))
    }
    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_be_bytes(self.take()?))
    }
}

// Keep the compiler honest about the documented sizes.
const _: () = assert!(Params::LEN == 16);
const _: () = assert!(Snapshot::FIELDS == 18);

#[cfg(test)]
mod tests {
    use super::*;

    fn params() -> Params {
        Params { pps: 50, size: 172, dscp: 46, reverse: true, duration_s: 3600 }
    }

    #[test]
    fn data_roundtrip_min_size() {
        let mut buf = vec![0u8; DATA_MIN_LEN];
        write_data(&mut buf, 7, 42, 1_000, params().hash());
        let p = decode(&buf).unwrap();
        assert_eq!(p.header, Header { ptype: PacketType::Data, session: 7, seq: 42, ts_ns: 1_000 });
        assert_eq!(p.body, Body::Data { params_hash: params().hash(), len: DATA_MIN_LEN });
    }

    #[test]
    fn g729_fits() {
        assert!(DATA_MIN_LEN <= 32);
    }

    #[test]
    fn control_roundtrips() {
        let mut snap = Snapshot { received: 10, lost: 2, next_seq: 12, jitter_ns: 99, ..Default::default() };
        snap.burst_hist[3] = 5;
        let st = Status { params: params(), sent: 11, next_seq: 11, rx: snap };
        let rep = Report { echo_ts_ns: 5, sent: 1, next_seq: 2, rx: snap };
        for body in [
            Body::Hello(params()),
            Body::HelloAck(params()),
            Body::Keepalive(st),
            Body::Bye(st),
            Body::Report(rep),
            Body::ByeAck(rep),
        ] {
            let bytes = encode(1, 2, 3, &body);
            assert_eq!(decode(&bytes).unwrap().body, body);
        }
    }

    #[test]
    fn rejects_foreign_and_truncated() {
        assert!(decode(b"hello world, not ours at all!!!!").is_none());
        let bytes = encode(1, 2, 3, &Body::Hello(params()));
        assert!(decode(&bytes[..bytes.len() - 1]).is_none());
        let mut wrong_ver = bytes.clone();
        wrong_ver[2] = 99;
        assert!(decode(&wrong_ver).is_none());
    }

    #[test]
    fn hash_depends_on_params() {
        let mut p = params();
        let h = p.hash();
        p.pps = 51;
        assert_ne!(h, p.hash());
    }
}
