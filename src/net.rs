//! Socket setup shared by client and server.

use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::time::Duration;

use socket2::{Domain, Protocol, Socket, Type};

pub const RECV_TIMEOUT: Duration = Duration::from_millis(100);

/// Create a UDP socket bound to `bind`, with large buffers (so we measure
/// the network, not our own queue), DSCP marking and a short read timeout.
pub fn udp_socket(bind: SocketAddr, dscp: u8) -> io::Result<UdpSocket> {
    let sock = Socket::new(Domain::for_address(bind), Type::DGRAM, Some(Protocol::UDP))?;
    if bind.is_ipv6() {
        // Accept IPv4 too on "::" where the OS allows it.
        let _ = sock.set_only_v6(false);
    }
    // Best effort: the OS may cap these (Linux: net.core.rmem_max).
    let _ = sock.set_recv_buffer_size(8 << 20);
    let _ = sock.set_send_buffer_size(4 << 20);
    if dscp != 0 {
        set_dscp(socket2::SockRef::from(&sock), bind.is_ipv6(), dscp);
    }
    sock.bind(&bind.into())?;
    sock.set_read_timeout(Some(RECV_TIMEOUT))?;
    #[cfg(windows)]
    disable_udp_connreset(&sock);
    Ok(sock.into())
}

/// Set DSCP on an existing socket (the server, for a reverse session).
pub fn apply_dscp(sock: &UdpSocket, dscp: u8) {
    let v6 = sock.local_addr().map(|a| a.is_ipv6()).unwrap_or(false);
    set_dscp(socket2::SockRef::from(sock), v6, dscp);
}

fn set_dscp(sock: socket2::SockRef<'_>, v6: bool, dscp: u8) {
    let tos = (dscp as u32) << 2;
    #[cfg(not(windows))]
    let res = if v6 { sock.set_tclass_v6(tos) } else { sock.set_tos_v4(tos) };
    #[cfg(windows)]
    let res = if v6 {
        Err(io::Error::new(io::ErrorKind::Unsupported, "IPv6 traffic class not supported on Windows"))
    } else {
        sock.set_tos_v4(tos)
    };
    if let Err(e) = res {
        eprintln!("warning: could not set DSCP {dscp}: {e}");
    }
    #[cfg(windows)]
    eprintln!(
        "warning: Windows usually ignores DSCP set by applications. Verify the marking \
         with a capture, or set it with a QoS policy (gpedit / New-NetQosPolicy)."
    );
}

/// Windows reports an ICMP "port unreachable" (e.g. the peer restarted) as a
/// WSAECONNRESET error on the *next* recv on a UDP socket. Turn that off so a
/// peer restart can't take us down.
#[cfg(windows)]
fn disable_udp_connreset(sock: &Socket) {
    use std::os::windows::io::AsRawSocket;
    use windows_sys::Win32::Networking::WinSock::{SIO_UDP_CONNRESET, SOCKET, WSAIoctl};
    let off: u32 = 0;
    let mut returned: u32 = 0;
    // SAFETY: valid socket handle, in-buffer is a 4-byte BOOL, no overlapped I/O.
    let rc = unsafe {
        WSAIoctl(
            sock.as_raw_socket() as SOCKET,
            SIO_UDP_CONNRESET,
            &off as *const u32 as *const _,
            4,
            std::ptr::null_mut(),
            0,
            &mut returned,
            std::ptr::null_mut(),
            None,
        )
    };
    if rc != 0 {
        eprintln!("warning: could not disable SIO_UDP_CONNRESET: {}", io::Error::last_os_error());
    }
}

/// Errors on a UDP socket that just mean "nothing to read right now" or are
/// transient (ICMP unreachable reflected back, network briefly down). In a
/// multi-day run these must never be fatal.
pub fn is_transient(e: &io::Error) -> bool {
    use io::ErrorKind::*;
    matches!(
        e.kind(),
        WouldBlock | TimedOut | Interrupted | ConnectionRefused | ConnectionReset | NetworkUnreachable
            | HostUnreachable | NetworkDown | AddrNotAvailable
    )
}

pub fn is_timeout(e: &io::Error) -> bool {
    matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut)
}

/// Testing aid: drop a share of *all* received packets (control included)
/// before they are decoded, to prove the protocol survives loss.
pub struct RxDrop {
    pct: f64,
    rng: u64,
    pub data: u64,
    pub control: u64,
}

impl RxDrop {
    pub fn new(pct: f64) -> Self {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(1);
        Self { pct, rng: seed | 1, data: 0, control: 0 }
    }

    /// True if this packet should be thrown away.
    pub fn hit(&mut self, pkt: &[u8]) -> bool {
        if self.pct <= 0.0 {
            return false;
        }
        // xorshift64
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        if (self.rng >> 11) as f64 / (1u64 << 53) as f64 * 100.0 >= self.pct {
            return false;
        }
        if pkt.len() > 3 && pkt[3] == crate::packet::PacketType::Data as u8 {
            self.data += 1;
        } else {
            self.control += 1;
        }
        true
    }

    pub fn report(&self) -> Option<String> {
        (self.pct > 0.0).then(|| {
            format!("test aid: dropped {} DATA and {} control packets on receive", self.data, self.control)
        })
    }
}

pub fn dropped_err() -> io::Error {
    io::Error::new(io::ErrorKind::WouldBlock, "dropped by --inject-rx-drop")
}
