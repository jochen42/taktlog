//! Ports for nodes that start later, or again after a stop.

use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicU32, Ordering};

/// The system takes the port of a connection to a server from a range above these (Linux: from
/// 32768, macOS: from 49152). With a port from that range, a connection of a different test can
/// take it before the node listens.
/// The agents of `machines` use the ones from 21000 to 28000.
const FIRST: u32 = 10_000;
const COUNT: u32 = 11_000;

static NEXT: AtomicU32 = AtomicU32::new(0);

/// Addresses of this computer that nobody uses. This process gets each of them one time.
pub fn free_addresses(count: usize) -> Vec<SocketAddr> {
    // Different processes start at different positions.
    let start = std::process::id().wrapping_mul(211);
    let next = || {
        let port = FIRST + start.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed)) % COUNT;
        SocketAddr::from(([127, 0, 0, 1], u16::try_from(port).unwrap()))
    };
    let free = std::iter::repeat_with(next)
        .take(COUNT as usize)
        .filter(|address| TcpListener::bind(address).is_ok());
    let addresses: Vec<_> = free.take(count).collect();
    assert_eq!(addresses.len(), count, "too few free ports");
    addresses
}
