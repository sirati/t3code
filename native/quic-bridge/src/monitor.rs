//! QUIC path-loss telemetry feeder and proactive connection-migration helpers.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use socket2::{Domain, Protocol, Socket, Type};

use crate::socket::{AdaptiveRedundancySocket, RedundancyConfig};

pub const DEFAULT_LOSS_FEEDER_INTERVAL: Duration = Duration::from_millis(250);

/// Sample `conn.stats().path` every 250 ms and feed QUIC loss deltas and SRTT
/// into `socket`'s lock-free Telemetry Actor so redundancy adapts even on asymmetric paths.
pub fn spawn_quinn_loss_feeder(
    conn: quinn::Connection,
    socket: Arc<AdaptiveRedundancySocket>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(DEFAULT_LOSS_FEEDER_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        let initial = conn.stats().path;
        let mut prev_sent = initial.sent_packets;
        let mut prev_lost = initial.lost_packets;

        loop {
            tokio::select! {
                _ = conn.closed() => break,
                _ = ticker.tick() => {
                    if conn.close_reason().is_some() {
                        break;
                    }
                    let path = conn.stats().path;
                    let delta_sent = path.sent_packets.saturating_sub(prev_sent);
                    let delta_lost = path.lost_packets.saturating_sub(prev_lost);
                    prev_sent = path.sent_packets;
                    prev_lost = path.lost_packets;

                    let srtt_ms = path.rtt.as_secs_f64() * 1000.0;
                    if delta_sent > 0 || delta_lost > 0 {
                        let denom = delta_sent.max(delta_lost).max(1);
                        let loss_rate = (delta_lost as f64 / denom as f64).clamp(0.0, 1.0);
                        socket.feed_quic_path_sample(Some(conn.remote_address()), loss_rate, srtt_ms);
                    } else if srtt_ms > 0.0 {
                        socket.feed_quic_srtt(srtt_ms);
                    }
                }
            }
        }
    })
}

pub fn bind_migration_udp_socket(new_local_addr: SocketAddr) -> io::Result<std::net::UdpSocket> {
    let sock = Socket::new(
        Domain::for_address(new_local_addr),
        Type::DGRAM,
        Some(Protocol::UDP),
    )?;
    if new_local_addr.is_ipv6() {
        let _ = sock.set_only_v6(false);
    }
    sock.bind(&new_local_addr.into())?;
    let _ = sock.set_recv_buffer_size(2 * 1024 * 1024);
    let _ = sock.set_send_buffer_size(2 * 1024 * 1024);
    sock.set_nonblocking(true)?;
    Ok(sock.into())
}

/// Migrate a [`quinn::Endpoint`] onto a fresh UDP socket while preserving redundancy state.
pub fn migrate_adaptive_endpoint(
    endpoint: &quinn::Endpoint,
    new_local_addr: SocketAddr,
    previous: &AdaptiveRedundancySocket,
) -> io::Result<Arc<AdaptiveRedundancySocket>> {
    let cfg: RedundancyConfig = previous.config();
    let std_sock = bind_migration_udp_socket(new_local_addr)?;
    let new_socket = AdaptiveRedundancySocket::new(std_sock, cfg)?;
    endpoint.rebind_abstract(Arc::clone(&new_socket) as Arc<dyn quinn::AsyncUdpSocket>)?;
    Ok(new_socket)
}
