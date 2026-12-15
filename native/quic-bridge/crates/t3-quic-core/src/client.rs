//! In-process QUIC flaky-link client tunnel manager shared across Desktop (Node-API)
//! and Mobile (Android JNI / iOS C-FFI).
//!
//! Features:
//! - Single shared Tokio runtime, zero child processes.
//! - Direct QUIC dialing with pinned SHA-256 fingerprint and TLS 1.3 0-RTT resumption.
//! - Automatic OS-level route handover detection (Wi-Fi <-> 5G / hotspot / Tailscale transitions)
//!   and QUIC path-stall watchdog that proactively migrates or 0-RTT reconnects.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, lookup_host};
use tokio::sync::{mpsc, oneshot, watch};

use crate::monitor::{migrate_adaptive_endpoint, probe_route_local_ip, spawn_quinn_loss_feeder};
use crate::redundancy::{FlakyMetrics, RedundancyMode};
use crate::server::bridge_quic_and_tcp;
use crate::socket::{AdaptiveRedundancySocket, RedundancyConfig};
use crate::tls::decode_fingerprint_hex;
use crate::transport::{DEFAULT_ALPN, build_client_config, build_endpoint_config};

const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 3_500;
const HANDOVER_POLL_INTERVAL: Duration = Duration::from_millis(750);
const STALL_CONSECUTIVE_LOSS_TICKS: u32 = 3;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TunnelEnsureRequest {
    pub remote_host: String,
    pub quic_port: u16,
    pub fingerprint_sha256: String,
    pub alpn: Option<String>,
    pub redundancy_mode: Option<RedundancyMode>,
    pub connect_timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TunnelEnsureResult {
    pub local_http_base_url: String,
    pub local_ws_base_url: String,
    pub remote_addr: String,
    pub rtt_ms: f64,
    pub redundancy_factor: u8,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TunnelStatusSnapshot {
    pub key: String,
    pub remote_host: String,
    pub quic_port: u16,
    pub local_http_base_url: String,
    pub remote_addr: String,
    pub connected: bool,
    pub rtt_ms: f64,
    pub raw_loss_rate: f64,
    pub quic_loss_rate: f64,
    pub redundancy_factor: u8,
    pub packets_sent: u64,
    pub duplicates_sent: u64,
    pub duplicates_dropped_rx: u64,
    pub reconnects: u64,
    pub migrations: u64,
}

enum TunnelActorMsg {
    GetConnection(oneshot::Sender<Result<quinn::Connection, String>>),
    Migrate,
    SetRedundancy(RedundancyMode),
    Shutdown,
}

struct ManagedTunnel {
    result: TunnelEnsureResult,
    actor_tx: mpsc::Sender<TunnelActorMsg>,
    status_rx: watch::Receiver<TunnelStatusSnapshot>,
}

enum ManagerMsg {
    Ensure {
        req: TunnelEnsureRequest,
        reply: oneshot::Sender<Result<TunnelEnsureResult, String>>,
    },
    GetStatuses {
        reply: oneshot::Sender<Vec<TunnelStatusSnapshot>>,
    },
    MigrateAll,
    SetRedundancyMode(RedundancyMode),
    CloseAll,
}

/// Thread-safe, lock-free handle to the in-process QUIC client tunnel manager.
#[derive(Clone)]
pub struct QuicClientManager {
    tx: mpsc::Sender<ManagerMsg>,
}

impl QuicClientManager {
    /// Spawn the manager actor on the given Tokio runtime handle.
    pub fn spawn(handle: &tokio::runtime::Handle) -> Self {
        let (tx, rx) = mpsc::channel(128);
        handle.spawn(run_manager_actor(rx));
        Self { tx }
    }

    pub async fn ensure_tunnel(
        &self,
        req: TunnelEnsureRequest,
    ) -> Result<TunnelEnsureResult, String> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(ManagerMsg::Ensure {
                req,
                reply: reply_tx,
            })
            .await
            .map_err(|_| "QUIC manager closed".to_string())?;
        reply_rx
            .await
            .map_err(|_| "QUIC manager dropped reply".to_string())?
    }

    pub async fn get_statuses(&self) -> Vec<TunnelStatusSnapshot> {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(ManagerMsg::GetStatuses { reply: reply_tx })
            .await
            .is_err()
        {
            return Vec::new();
        }
        reply_rx.await.unwrap_or_default()
    }

    pub fn migrate_all(&self) {
        let _ = self.tx.try_send(ManagerMsg::MigrateAll);
    }

    pub fn set_redundancy_mode(&self, mode: RedundancyMode) {
        let _ = self.tx.try_send(ManagerMsg::SetRedundancyMode(mode));
    }

    pub fn close_all(&self) {
        let _ = self.tx.try_send(ManagerMsg::CloseAll);
    }
}

fn tunnel_key(req: &TunnelEnsureRequest) -> String {
    format!(
        "{}:{}:{}",
        req.remote_host.trim().to_ascii_lowercase(),
        req.quic_port,
        req.fingerprint_sha256.trim().to_ascii_lowercase()
    )
}

fn format_remote_target(host: &str, port: u16) -> String {
    let trimmed = host.trim();
    if trimmed.contains(':') && !trimmed.starts_with('[') {
        format!("[{trimmed}]:{port}")
    } else {
        format!("{trimmed}:{port}")
    }
}

async fn resolve_remote_addr(remote: &str) -> Result<SocketAddr, String> {
    if let Ok(addr) = remote.parse::<SocketAddr>() {
        return Ok(addr);
    }
    let addrs: Vec<SocketAddr> = lookup_host(remote)
        .await
        .map_err(|e| format!("failed to resolve remote '{remote}': {e}"))?
        .collect();
    if addrs.is_empty() {
        return Err(format!("DNS lookup for '{remote}' returned no addresses"));
    }
    if let Some(v4) = addrs.iter().find(|a| a.is_ipv4()) {
        Ok(*v4)
    } else {
        Ok(addrs[0])
    }
}

fn unspecified_for(remote: SocketAddr) -> SocketAddr {
    match remote {
        SocketAddr::V4(_) => SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
        SocketAddr::V6(_) => SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 0, 0, 0)),
    }
}

async fn dial_quic_connection(
    endpoint: &quinn::Endpoint,
    remote_addr: SocketAddr,
    timeout: Duration,
) -> Result<quinn::Connection, String> {
    let connecting = endpoint
        .connect(remote_addr, "t3-quic.local")
        .map_err(|e| format!("QUIC connect setup error: {e}"))?;
    match connecting.into_0rtt() {
        Ok((conn, _zero_rtt_accepted)) => Ok(conn),
        Err(connecting) => tokio::time::timeout(timeout, connecting)
            .await
            .map_err(|_| {
                format!(
                    "QUIC handshake to {remote_addr} timed out after {}ms",
                    timeout.as_millis()
                )
            })?
            .map_err(|e| format!("QUIC handshake to {remote_addr} failed: {e}")),
    }
}

async fn spawn_tunnel(
    req: TunnelEnsureRequest,
    key: String,
    default_mode: RedundancyMode,
) -> Result<ManagedTunnel, String> {
    let expected_fp = decode_fingerprint_hex(&req.fingerprint_sha256)?;
    let alpn = req
        .alpn
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_ALPN.to_string());
    let mode = req.redundancy_mode.unwrap_or(default_mode);
    let connect_timeout = Duration::from_millis(
        req.connect_timeout_ms
            .unwrap_or(DEFAULT_CONNECT_TIMEOUT_MS)
            .max(500),
    );
    let remote_target = format_remote_target(&req.remote_host, req.quic_port);
    let remote_addr = resolve_remote_addr(&remote_target).await?;

    let client_cfg = build_client_config(expected_fp, &alpn)?;
    let bind_udp = unspecified_for(remote_addr);
    let initial_socket = AdaptiveRedundancySocket::bind(bind_udp, RedundancyConfig::client(mode))
        .map_err(|e| format!("failed to bind client UDP socket: {e}"))?;

    let runtime =
        quinn::default_runtime().ok_or_else(|| "no async runtime available".to_string())?;
    let mut endpoint = quinn::Endpoint::new_with_abstract_socket(
        build_endpoint_config(),
        None,
        Arc::clone(&initial_socket) as Arc<dyn quinn::AsyncUdpSocket>,
        runtime,
    )
    .map_err(|e| format!("failed to create QUIC client endpoint: {e}"))?;
    endpoint.set_default_client_config(client_cfg);

    let initial_conn = dial_quic_connection(&endpoint, remote_addr, connect_timeout).await?;
    let initial_rtt_ms = initial_conn.rtt().as_secs_f64() * 1000.0;
    let initial_factor = initial_socket.redundancy_factor();

    let tcp_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| format!("failed to bind local loopback TCP listener: {e}"))?;
    let bound_tcp = tcp_listener
        .local_addr()
        .map_err(|e| format!("failed to query local loopback TCP addr: {e}"))?;

    let local_http_base_url = format!("http://127.0.0.1:{}", bound_tcp.port());
    let local_ws_base_url = format!("ws://127.0.0.1:{}", bound_tcp.port());

    let result = TunnelEnsureResult {
        local_http_base_url: local_http_base_url.clone(),
        local_ws_base_url,
        remote_addr: remote_addr.to_string(),
        rtt_ms: initial_rtt_ms,
        redundancy_factor: initial_factor,
    };

    let initial_status = TunnelStatusSnapshot {
        key: key.clone(),
        remote_host: req.remote_host.clone(),
        quic_port: req.quic_port,
        local_http_base_url: local_http_base_url.clone(),
        remote_addr: remote_addr.to_string(),
        connected: true,
        rtt_ms: initial_rtt_ms,
        raw_loss_rate: 0.0,
        quic_loss_rate: 0.0,
        redundancy_factor: initial_factor,
        packets_sent: 0,
        duplicates_sent: 0,
        duplicates_dropped_rx: 0,
        reconnects: 0,
        migrations: 0,
    };

    let (status_tx, status_rx) = watch::channel(initial_status);
    let (actor_tx, mut actor_rx) = mpsc::channel::<TunnelActorMsg>(256);

    // Local TCP accept loop dispatching streams onto the multiplexed QUIC connection.
    let accept_actor_tx = actor_tx.clone();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _peer)) = tcp_listener.accept().await else {
                break;
            };
            let tx = accept_actor_tx.clone();
            tokio::spawn(async move {
                let (reply_tx, reply_rx) = oneshot::channel();
                if tx.send(TunnelActorMsg::GetConnection(reply_tx)).await.is_err() {
                    return;
                }
                let Ok(Ok(conn)) = reply_rx.await else {
                    return;
                };
                if let Ok((send, recv)) = conn.open_bi().await {
                    bridge_quic_and_tcp(send, recv, tcp).await;
                }
            });
        }
    });

    // Single-owner per-tunnel actor handling 0-RTT reconnect, OS route handover detection,
    // path-stall watchdog, tx_seq-preserving migration, and live status publishing.
    tokio::spawn(async move {
        let mut current_socket = initial_socket;
        let mut current_conn = initial_conn;
        let mut current_remote = remote_addr;
        let mut last_route_ip: Option<IpAddr> = probe_route_local_ip(current_remote);
        let mut feeder_handle =
            spawn_quinn_loss_feeder(current_conn.clone(), Arc::clone(&current_socket));

        let reconnects = AtomicU64::new(0);
        let migrations = AtomicU64::new(0);

        let initial_stats = current_conn.stats();
        let mut prev_rx_datagrams = initial_stats.udp_rx.datagrams;
        let mut prev_lost_packets = initial_stats.path.lost_packets;
        let mut stall_ticks: u32 = 0;

        let mut handover_ticker = tokio::time::interval(HANDOVER_POLL_INTERVAL);
        handover_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        let do_migrate = |ep: &quinn::Endpoint,
                          remote: SocketAddr,
                          sock: &mut Arc<AdaptiveRedundancySocket>,
                          conn: &quinn::Connection,
                          feeder: &mut tokio::task::JoinHandle<()>,
                          mig_counter: &AtomicU64| {
            let bind_addr = unspecified_for(remote);
            if let Ok(new_sock) = migrate_adaptive_endpoint(ep, bind_addr, sock) {
                feeder.abort();
                *sock = new_sock;
                *feeder = spawn_quinn_loss_feeder(conn.clone(), Arc::clone(sock));
                mig_counter.fetch_add(1, Ordering::Relaxed);
            }
        };

        loop {
            tokio::select! {
                _ = handover_ticker.tick() => {
                    // 1. Detect OS route / local interface IP change (Wi-Fi <-> 5G / Tailscale shift).
                    let probed_ip = probe_route_local_ip(current_remote);
                    let route_changed = probed_ip.is_some()
                        && last_route_ip.is_some()
                        && probed_ip != last_route_ip;
                    if probed_ip.is_some() {
                        last_route_ip = probed_ip;
                    }

                    // 2. Detect active path stall (packets lost with zero inbound datagrams).
                    let stats = current_conn.stats();
                    let rx_progressed = stats.udp_rx.datagrams > prev_rx_datagrams;
                    let lost_increased = stats.path.lost_packets > prev_lost_packets;
                    prev_rx_datagrams = stats.udp_rx.datagrams;
                    prev_lost_packets = stats.path.lost_packets;

                    if rx_progressed {
                        stall_ticks = 0;
                    } else if lost_increased {
                        stall_ticks = stall_ticks.saturating_add(1);
                    }

                    let path_stalled = stall_ticks >= STALL_CONSECUTIVE_LOSS_TICKS;

                    if current_conn.close_reason().is_none() && (route_changed || path_stalled) {
                        stall_ticks = 0;
                        do_migrate(
                            &endpoint,
                            current_remote,
                            &mut current_socket,
                            &current_conn,
                            &mut feeder_handle,
                            &migrations,
                        );
                    }

                    // 3. Publish fresh metrics snapshot.
                    let connected = current_conn.close_reason().is_none();
                    let m: FlakyMetrics = current_socket.metrics();
                    let rtt_ms = if m.srtt_ms > 0.0 {
                        m.srtt_ms
                    } else {
                        current_conn.rtt().as_secs_f64() * 1000.0
                    };
                    let _ = status_tx.send(TunnelStatusSnapshot {
                        key: key.clone(),
                        remote_host: req.remote_host.clone(),
                        quic_port: req.quic_port,
                        local_http_base_url: local_http_base_url.clone(),
                        remote_addr: current_remote.to_string(),
                        connected,
                        rtt_ms,
                        raw_loss_rate: m.raw_loss_rate,
                        quic_loss_rate: m.quic_loss_rate,
                        redundancy_factor: m.redundancy_factor,
                        packets_sent: m.packets_sent,
                        duplicates_sent: m.duplicates_sent,
                        duplicates_dropped_rx: m.duplicates_dropped_rx,
                        reconnects: reconnects.load(Ordering::Relaxed),
                        migrations: migrations.load(Ordering::Relaxed),
                    });
                }
                maybe_msg = actor_rx.recv() => {
                    let Some(msg) = maybe_msg else {
                        break;
                    };
                    match msg {
                        TunnelActorMsg::GetConnection(reply) => {
                            if current_conn.close_reason().is_none() {
                                let _ = reply.send(Ok(current_conn.clone()));
                            } else {
                                if let Ok(resolved) = resolve_remote_addr(&remote_target).await {
                                    current_remote = resolved;
                                }
                                // Rebind fresh UDP socket on reconnect to avoid stale NAT/interface state.
                                do_migrate(
                                    &endpoint,
                                    current_remote,
                                    &mut current_socket,
                                    &current_conn,
                                    &mut feeder_handle,
                                    &migrations,
                                );
                                match dial_quic_connection(&endpoint, current_remote, connect_timeout).await {
                                    Ok(new_conn) => {
                                        feeder_handle.abort();
                                        current_conn = new_conn;
                                        feeder_handle = spawn_quinn_loss_feeder(
                                            current_conn.clone(),
                                            Arc::clone(&current_socket),
                                        );
                                        let st = current_conn.stats();
                                        prev_rx_datagrams = st.udp_rx.datagrams;
                                        prev_lost_packets = st.path.lost_packets;
                                        stall_ticks = 0;
                                        reconnects.fetch_add(1, Ordering::Relaxed);
                                        let _ = reply.send(Ok(current_conn.clone()));
                                    }
                                    Err(err) => {
                                        let _ = reply.send(Err(err));
                                    }
                                }
                            }
                        }
                        TunnelActorMsg::Migrate => {
                            stall_ticks = 0;
                            last_route_ip = probe_route_local_ip(current_remote);
                            do_migrate(
                                &endpoint,
                                current_remote,
                                &mut current_socket,
                                &current_conn,
                                &mut feeder_handle,
                                &migrations,
                            );
                        }
                        TunnelActorMsg::SetRedundancy(new_mode) => {
                            current_socket.set_mode(new_mode);
                        }
                        TunnelActorMsg::Shutdown => {
                            break;
                        }
                    }
                }
            }
        }

        feeder_handle.abort();
        endpoint.close(0u32.into(), b"shutdown");
    });

    Ok(ManagedTunnel {
        result,
        actor_tx,
        status_rx,
    })
}

async fn run_manager_actor(mut rx: mpsc::Receiver<ManagerMsg>) {
    let mut tunnels: HashMap<String, ManagedTunnel> = HashMap::new();
    let mut default_mode = RedundancyMode::Auto;

    while let Some(msg) = rx.recv().await {
        match msg {
            ManagerMsg::Ensure { req, reply } => {
                let key = tunnel_key(&req);
                if let Some(existing) = tunnels.get(&key) {
                    if !existing.actor_tx.is_closed() {
                        let _ = reply.send(Ok(existing.result.clone()));
                        continue;
                    }
                    tunnels.remove(&key);
                }
                match spawn_tunnel(req, key.clone(), default_mode).await {
                    Ok(managed) => {
                        let res = managed.result.clone();
                        tunnels.insert(key, managed);
                        let _ = reply.send(Ok(res));
                    }
                    Err(err) => {
                        let _ = reply.send(Err(err));
                    }
                }
            }
            ManagerMsg::GetStatuses { reply } => {
                let snapshots = tunnels
                    .values()
                    .map(|t| t.status_rx.borrow().clone())
                    .collect();
                let _ = reply.send(snapshots);
            }
            ManagerMsg::MigrateAll => {
                for t in tunnels.values() {
                    let _ = t.actor_tx.try_send(TunnelActorMsg::Migrate);
                }
            }
            ManagerMsg::SetRedundancyMode(mode) => {
                default_mode = mode;
                for t in tunnels.values() {
                    let _ = t.actor_tx.try_send(TunnelActorMsg::SetRedundancy(mode));
                }
            }
            ManagerMsg::CloseAll => {
                for (_, t) in tunnels.drain() {
                    let _ = t.actor_tx.try_send(TunnelActorMsg::Shutdown);
                }
            }
        }
    }

    for (_, t) in tunnels.drain() {
        let _ = t.actor_tx.try_send(TunnelActorMsg::Shutdown);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::start_quic_server;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn in_process_manager_pinning_handover_and_upstream_swap() {
        let temp_dir = std::env::temp_dir().join(format!(
            "t3-quic-core-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));

        // Upstream 1 responds with "v1:" prefix, Upstream 2 simulates an updated T3 server with "v2:" prefix.
        let upstream1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr1 = upstream1.local_addr().unwrap();
        let t1 = tokio::spawn(async move {
            while let Ok((mut s, _)) = upstream1.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 256];
                    if let Ok(n) = s.read(&mut buf).await
                        && n > 0
                    {
                        let mut out = b"v1:".to_vec();
                        out.extend_from_slice(&buf[..n]);
                        let _ = s.write_all(&out).await;
                    }
                });
            }
        });

        let upstream2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr2 = upstream2.local_addr().unwrap();
        let t2 = tokio::spawn(async move {
            while let Ok((mut s, _)) = upstream2.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 256];
                    if let Ok(n) = s.read(&mut buf).await
                        && n > 0
                    {
                        let mut out = b"v2:".to_vec();
                        out.extend_from_slice(&buf[..n]);
                        let _ = s.write_all(&out).await;
                    }
                });
            }
        });

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            addr1,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Auto,
        )
        .expect("start server");

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());

        // 1. Wrong fingerprint must fail.
        let bad_fp = "0".repeat(64);
        assert!(
            mgr.ensure_tunnel(TunnelEnsureRequest {
                remote_host: "127.0.0.1".into(),
                quic_port: server.ready.port,
                fingerprint_sha256: bad_fp,
                alpn: None,
                redundancy_mode: Some(RedundancyMode::Fixed2),
                connect_timeout_ms: Some(1_500),
            })
            .await
            .is_err()
        );

        // 2. Pinned fingerprint connects in-process and forwards TCP -> QUIC -> Upstream 1.
        let res = mgr
            .ensure_tunnel(TunnelEnsureRequest {
                remote_host: "127.0.0.1".into(),
                quic_port: server.ready.port,
                fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
                alpn: None,
                redundancy_mode: Some(RedundancyMode::Fixed2),
                connect_timeout_ms: Some(2_000),
            })
            .await
            .expect("ensure tunnel");

        let local_port: u16 = res
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();

        let mut c1 = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
            .await
            .unwrap();
        c1.write_all(b"hello").await.unwrap();
        let mut resp = [0u8; 64];
        let n = c1.read(&mut resp).await.unwrap();
        assert_eq!(&resp[..n], b"v1:hello");

        // 3. Trigger client handover migration (preserves tx_seq!) AND hot-swap server upstream
        //    to simulate a T3 server update handover without dropping the QUIC tunnel.
        mgr.migrate_all();
        server.set_upstream(addr2);
        tokio::time::sleep(Duration::from_millis(150)).await;

        let mut c2 = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
            .await
            .unwrap();
        c2.write_all(b"after-handover").await.unwrap();
        let n2 = c2.read(&mut resp).await.unwrap();
        assert_eq!(&resp[..n2], b"v2:after-handover");

        mgr.close_all();
        server.shutdown();
        t1.abort();
        t2.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }
}
