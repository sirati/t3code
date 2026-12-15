#![forbid(unsafe_code)]

mod monitor;
mod redundancy;
mod socket;
mod tls;
mod transport;

use std::io::{self, Write as _};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{TcpListener, TcpStream, lookup_host};
use tokio::sync::{mpsc, oneshot, watch};

use crate::monitor::{migrate_adaptive_endpoint, spawn_quinn_loss_feeder};
use crate::redundancy::{FlakyMetrics, RedundancyMode};
use crate::socket::{AdaptiveRedundancySocket, RedundancyConfig};
use crate::tls::{decode_fingerprint_hex, load_or_create_server_identity};
use crate::transport::{
    DEFAULT_ALPN, build_client_config, build_endpoint_config, build_server_config,
};

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum BridgeEvent {
    ServerReady {
        #[serde(rename = "listenAddr")]
        listen_addr: String,
        port: u16,
        #[serde(rename = "fingerprintSha256")]
        fingerprint_sha256: String,
        alpn: String,
        #[serde(rename = "adaptiveRedundancy")]
        adaptive_redundancy: bool,
    },
    ClientReady {
        #[serde(rename = "listenAddr")]
        listen_addr: String,
        port: u16,
        #[serde(rename = "remoteAddr")]
        remote_addr: String,
        #[serde(rename = "rttMs")]
        rtt_ms: f64,
        #[serde(rename = "redundancyFactor")]
        redundancy_factor: u8,
    },
    Metrics {
        connected: bool,
        #[serde(rename = "rttMs")]
        rtt_ms: f64,
        #[serde(rename = "rawLossRate")]
        raw_loss_rate: f64,
        #[serde(rename = "quicLossRate")]
        quic_loss_rate: f64,
        #[serde(rename = "redundancyFactor")]
        redundancy_factor: u8,
        #[serde(rename = "packetsSent")]
        packets_sent: u64,
        #[serde(rename = "duplicatesSent")]
        duplicates_sent: u64,
        #[serde(rename = "duplicatesDroppedRx")]
        duplicates_dropped_rx: u64,
        reconnects: u64,
        migrations: u64,
    },
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum ControlCommand {
    Migrate,
    SetRedundancy { mode: RedundancyMode },
    Shutdown,
}

fn emit_event(event: &BridgeEvent) {
    if let Ok(line) = serde_json::to_string(event) {
        let mut stdout = io::stdout().lock();
        let _ = writeln!(stdout, "{line}");
        let _ = stdout.flush();
    }
}

fn usage_and_exit() -> ! {
    eprintln!(
        "Usage:\n  t3-quic-bridge server --listen <addr:port> --upstream <addr:port> --cert-dir <dir> [--alpn <alpn>] [--redundancy auto|1|2|3|off]\n  t3-quic-bridge client --remote <host:port> --fingerprint <sha256> [--listen <127.0.0.1:0>] [--alpn <alpn>] [--connect-timeout-ms <ms>] [--redundancy auto|1|2|3|off]"
    );
    std::process::exit(2);
}

fn take_flag(args: &[String], name: &str) -> Option<String> {
    let mut i = 0;
    while i < args.len() {
        if args[i] == name {
            return args.get(i + 1).cloned();
        }
        if let Some(rest) = args[i].strip_prefix(&format!("{name}=")) {
            return Some(rest.to_string());
        }
        i += 1;
    }
    None
}

async fn bridge_quic_and_tcp(
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    mut tcp: TcpStream,
) {
    let _ = tcp.set_nodelay(true);
    let (mut tcp_r, mut tcp_w) = tcp.split();
    let up = async {
        let res = tokio::io::copy(&mut tcp_r, &mut send).await;
        let _ = send.finish();
        res
    };
    let down = async {
        let res = tokio::io::copy(&mut recv, &mut tcp_w).await;
        let _ = tokio::io::AsyncWriteExt::shutdown(&mut tcp_w).await;
        res
    };
    let _ = tokio::join!(up, down);
}

async fn spawn_shutdown_signal() -> watch::Receiver<bool> {
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        let ctrl_c = tokio::signal::ctrl_c();
        #[cfg(unix)]
        {
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            tokio::select! {
                _ = ctrl_c => {}
                _ = async {
                    if let Some(s) = sigterm.as_mut() {
                        s.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = ctrl_c.await;
        }
        let _ = tx.send(true);
    });
    rx
}

async fn run_server(args: &[String]) -> Result<(), String> {
    let listen_raw = take_flag(args, "--listen").unwrap_or_else(|| "0.0.0.0:3773".to_string());
    let upstream_raw = take_flag(args, "--upstream").unwrap_or_else(|| usage_and_exit());
    let cert_dir = PathBuf::from(take_flag(args, "--cert-dir").unwrap_or_else(|| usage_and_exit()));
    let alpn = take_flag(args, "--alpn").unwrap_or_else(|| DEFAULT_ALPN.to_string());
    let mode = take_flag(args, "--redundancy")
        .and_then(|s| RedundancyMode::parse(&s))
        .unwrap_or(RedundancyMode::Auto);

    let listen_addr: SocketAddr = listen_raw
        .parse()
        .map_err(|e| format!("invalid --listen address '{listen_raw}': {e}"))?;
    let upstream_addr: SocketAddr = upstream_raw
        .parse()
        .map_err(|e| format!("invalid --upstream address '{upstream_raw}': {e}"))?;

    let identity = load_or_create_server_identity(&cert_dir)
        .map_err(|e| format!("failed to initialize QUIC TLS identity: {e}"))?;
    let server_cfg = build_server_config(&identity, &alpn)?;

    let socket = AdaptiveRedundancySocket::bind(listen_addr, RedundancyConfig::server(mode))
        .map_err(|e| format!("failed to bind QUIC UDP socket on {listen_addr}: {e}"))?;
    let bound_addr = socket
        .local_addr()
        .map_err(|e| format!("failed to query bound UDP address: {e}"))?;

    let runtime = quinn::default_runtime().ok_or_else(|| "no async runtime available".to_string())?;
    let endpoint = quinn::Endpoint::new_with_abstract_socket(
        build_endpoint_config(),
        Some(server_cfg),
        Arc::clone(&socket) as Arc<dyn quinn::AsyncUdpSocket>,
        runtime,
    )
    .map_err(|e| format!("failed to create QUIC server endpoint: {e}"))?;

    emit_event(&BridgeEvent::ServerReady {
        listen_addr: bound_addr.to_string(),
        port: bound_addr.port(),
        fingerprint_sha256: identity.fingerprint_sha256.clone(),
        alpn,
        adaptive_redundancy: !matches!(mode, RedundancyMode::Off),
    });

    let mut shutdown_rx = spawn_shutdown_signal().await;

    // Watch stdin EOF so server shuts down cleanly if parent Node process exits.
    let (stdin_tx, mut stdin_rx) = mpsc::channel::<ControlCommand>(16);
    tokio::spawn(async move {
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        loop {
            match lines.next_line().await {
                Ok(Some(line)) => {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    if let Ok(cmd) = serde_json::from_str::<ControlCommand>(trimmed)
                        && stdin_tx.send(cmd).await.is_err()
                    {
                        break;
                    }
                }
                Ok(None) | Err(_) => {
                    let _ = stdin_tx.send(ControlCommand::Shutdown).await;
                    break;
                }
            }
        }
    });

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            maybe_cmd = stdin_rx.recv() => {
                match maybe_cmd {
                    Some(ControlCommand::SetRedundancy { mode }) => {
                        socket.set_mode(mode);
                    }
                    Some(ControlCommand::Shutdown) | None => break,
                    Some(ControlCommand::Migrate) => {}
                }
            }
            maybe_incoming = endpoint.accept() => {
                let Some(incoming) = maybe_incoming else {
                    break;
                };
                let sock_clone = Arc::clone(&socket);
                tokio::spawn(async move {
                    let connecting = match incoming.accept() {
                        Ok(c) => c,
                        Err(_) => return,
                    };
                    let conn = match connecting.into_0rtt() {
                        Ok((conn, _zero_rtt_accepted)) => conn,
                        Err(connecting) => match connecting.await {
                            Ok(c) => c,
                            Err(_) => return,
                        },
                    };
                    let _feeder = spawn_quinn_loss_feeder(conn.clone(), sock_clone);
                    loop {
                        match conn.accept_bi().await {
                            Ok((send, recv)) => {
                                tokio::spawn(async move {
                                    if let Ok(tcp) = TcpStream::connect(upstream_addr).await {
                                        bridge_quic_and_tcp(send, recv, tcp).await;
                                    }
                                });
                            }
                            Err(_) => break,
                        }
                    }
                });
            }
        }
    }

    endpoint.close(0u32.into(), b"shutdown");
    endpoint.wait_idle().await;
    Ok(())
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
    // Prefer IPv4 first when available (matches Tailscale 100.x.y.z & LAN IPv4), else IPv6.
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
            .map_err(|_| format!("QUIC handshake to {remote_addr} timed out after {}ms", timeout.as_millis()))?
            .map_err(|e| format!("QUIC handshake to {remote_addr} failed: {e}")),
    }
}

enum ConnManagerMsg {
    GetConnection(oneshot::Sender<Result<quinn::Connection, String>>),
    Migrate,
    SetRedundancy(RedundancyMode),
    Shutdown,
}

async fn run_client(args: &[String]) -> Result<(), String> {
    let remote_raw = take_flag(args, "--remote").unwrap_or_else(|| usage_and_exit());
    let fingerprint_raw = take_flag(args, "--fingerprint").unwrap_or_else(|| usage_and_exit());
    let listen_raw = take_flag(args, "--listen").unwrap_or_else(|| "127.0.0.1:0".to_string());
    let alpn = take_flag(args, "--alpn").unwrap_or_else(|| DEFAULT_ALPN.to_string());
    let connect_timeout_ms: u64 = take_flag(args, "--connect-timeout-ms")
        .and_then(|s| s.parse().ok())
        .unwrap_or(4_000);
    let mode = take_flag(args, "--redundancy")
        .and_then(|s| RedundancyMode::parse(&s))
        .unwrap_or(RedundancyMode::Auto);

    let expected_fp = decode_fingerprint_hex(&fingerprint_raw)?;
    let listen_addr: SocketAddr = listen_raw
        .parse()
        .map_err(|e| format!("invalid --listen address '{listen_raw}': {e}"))?;
    let remote_addr = resolve_remote_addr(&remote_raw).await?;

    let client_cfg = build_client_config(expected_fp, &alpn)?;
    let bind_udp = unspecified_for(remote_addr);
    let initial_socket = AdaptiveRedundancySocket::bind(bind_udp, RedundancyConfig::client(mode))
        .map_err(|e| format!("failed to bind client UDP socket: {e}"))?;

    let runtime = quinn::default_runtime().ok_or_else(|| "no async runtime available".to_string())?;
    let mut endpoint = quinn::Endpoint::new_with_abstract_socket(
        build_endpoint_config(),
        None,
        Arc::clone(&initial_socket) as Arc<dyn quinn::AsyncUdpSocket>,
        runtime,
    )
    .map_err(|e| format!("failed to create QUIC client endpoint: {e}"))?;
    endpoint.set_default_client_config(client_cfg);

    let connect_timeout = Duration::from_millis(connect_timeout_ms.max(500));
    let initial_conn = dial_quic_connection(&endpoint, remote_addr, connect_timeout).await?;
    let initial_rtt_ms = initial_conn.rtt().as_secs_f64() * 1000.0;

    let tcp_listener = TcpListener::bind(listen_addr)
        .await
        .map_err(|e| format!("failed to bind local TCP listener on {listen_addr}: {e}"))?;
    let bound_tcp_addr = tcp_listener
        .local_addr()
        .map_err(|e| format!("failed to read local TCP addr: {e}"))?;

    emit_event(&BridgeEvent::ClientReady {
        listen_addr: bound_tcp_addr.to_string(),
        port: bound_tcp_addr.port(),
        remote_addr: remote_addr.to_string(),
        rtt_ms: initial_rtt_ms,
        redundancy_factor: initial_socket.redundancy_factor(),
    });

    let reconnects = Arc::new(AtomicU64::new(0));
    let migrations = Arc::new(AtomicU64::new(0));

    let (mgr_tx, mut mgr_rx) = mpsc::channel::<ConnManagerMsg>(256);
    let mgr_tx_stdin = mgr_tx.clone();
    let mgr_tx_tcp = mgr_tx.clone();

    // Control command reader on stdin; EOF triggers clean shutdown.
    tokio::spawn(async move {
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        loop {
            match lines.next_line().await {
                Ok(Some(line)) => {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    if let Ok(cmd) = serde_json::from_str::<ControlCommand>(trimmed) {
                        let mapped = match cmd {
                            ControlCommand::Migrate => ConnManagerMsg::Migrate,
                            ControlCommand::SetRedundancy { mode } => {
                                ConnManagerMsg::SetRedundancy(mode)
                            }
                            ControlCommand::Shutdown => ConnManagerMsg::Shutdown,
                        };
                        if mgr_tx_stdin.send(mapped).await.is_err() {
                            break;
                        }
                    }
                }
                Ok(None) | Err(_) => {
                    let _ = mgr_tx_stdin.send(ConnManagerMsg::Shutdown).await;
                    break;
                }
            }
        }
    });

    // Accept local TCP connections and dispatch each over a multiplexed QUIC bi-stream.
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _peer)) = tcp_listener.accept().await else {
                break;
            };
            let mgr = mgr_tx_tcp.clone();
            tokio::spawn(async move {
                let (reply_tx, reply_rx) = oneshot::channel();
                if mgr.send(ConnManagerMsg::GetConnection(reply_tx)).await.is_err() {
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

    // Single-owner Connection Manager Actor (zero locks!)
    let mut current_socket = initial_socket;
    let mut current_conn = initial_conn;
    let mut feeder_handle = spawn_quinn_loss_feeder(current_conn.clone(), Arc::clone(&current_socket));
    let mut shutdown_rx = spawn_shutdown_signal().await;
    let mut metrics_ticker = tokio::time::interval(Duration::from_secs(2));
    metrics_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = metrics_ticker.tick() => {
                let connected = current_conn.close_reason().is_none();
                let m: FlakyMetrics = current_socket.metrics();
                let rtt_ms = if m.srtt_ms > 0.0 {
                    m.srtt_ms
                } else {
                    current_conn.rtt().as_secs_f64() * 1000.0
                };
                emit_event(&BridgeEvent::Metrics {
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
            maybe_msg = mgr_rx.recv() => {
                let Some(msg) = maybe_msg else {
                    break;
                };
                match msg {
                    ConnManagerMsg::GetConnection(reply) => {
                        if current_conn.close_reason().is_none() {
                            let _ = reply.send(Ok(current_conn.clone()));
                        } else {
                            // Re-resolve remote address in case DNS/Tailscale IP changed, then 0-RTT reconnect.
                            let target = resolve_remote_addr(&remote_raw).await.unwrap_or(remote_addr);
                            match dial_quic_connection(&endpoint, target, connect_timeout).await {
                                Ok(new_conn) => {
                                    feeder_handle.abort();
                                    current_conn = new_conn;
                                    feeder_handle = spawn_quinn_loss_feeder(
                                        current_conn.clone(),
                                        Arc::clone(&current_socket),
                                    );
                                    reconnects.fetch_add(1, Ordering::Relaxed);
                                    let _ = reply.send(Ok(current_conn.clone()));
                                }
                                Err(err) => {
                                    let _ = reply.send(Err(err));
                                }
                            }
                        }
                    }
                    ConnManagerMsg::Migrate => {
                        let target_bind = unspecified_for(remote_addr);
                        if let Ok(new_sock) = migrate_adaptive_endpoint(&endpoint, target_bind, &current_socket) {
                            feeder_handle.abort();
                            current_socket = new_sock;
                            feeder_handle = spawn_quinn_loss_feeder(
                                current_conn.clone(),
                                Arc::clone(&current_socket),
                            );
                            migrations.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    ConnManagerMsg::SetRedundancy(new_mode) => {
                        current_socket.set_mode(new_mode);
                    }
                    ConnManagerMsg::Shutdown => {
                        break;
                    }
                }
            }
        }
    }

    feeder_handle.abort();
    endpoint.close(0u32.into(), b"shutdown");
    Ok(())
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let Some(cmd) = args.get(1).map(String::as_str) else {
        usage_and_exit();
    };
    let rest = &args[2..];
    let result = match cmd {
        "server" => run_server(rest).await,
        "client" => run_client(rest).await,
        "--version" | "-V" => {
            println!("t3-quic-bridge {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        _ => usage_and_exit(),
    };
    if let Err(err) = result {
        eprintln!("t3-quic-bridge error: {err}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn end_to_end_quic_tunnel_pinning_and_migration() {
        let temp_dir = std::env::temp_dir().join(format!(
            "t3-quic-bridge-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let identity = load_or_create_server_identity(&temp_dir).expect("create identity");
        let fp = decode_fingerprint_hex(&identity.fingerprint_sha256).expect("decode fp");

        // Reloading from same dir must preserve the exact fingerprint.
        let reloaded = load_or_create_server_identity(&temp_dir).expect("reload identity");
        assert_eq!(identity.fingerprint_sha256, reloaded.fingerprint_sha256);

        // Echo TCP upstream simulating T3 server HTTP/WS port.
        let upstream = TcpListener::bind("127.0.0.1:0").await.expect("bind upstream");
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = upstream.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    loop {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if stream.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });

        // Start QUIC server with AdaptiveRedundancySocket.
        let server_cfg = build_server_config(&identity, DEFAULT_ALPN).expect("server cfg");
        let server_sock = AdaptiveRedundancySocket::bind(
            "127.0.0.1:0".parse().unwrap(),
            RedundancyConfig::server(RedundancyMode::Auto),
        )
        .expect("bind server udp");
        let server_addr = server_sock.local_addr().unwrap();
        let server_ep = quinn::Endpoint::new_with_abstract_socket(
            build_endpoint_config(),
            Some(server_cfg),
            Arc::clone(&server_sock) as Arc<dyn quinn::AsyncUdpSocket>,
            quinn::default_runtime().unwrap(),
        )
        .expect("server ep");

        let server_ep_clone = server_ep.clone();
        let server_task = tokio::spawn(async move {
            while let Some(incoming) = server_ep_clone.accept().await {
                tokio::spawn(async move {
                    let conn = incoming.await.expect("accept conn");
                    while let Ok((send, recv)) = conn.accept_bi().await {
                        tokio::spawn(async move {
                            let tcp = TcpStream::connect(upstream_addr).await.expect("connect upstream");
                            bridge_quic_and_tcp(send, recv, tcp).await;
                        });
                    }
                });
            }
        });

        // 1. Wrong fingerprint MUST be rejected.
        let mut wrong_fp = fp;
        wrong_fp[0] ^= 0xff;
        let bad_client_cfg = build_client_config(wrong_fp, DEFAULT_ALPN).expect("bad cfg");
        let bad_sock = AdaptiveRedundancySocket::bind(
            "127.0.0.1:0".parse().unwrap(),
            RedundancyConfig::client(RedundancyMode::Auto),
        )
        .unwrap();
        let mut bad_ep = quinn::Endpoint::new_with_abstract_socket(
            build_endpoint_config(),
            None,
            bad_sock as Arc<dyn quinn::AsyncUdpSocket>,
            quinn::default_runtime().unwrap(),
        )
        .unwrap();
        bad_ep.set_default_client_config(bad_client_cfg);
        assert!(
            dial_quic_connection(&bad_ep, server_addr, Duration::from_secs(2))
                .await
                .is_err(),
            "wrong certificate fingerprint must be rejected"
        );

        // 2. Pinned fingerprint with 2x redundancy sends duplicates and deduplicates cleanly on server.
        let good_client_cfg = build_client_config(fp, DEFAULT_ALPN).expect("good cfg");
        let client_sock = AdaptiveRedundancySocket::bind(
            "127.0.0.1:0".parse().unwrap(),
            RedundancyConfig::client(RedundancyMode::Fixed2),
        )
        .unwrap();
        let mut client_ep = quinn::Endpoint::new_with_abstract_socket(
            build_endpoint_config(),
            None,
            Arc::clone(&client_sock) as Arc<dyn quinn::AsyncUdpSocket>,
            quinn::default_runtime().unwrap(),
        )
        .unwrap();
        client_ep.set_default_client_config(good_client_cfg);

        let conn = dial_quic_connection(&client_ep, server_addr, Duration::from_secs(3))
            .await
            .expect("pinned QUIC handshake");

        let (mut send, mut recv) = conn.open_bi().await.expect("open bi");
        send.write_all(b"ping-before-migration").await.unwrap();
        let mut reply = [0u8; 64];
        let n = recv.read(&mut reply).await.unwrap().unwrap();
        assert_eq!(&reply[..n], b"ping-before-migration");

        let client_metrics = client_sock.metrics();
        assert!(
            client_metrics.duplicates_sent > 0,
            "expected redundant copies sent in Fixed2 mode"
        );
        let server_metrics = server_sock.metrics();
        assert!(
            server_metrics.duplicates_dropped_rx > 0,
            "expected server to deduplicate redundant copies"
        );

        // 3. Proactive connection migration onto a fresh UDP port preserves the active stream!
        let _migrated_sock = migrate_adaptive_endpoint(
            &client_ep,
            "127.0.0.1:0".parse().unwrap(),
            &client_sock,
        )
        .expect("migrate endpoint");

        send.write_all(b"pong-after-migration").await.unwrap();
        let n2 = recv.read(&mut reply).await.unwrap().unwrap();
        assert_eq!(&reply[..n2], b"pong-after-migration");

        send.finish().unwrap();
        client_ep.close(0u32.into(), b"done");
        server_ep.close(0u32.into(), b"done");
        server_task.abort();
        upstream_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }
}
