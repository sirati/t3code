//! Reusable QUIC flaky-link + parallel bulk server frontend backed by `quinn-flaky` and
//! `quinn-bulk`, with hot-swappable upstream TCP address so T3 server restarts and update
//! handoffs keep active interactive and bulk QUIC connections alive.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use quinn_bulk::CcTelemetryBridge;
use quinn_flaky::{AdaptiveRedundancySocket, spawn_quinn_loss_feeder};
use serde::Serialize;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};

/// Max wait when retrying loopback upstream connects while attached (covers brief race between
/// `Attach` and the successor T3 server binding `127.0.0.1:<port>`, or an old server closing its
/// listener moments before `Detach` arrives).
pub const ATTACHED_UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Max wait while the bridge is detached awaiting a successor T3 server handover.
pub const DETACHED_UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const PREFETCH_ATTACHED_CONNECT_TIMEOUT: Duration = Duration::from_millis(1500);
const PREFETCH_DETACHED_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

fn is_retryable_upstream_error(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::NotConnected
            | std::io::ErrorKind::AddrNotAvailable
    )
}

/// Shared connector for server-side QUIC handlers dialing the local loopback T3 HTTP upstream.
///
/// During a T3 server restart handover (`detached == true`) or the brief gap between `Attach` and
/// the new server binding `127.0.0.1:<port>`, `TcpStream::connect` transiently hits `ECONNREFUSED`.
/// Instead of failing streams immediately, `UpstreamConnector` waits briefly with short backoff
/// and wakes as soon as `Attach` / `SetUpstream` updates the upstream address.
#[derive(Clone)]
pub struct UpstreamConnector {
    upstream_rx: watch::Receiver<SocketAddr>,
    detached_rx: watch::Receiver<bool>,
    shutdown_rx: watch::Receiver<bool>,
    profile_token_rx: watch::Receiver<Option<String>>,
}

impl UpstreamConnector {
    pub fn new(
        upstream_rx: watch::Receiver<SocketAddr>,
        detached_rx: watch::Receiver<bool>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        let (_tx, profile_token_rx) = watch::channel(None);
        Self::with_profile_token(upstream_rx, detached_rx, shutdown_rx, profile_token_rx)
    }

    pub fn with_profile_token(
        upstream_rx: watch::Receiver<SocketAddr>,
        detached_rx: watch::Receiver<bool>,
        shutdown_rx: watch::Receiver<bool>,
        profile_token_rx: watch::Receiver<Option<String>>,
    ) -> Self {
        Self {
            upstream_rx,
            detached_rx,
            shutdown_rx,
            profile_token_rx,
        }
    }

    pub fn server_profile_token(&self) -> Option<String> {
        self.profile_token_rx.borrow().clone()
    }

    pub fn current_addr(&self) -> SocketAddr {
        *self.upstream_rx.borrow()
    }

    pub async fn connect(&self) -> std::io::Result<(TcpStream, SocketAddr)> {
        self.connect_with_timeouts(
            ATTACHED_UPSTREAM_CONNECT_TIMEOUT,
            DETACHED_UPSTREAM_CONNECT_TIMEOUT,
        )
        .await
    }

    pub async fn connect_for_prefetch(&self) -> std::io::Result<(TcpStream, SocketAddr)> {
        self.connect_with_timeouts(
            PREFETCH_ATTACHED_CONNECT_TIMEOUT,
            PREFETCH_DETACHED_CONNECT_TIMEOUT,
        )
        .await
    }

    pub async fn connect_with_timeouts(
        &self,
        attached_timeout: Duration,
        detached_timeout: Duration,
    ) -> std::io::Result<(TcpStream, SocketAddr)> {
        let mut upstream_rx = self.upstream_rx.clone();
        let mut detached_rx = self.detached_rx.clone();
        let mut shutdown_rx = self.shutdown_rx.clone();

        let initial_addr = *upstream_rx.borrow_and_update();
        let mut last_err = match TcpStream::connect(initial_addr).await {
            Ok(tcp) => return Ok((tcp, initial_addr)),
            Err(err) if !is_retryable_upstream_error(&err) => return Err(err),
            Err(err) => err,
        };

        let started_at = Instant::now();
        let mut was_detached = *detached_rx.borrow_and_update();
        let mut attached_since = if was_detached { None } else { Some(started_at) };
        let mut backoff = Duration::from_millis(25);
        let max_total = detached_timeout.max(attached_timeout);

        loop {
            if *shutdown_rx.borrow_and_update() {
                return Err(last_err);
            }

            let is_detached = *detached_rx.borrow();
            let now = Instant::now();
            let deadline = if is_detached {
                started_at + detached_timeout
            } else {
                let attach_ref = attached_since.unwrap_or(now);
                (attach_ref + attached_timeout).min(started_at + max_total)
            };
            let Some(remaining) = deadline.checked_duration_since(now) else {
                return Err(last_err);
            };
            let wait = backoff.min(remaining);

            tokio::select! {
                _ = tokio::time::sleep(wait) => {
                    backoff = (backoff * 2).min(Duration::from_millis(200));
                }
                changed = upstream_rx.changed() => {
                    if changed.is_err() {
                        return Err(last_err);
                    }
                    backoff = Duration::from_millis(25);
                }
                changed = detached_rx.changed() => {
                    if changed.is_err() {
                        return Err(last_err);
                    }
                    let now_detached = *detached_rx.borrow_and_update();
                    if was_detached && !now_detached {
                        attached_since = Some(Instant::now());
                        backoff = Duration::from_millis(25);
                    } else if now_detached {
                        attached_since = None;
                    }
                    was_detached = now_detached;
                }
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow_and_update() {
                        return Err(last_err);
                    }
                }
            }

            let addr = *upstream_rx.borrow_and_update();
            match TcpStream::connect(addr).await {
                Ok(tcp) => return Ok((tcp, addr)),
                Err(err) if !is_retryable_upstream_error(&err) => return Err(err),
                Err(err) => {
                    last_err = err;
                }
            }
        }
    }
}

use crate::bulk::{
    BulkMetricsAtomic, BulkPlane, DEFAULT_BULK_PIPELINE_DEPTH, server_accept_bulk_bind,
    server_send_bulk_bind_ack,
};
use crate::channel_pool::{
    ConnectionChannelTable, STREAM_KIND_CHANNEL_POOL, handle_server_channel_pool_stream,
};
use crate::http_proxy::{
    STREAM_KIND_CONTROL, STREAM_KIND_DIRECT_FILE, STREAM_KIND_HTTP_BULK, STREAM_KIND_PREVIEW_VIDEO,
    STREAM_KIND_RAW_TCP, STREAM_KIND_RECONNECT_PREFETCH, STREAM_KIND_RPC_STREAM,
    bridge_quic_and_tcp, handle_server_direct_file_stream, handle_server_http_bulk_stream,
    handle_server_rpc_stream, server_read_reconnect_prefetch_req,
    server_write_reconnect_prefetch_resp,
};
use crate::preview_video::{PreviewVideoMetricsAtomic, handle_server_preview_video_stream};
use crate::redundancy::{RedundancyMode, apply_redundancy_mode, server_redundancy_config};
use crate::semantic::TransportClass;
use crate::tls::{WebTransportCertManager, load_or_create_server_identity};
use crate::transport::{
    LEGACY_ALPN, WEBTRANSPORT_ALPN, build_bulk_server_config, build_endpoint_config,
    build_interactive_server_config, default_crypto_provider, is_bulk_initial_dcid,
};
use crate::webtransport::handle_webtransport_connection;

const BULK_SESSION_TTL: Duration = Duration::from_secs(60 * 60);
const WT_CERT_ROTATION_CHECK_INTERVAL: Duration = Duration::from_secs(6 * 3600);

/// Compute a deterministic BLAKE3 hex digest for the executable at `path`.
///
/// Streams file bytes directly into BLAKE3; if reading fails, falls back to hashing the
/// canonicalized path plus file size and modification timestamp.
pub fn compute_binary_hash_for_path(path: &Path) -> String {
    let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if let Ok(mut file) = std::fs::File::open(&canonical).or_else(|_| std::fs::File::open(path)) {
        let mut hasher = blake3::Hasher::new();
        if std::io::copy(&mut file, &mut hasher).is_ok() {
            return hasher.finalize().to_hex().to_string();
        }
    }
    compute_binary_hash_fallback(&canonical)
}

/// Compute a deterministic binary identity for the currently running executable.
pub fn current_binary_hash() -> String {
    if let Ok(exe) = std::env::current_exe() {
        #[cfg(target_os = "linux")]
        {
            let canonical = std::fs::canonicalize(&exe).unwrap_or_else(|_| exe.clone());
            // `/proc/self/exe` still reads the running inode if the binary was unlinked on disk.
            if let Ok(mut file) = std::fs::File::open(&canonical)
                .or_else(|_| std::fs::File::open(&exe))
                .or_else(|_| std::fs::File::open("/proc/self/exe"))
            {
                let mut hasher = blake3::Hasher::new();
                if std::io::copy(&mut file, &mut hasher).is_ok() {
                    return hasher.finalize().to_hex().to_string();
                }
            }
            return compute_binary_hash_fallback(&canonical);
        }
        #[cfg(not(target_os = "linux"))]
        {
            return compute_binary_hash_for_path(&exe);
        }
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"fallback:unknown-exe:");
    hasher.update(env!("CARGO_PKG_VERSION").as_bytes());
    hasher.finalize().to_hex().to_string()
}

fn compute_binary_hash_fallback(canonical_path: &Path) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"fallback:");
    hasher.update(canonical_path.to_string_lossy().as_bytes());
    if let Ok(meta) = std::fs::metadata(canonical_path) {
        hasher.update(b":size=");
        hasher.update(&meta.len().to_le_bytes());
        if let Ok(modified) = meta.modified()
            && let Ok(dur) = modified.duration_since(std::time::UNIX_EPOCH)
        {
            hasher.update(b":mtime=");
            hasher.update(&dur.as_nanos().to_le_bytes());
        }
    }
    hasher.finalize().to_hex().to_string()
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QuicServerReady {
    pub listen_addr: String,
    pub port: u16,
    pub fingerprint_sha256: String,
    #[serde(rename = "webTransportFingerprintSha256")]
    pub web_transport_fingerprint_sha256: String,
    pub alpn: String,
    pub adaptive_redundancy: bool,
    pub bulk_sidecar: bool,
    pub bulk_pipeline_depth: u32,
    pub quic_rpc_streams: bool,
    pub quic_channel_pool: bool,
}

pub struct QuicServerHandle {
    pub ready: QuicServerReady,
    pub wt_fingerprint_rx: watch::Receiver<String>,
    pub socket: Arc<AdaptiveRedundancySocket>,
    pub endpoint: quinn::Endpoint,
    upstream_tx: watch::Sender<SocketAddr>,
    detached_tx: watch::Sender<bool>,
    shutdown_tx: watch::Sender<bool>,
    profile_token_tx: watch::Sender<Option<String>>,
}

impl QuicServerHandle {
    pub fn current_web_transport_fingerprint(&self) -> String {
        self.wt_fingerprint_rx.borrow().clone()
    }

    pub fn set_upstream(&self, upstream: SocketAddr) {
        let _ = self.upstream_tx.send(upstream);
    }

    pub fn set_detached(&self, detached: bool) {
        let _ = self.detached_tx.send(detached);
    }

    pub fn set_server_profile_token(&self, token: Option<String>) {
        let normalized = token
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let _ = self.profile_token_tx.send(normalized);
    }

    pub fn set_redundancy_mode(&self, mode: RedundancyMode) {
        apply_redundancy_mode(&self.socket, mode);
    }

    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        self.endpoint.close(0u32.into(), b"shutdown");
    }
}

struct RegisteredSession {
    bulk_tx: watch::Sender<Option<Arc<BulkPlane>>>,
    max_depth: usize,
    created_at: Instant,
}

enum RegistryMsg {
    Register {
        session_id: [u8; 16],
        max_depth: usize,
        bulk_tx: watch::Sender<Option<Arc<BulkPlane>>>,
    },
    Attach {
        session_id: [u8; 16],
        requested_depth: usize,
        bulk_conn: quinn::Connection,
        reply: oneshot::Sender<Option<usize>>,
    },
    Unregister {
        session_id: [u8; 16],
    },
}

#[derive(Clone)]
struct BulkSessionRegistry {
    tx: mpsc::Sender<RegistryMsg>,
}

impl BulkSessionRegistry {
    fn spawn(
        server_metrics: Arc<BulkMetricsAtomic>,
        bulk_cc_bridge: Option<Arc<CcTelemetryBridge>>,
    ) -> Self {
        let (tx, mut rx) = mpsc::channel::<RegistryMsg>(256);
        tokio::spawn(async move {
            let mut sessions: HashMap<[u8; 16], RegisteredSession> = HashMap::new();
            while let Some(msg) = rx.recv().await {
                let now = Instant::now();
                sessions.retain(|_, s| {
                    !s.bulk_tx.is_closed() && now.duration_since(s.created_at) < BULK_SESSION_TTL
                });
                match msg {
                    RegistryMsg::Register {
                        session_id,
                        max_depth,
                        bulk_tx,
                    } => {
                        sessions.insert(
                            session_id,
                            RegisteredSession {
                                bulk_tx,
                                max_depth,
                                created_at: now,
                            },
                        );
                    }
                    RegistryMsg::Attach {
                        session_id,
                        requested_depth,
                        bulk_conn,
                        reply,
                    } => {
                        let Some(entry) = sessions.get(&session_id) else {
                            let _ = reply.send(None);
                            continue;
                        };
                        let effective = requested_depth
                            .min(entry.max_depth)
                            .clamp(1, DEFAULT_BULK_PIPELINE_DEPTH);
                        let rtt = bulk_conn.rtt();
                        let plane = Arc::new(BulkPlane::new_server(
                            bulk_conn,
                            bulk_cc_bridge.clone(),
                            rtt,
                            effective,
                            Arc::clone(&server_metrics),
                        ));
                        let actual_depth = plane.pipeline_depth();
                        let _ = entry.bulk_tx.send(Some(plane));
                        let _ = reply.send(Some(actual_depth));
                    }
                    RegistryMsg::Unregister { session_id } => {
                        sessions.remove(&session_id);
                    }
                }
            }
        });
        Self { tx }
    }

    async fn register(
        &self,
        session_id: [u8; 16],
        max_depth: usize,
        bulk_tx: watch::Sender<Option<Arc<BulkPlane>>>,
    ) {
        let _ = self
            .tx
            .send(RegistryMsg::Register {
                session_id,
                max_depth,
                bulk_tx,
            })
            .await;
    }

    async fn attach(
        &self,
        session_id: [u8; 16],
        requested_depth: usize,
        bulk_conn: quinn::Connection,
    ) -> Option<usize> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(RegistryMsg::Attach {
                session_id,
                requested_depth,
                bulk_conn,
                reply: reply_tx,
            })
            .await
            .ok()?;
        reply_rx.await.ok().flatten()
    }

    fn unregister(&self, session_id: [u8; 16]) {
        let _ = self.tx.try_send(RegistryMsg::Unregister { session_id });
    }
}

fn extract_handshake_alpn(data: Box<dyn std::any::Any>) -> Option<String> {
    data.downcast::<quinn::crypto::rustls::HandshakeData>()
        .ok()
        .and_then(|h| h.protocol)
        .and_then(|p| String::from_utf8(p).ok())
}

pub fn start_quic_server(
    listen_addr: SocketAddr,
    initial_upstream: SocketAddr,
    cert_dir: &Path,
    alpn: String,
    mode: RedundancyMode,
) -> Result<QuicServerHandle, String> {
    let identity = load_or_create_server_identity(cert_dir)
        .map_err(|e| format!("failed to initialize QUIC TLS identity: {e}"))?;
    let wt_certs = WebTransportCertManager::load_or_create(cert_dir, default_crypto_provider())
        .map_err(|e| format!("failed to initialize WebTransport TLS identity: {e}"))?;

    let socket = AdaptiveRedundancySocket::bind(listen_addr, server_redundancy_config(mode))
        .map_err(|e| format!("failed to bind QUIC UDP socket on {listen_addr}: {e}"))?;
    let bound_addr = socket
        .local_addr()
        .map_err(|e| format!("failed to query bound UDP address: {e}"))?;

    let interactive_server_cfg =
        build_interactive_server_config(&identity, Arc::clone(&wt_certs), &alpn)?;
    let (bulk_server_cfg, bulk_cc_bridge) = build_bulk_server_config(&identity, &socket)?;
    let bulk_server_cfg = Arc::new(bulk_server_cfg);

    let runtime =
        quinn::default_runtime().ok_or_else(|| "no async runtime available".to_string())?;
    let endpoint = quinn::Endpoint::new_with_abstract_socket(
        build_endpoint_config(),
        Some(interactive_server_cfg),
        Arc::clone(&socket) as Arc<dyn quinn::AsyncUdpSocket>,
        runtime,
    )
    .map_err(|e| format!("failed to create QUIC server endpoint: {e}"))?;

    let wt_fingerprint_rx = wt_certs.subscribe_fingerprint();
    let ready = QuicServerReady {
        listen_addr: bound_addr.to_string(),
        port: bound_addr.port(),
        fingerprint_sha256: identity.fingerprint_sha256,
        web_transport_fingerprint_sha256: wt_certs.current_fingerprint(),
        alpn,
        adaptive_redundancy: !matches!(mode, RedundancyMode::Off),
        bulk_sidecar: true,
        bulk_pipeline_depth: DEFAULT_BULK_PIPELINE_DEPTH as u32,
        quic_rpc_streams: true,
        quic_channel_pool: true,
    };

    let (upstream_tx, upstream_rx) = watch::channel(initial_upstream);
    let (detached_tx, detached_rx) = watch::channel(false);
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let initial_profile_token = std::env::var("T3CODE_QUIC_SERVER_PROFILE_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let (profile_token_tx, profile_token_rx) = watch::channel(initial_profile_token);
    let upstream_connector = UpstreamConnector::with_profile_token(
        upstream_rx,
        detached_rx,
        shutdown_rx.clone(),
        profile_token_rx,
    );
    let server_metrics = Arc::new(BulkMetricsAtomic::default());
    let registry = BulkSessionRegistry::spawn(server_metrics, Some(bulk_cc_bridge));

    let wt_rotator_certs = Arc::clone(&wt_certs);
    let mut wt_rotator_shutdown = shutdown_rx.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = wt_rotator_shutdown.changed() => {
                    if *wt_rotator_shutdown.borrow() {
                        break;
                    }
                }
                _ = tokio::time::sleep(WT_CERT_ROTATION_CHECK_INTERVAL) => {
                    let _ = wt_rotator_certs.rotate_if_needed();
                }
            }
        }
    });

    let accept_ep = endpoint.clone();
    let accept_sock = Arc::clone(&socket);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                maybe_incoming = accept_ep.accept() => {
                    let Some(incoming) = maybe_incoming else {
                        break;
                    };
                    if is_bulk_initial_dcid(&incoming.orig_dst_cid()) {
                        let bulk_cfg = Arc::clone(&bulk_server_cfg);
                        let reg = registry.clone();
                        tokio::spawn(async move {
                            let connecting = match incoming.accept_with(bulk_cfg) {
                                Ok(c) => c,
                                Err(_) => return,
                            };
                            let bulk_conn = match connecting.into_0rtt() {
                                Ok((conn, _zero_rtt_accepted)) => conn,
                                Err(connecting) => match connecting.await {
                                    Ok(c) => c,
                                    Err(_) => return,
                                },
                            };
                            let Ok((session_id, requested_depth)) =
                                server_accept_bulk_bind(&bulk_conn).await
                            else {
                                bulk_conn.close(1u32.into(), b"invalid bulk bind");
                                return;
                            };
                            let Some(effective_depth) =
                                reg.attach(session_id, requested_depth, bulk_conn.clone()).await
                            else {
                                bulk_conn.close(2u32.into(), b"unknown interactive session");
                                return;
                            };
                            let _ = server_send_bulk_bind_ack(&bulk_conn, effective_depth).await;
                        });
                        continue;
                    }

                    let sock_clone = Arc::clone(&accept_sock);
                    let connector = upstream_connector.clone();
                    let reg = registry.clone();
                    tokio::spawn(async move {
                        let mut connecting = match incoming.accept() {
                            Ok(c) => c,
                            Err(_) => return,
                        };
                        // Resolve ALPN at 0.5-RTT so fragmented post-quantum ClientHellos
                        // never misroute `h3` WebTransport or legacy `t3-quic/1` sessions.
                        let negotiated = connecting
                            .handshake_data()
                            .await
                            .ok()
                            .and_then(extract_handshake_alpn);

                        if negotiated.as_deref() == Some(WEBTRANSPORT_ALPN) {
                            let Ok(conn) = connecting.await else {
                                return;
                            };
                            handle_webtransport_connection(conn, connector).await;
                            return;
                        }

                        let conn = match connecting.into_0rtt() {
                            Ok((conn, _zero_rtt_accepted)) => conn,
                            Err(connecting) => match connecting.await {
                                Ok(c) => c,
                                Err(_) => return,
                            },
                        };
                        let _feeder = spawn_quinn_loss_feeder(conn.clone(), Arc::clone(&sock_clone));
                        let is_legacy = negotiated.as_deref() == Some(LEGACY_ALPN);

                        if is_legacy {
                            while let Ok((send, recv)) = conn.accept_bi().await {
                                let conn_upstream = connector.clone();
                                tokio::spawn(async move {
                                    if let Ok((tcp, _)) = conn_upstream.connect().await {
                                        bridge_quic_and_tcp(send, recv, tcp).await;
                                    }
                                });
                            }
                            return;
                        }

                        // v2 interactive session: supports STREAM_KIND_CONTROL, STREAM_KIND_RAW_TCP,
                        // STREAM_KIND_HTTP_BULK, STREAM_KIND_DIRECT_FILE, and
                        // STREAM_KIND_PREVIEW_VIDEO (unreliable QUIC DATAGRAM live video).
                        let (bulk_tx, bulk_rx) = watch::channel::<Option<Arc<BulkPlane>>>(None);
                        let video_metrics = Arc::new(PreviewVideoMetricsAtomic::default());
                        let channel_table = Arc::new(ConnectionChannelTable::new());
                        let mut registered_session_id: Option<[u8; 16]> = None;

                        while let Ok((mut send, mut recv)) = conn.accept_bi().await {
                            let mut kind_buf = [0u8; 1];
                            if recv.read_exact(&mut kind_buf).await.is_err() {
                                continue;
                            }
                            match kind_buf[0] {
                                STREAM_KIND_CONTROL => {
                                    let mut payload = [0u8; 17];
                                    if recv.read_exact(&mut payload).await.is_ok() {
                                        let mut sid = [0u8; 16];
                                        sid.copy_from_slice(&payload[..16]);
                                        let requested = usize::from(payload[16])
                                            .clamp(1, DEFAULT_BULK_PIPELINE_DEPTH);
                                        if let Some(old_sid) = registered_session_id.replace(sid) {
                                            reg.unregister(old_sid);
                                        }
                                        reg.register(sid, requested, bulk_tx.clone()).await;
                                        let _ = send.write_all(&[requested as u8]).await;
                                        let _ = send.finish();
                                    }
                                }
                                STREAM_KIND_RAW_TCP => {
                                    let mut class_buf = [0u8; 1];
                                    if recv.read_exact(&mut class_buf).await.is_err() {
                                        continue;
                                    }
                                    let class = TransportClass::from_wire_byte(class_buf[0]);
                                    let _ = send.set_priority(class.quic_stream_priority());
                                    let conn_upstream = connector.clone();
                                    tokio::spawn(async move {
                                        if let Ok((tcp, _)) = conn_upstream.connect().await {
                                            bridge_quic_and_tcp(send, recv, tcp).await;
                                        }
                                    });
                                }
                                STREAM_KIND_HTTP_BULK => {
                                    let conn_upstream = connector.clone();
                                    let bulk = bulk_rx.borrow().clone();
                                    let primary_conn = conn.clone();
                                    let flaky_sock = Arc::clone(&sock_clone);
                                    tokio::spawn(async move {
                                        handle_server_http_bulk_stream(
                                            send,
                                            recv,
                                            conn_upstream,
                                            bulk,
                                            Some(primary_conn),
                                            Some(flaky_sock),
                                        )
                                        .await;
                                    });
                                }
                                STREAM_KIND_DIRECT_FILE => {
                                    let conn_upstream = connector.clone();
                                    let bulk = bulk_rx.borrow().clone();
                                    let primary_conn = conn.clone();
                                    let flaky_sock = Arc::clone(&sock_clone);
                                    tokio::spawn(async move {
                                        handle_server_direct_file_stream(
                                            send,
                                            recv,
                                            conn_upstream,
                                            bulk,
                                            Some(primary_conn),
                                            Some(flaky_sock),
                                        )
                                        .await;
                                    });
                                }
                                STREAM_KIND_PREVIEW_VIDEO => {
                                    let conn_upstream = connector.clone();
                                    let video_conn = conn.clone();
                                    let vm = Arc::clone(&video_metrics);
                                    tokio::spawn(async move {
                                        handle_server_preview_video_stream(
                                            video_conn,
                                            send,
                                            recv,
                                            conn_upstream,
                                            vm,
                                        )
                                        .await;
                                    });
                                }
                                STREAM_KIND_RECONNECT_PREFETCH => {
                                    let Ok(prefetch_req) =
                                        server_read_reconnect_prefetch_req(&mut recv).await
                                    else {
                                        let _ = send.finish();
                                        continue;
                                    };
                                    let bulk_max_depth = if let Some(sid) =
                                        prefetch_req.bulk_session_id
                                    {
                                        let requested =
                                            usize::from(prefetch_req.bulk_requested_depth)
                                                .clamp(1, DEFAULT_BULK_PIPELINE_DEPTH);
                                        if let Some(old_sid) = registered_session_id.replace(sid) {
                                            reg.unregister(old_sid);
                                        }
                                        reg.register(sid, requested, bulk_tx.clone()).await;
                                        Some(requested as u8)
                                    } else {
                                        None
                                    };
                                    let conn_upstream = connector.clone();
                                    tokio::spawn(async move {
                                        server_write_reconnect_prefetch_resp(
                                            send,
                                            conn_upstream,
                                            prefetch_req.paths,
                                            bulk_max_depth,
                                        )
                                        .await;
                                    });
                                }
                                STREAM_KIND_RPC_STREAM => {
                                    let conn_upstream = connector.clone();
                                    let peer_ip = conn.remote_address().ip();
                                    tokio::spawn(async move {
                                        handle_server_rpc_stream(
                                            send,
                                            recv,
                                            conn_upstream,
                                            peer_ip,
                                        )
                                        .await;
                                    });
                                }
                                STREAM_KIND_CHANNEL_POOL => {
                                    let conn_upstream = connector.clone();
                                    let conn_table = Arc::clone(&channel_table);
                                    let peer_ip = conn.remote_address().ip();
                                    tokio::spawn(async move {
                                        handle_server_channel_pool_stream(
                                            send,
                                            recv,
                                            conn_table,
                                            conn_upstream,
                                            peer_ip,
                                        )
                                        .await;
                                    });
                                }
                                _ => {
                                    let _ = send.finish();
                                }
                            }
                        }

                        if let Some(sid) = registered_session_id {
                            reg.unregister(sid);
                        }
                        if let Some(plane) = bulk_rx.borrow().as_ref() {
                            plane.connection().close(0u32.into(), b"interactive closed");
                        }
                    });
                }
            }
        }
    });

    Ok(QuicServerHandle {
        ready,
        wt_fingerprint_rx,
        socket,
        endpoint,
        upstream_tx,
        detached_tx,
        shutdown_tx,
        profile_token_tx,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn upstream_connector_waits_through_detach_handover_and_connects_to_new_upstream() {
        // Reserve and immediately release an ephemeral port so initial connect hits ECONNREFUSED.
        let closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let old_addr = closed_listener.local_addr().unwrap();
        drop(closed_listener);

        let (upstream_tx, upstream_rx) = watch::channel(old_addr);
        let (detached_tx, detached_rx) = watch::channel(true);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let connector = UpstreamConnector::new(upstream_rx, detached_rx, shutdown_rx);

        let connect_task = tokio::spawn(async move {
            connector
                .connect_with_timeouts(Duration::from_millis(500), Duration::from_secs(5))
                .await
        });

        tokio::time::sleep(Duration::from_millis(120)).await;
        let new_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let new_addr = new_listener.local_addr().unwrap();
        let accept_task = tokio::spawn(async move {
            let (mut sock, _) = new_listener.accept().await.unwrap();
            sock.write_all(b"handover-ok").await.unwrap();
        });

        let _ = upstream_tx.send(new_addr);
        let _ = detached_tx.send(false);

        let (mut tcp, connected_addr) = connect_task.await.unwrap().expect("handover connect");
        assert_eq!(connected_addr, new_addr);
        let mut buf = Vec::new();
        tcp.read_to_end(&mut buf).await.unwrap();
        assert_eq!(buf, b"handover-ok");
        accept_task.await.unwrap();
    }

    #[tokio::test]
    async fn upstream_connector_aborts_promptly_on_shutdown() {
        let closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let old_addr = closed_listener.local_addr().unwrap();
        drop(closed_listener);

        let (_upstream_tx, upstream_rx) = watch::channel(old_addr);
        let (_detached_tx, detached_rx) = watch::channel(true);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let connector = UpstreamConnector::new(upstream_rx, detached_rx, shutdown_rx);

        let started = Instant::now();
        let connect_task = tokio::spawn(async move {
            connector
                .connect_with_timeouts(Duration::from_secs(5), Duration::from_secs(20))
                .await
        });

        tokio::time::sleep(Duration::from_millis(60)).await;
        let _ = shutdown_tx.send(true);

        let res = connect_task.await.unwrap();
        assert!(res.is_err());
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "shutdown should wake parked upstream connect promptly"
        );
    }

    #[test]
    fn binary_hash_is_deterministic_and_changes_with_binary_contents() {
        let dir = tempfile::tempdir().unwrap();
        let bin_a = dir.path().join("bridge-a");
        let bin_b = dir.path().join("bridge-b");
        std::fs::write(&bin_a, b"binary-payload-v1").unwrap();
        std::fs::write(&bin_b, b"binary-payload-v2").unwrap();

        let hash_a1 = compute_binary_hash_for_path(&bin_a);
        let hash_a2 = compute_binary_hash_for_path(&bin_a);
        let hash_b = compute_binary_hash_for_path(&bin_b);

        assert_eq!(hash_a1.len(), 64);
        assert_eq!(hash_a1, hash_a2);
        assert_ne!(hash_a1, hash_b);
        assert_eq!(
            hash_a1,
            blake3::hash(b"binary-payload-v1").to_hex().as_str()
        );

        let missing = dir.path().join("does-not-exist");
        let fallback_1 = compute_binary_hash_for_path(&missing);
        let fallback_2 = compute_binary_hash_for_path(&missing);
        assert_eq!(fallback_1.len(), 64);
        assert_eq!(fallback_1, fallback_2);
        assert_ne!(fallback_1, hash_a1);

        let cur = current_binary_hash();
        assert_eq!(cur.len(), 64);
        assert_eq!(cur, current_binary_hash());
    }
}
