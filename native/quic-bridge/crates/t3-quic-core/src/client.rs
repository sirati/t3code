//! In-process QUIC flaky-link + parallel bulk client tunnel manager shared across Desktop
//! (Node-API) and Mobile (Android JNI / iOS C-FFI).
//!
//! Powered by `quinn-flaky`, `quinn-bulk`, and `oxbulk-core`:
//! - Single shared Tokio runtime, zero child processes.
//! - Direct QUIC dialing with pinned SHA-256 fingerprint and TLS 1.3 0-RTT resumption.
//! - Automatic dual-plane session: `t3-quic/2` interactive connection (`quinn-flaky`
//!   adaptive 1x-3x redundancy + BBR) paired with a `t3-quic-bulk/1` sidecar (`quinn-bulk`
//!   8-lane pipelined DATAGRAM + GF(2^8) MDS FEC + Zstd frames) on the SAME UDP port and
//!   endpoint, with automatic DCID duplication bypass and legacy `t3-quic/1` fallback.
//! - Automatic OS-level route handover detection and path-stall watchdog that proactively
//!   migrates BOTH interactive and bulk connections simultaneously via
//!   `quinn_flaky::migrate_adaptive_endpoint`.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use quinn_flaky::{
    AdaptiveRedundancySocket, FlakyMetrics, migrate_adaptive_endpoint, spawn_quinn_loss_feeder,
};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, lookup_host};
use tokio::sync::{mpsc, oneshot, watch};

use crate::bulk::{
    BulkMetricsAtomic, BulkMetricsSnapshot, BulkPlane, DEFAULT_BULK_PIPELINE_DEPTH,
    client_bind_bulk_sidecar, client_recv_bulk_bind_ack, client_send_bulk_bind_req,
};
use crate::bulk_dcid::BulkDcidRegistration;
use crate::channel_pool::{
    ActivePooledRequestMap, ClientPooledChannel, PooledSendError, QuicChannelDispatch,
    SessionPooledChannelMap, evict_pooled_channel, shutdown_pooled_channels,
};
use crate::http_proxy::{
    DirectDownloadProgress, DirectDownloadProgressSnapshot, DirectFileDownloadOptions,
    DirectFileDownloadResult, QuicClientSession, ReconnectPrefetchCache, ReconnectPrefetchRequest,
    STREAM_KIND_CONTROL, SessionRefreshFn, bridge_quic_and_tcp_metered, bridge_tcp_to_direct,
    client_download_file_to_path, client_read_reconnect_prefetch, client_read_rpc_stream_chunk,
    client_read_rpc_stream_head, client_write_reconnect_prefetch, client_write_rpc_stream_req,
    handle_client_tcp_v2,
};
use crate::preview_video::{
    PreviewVideoMetricsAtomic, PreviewVideoMetricsSnapshot, PreviewVideoRouter,
};
use crate::redundancy::{RedundancyMode, apply_redundancy_mode, client_redundancy_config};
use crate::semantic::{
    BulkPriority, DisabledClassesAtomic, RpcLane, SemanticMetricsAtomic, SemanticMetricsSnapshot,
    TransportClass,
};
use crate::telemetry::{TelemetryRawCounters, TelemetrySample, TunnelTelemetryHistory};
use crate::tls::decode_fingerprint_hex;
use crate::transport::{
    DEFAULT_ALPN, LEGACY_ALPN, build_bulk_client_config, build_bulk_client_tls,
    build_endpoint_config, build_interactive_client_config, build_interactive_client_tls,
};
use crate::update_profile::{TransferProfile, TransferProfileStore};

const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 3_500;
const BULK_SIDECAR_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const HANDOVER_POLL_INTERVAL: Duration = Duration::from_millis(750);
const STALL_CONSECUTIVE_LOSS_TICKS: u32 = 3;
/// First retry delay after a failed QUIC re-dial; doubles per failure up to the max. While
/// backing off, loopback connections go straight to the direct HTTPS fallback instead of
/// waiting for a dial that is likely to time out again.
const RECONNECT_BACKOFF_MIN: Duration = Duration::from_secs(1);
const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(30);
const DEFAULT_PATH_SILENCE_FALLBACK_MS: u64 = 25_000;

fn next_reconnect_backoff(current: Duration) -> Duration {
    if current.is_zero() {
        RECONNECT_BACKOFF_MIN
    } else {
        (current * 2).min(RECONNECT_BACKOFF_MAX)
    }
}

/// Probe the OS routing table for the local IP currently selected to reach `remote`.
/// Uses a non-transmitting connected UDP socket (no packets sent on the wire).
pub fn probe_route_local_ip(remote: SocketAddr) -> Option<IpAddr> {
    let bind_addr = match remote {
        SocketAddr::V4(_) => SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
        SocketAddr::V6(_) => SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 0, 0, 0)),
    };
    let sock = std::net::UdpSocket::bind(bind_addr).ok()?;
    sock.connect(remote).ok()?;
    Some(sock.local_addr().ok()?.ip())
}

fn default_prefetch_paths() -> Vec<String> {
    vec!["/.well-known/t3/environment".to_string()]
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TunnelEnsureRequest {
    pub remote_host: String,
    pub quic_port: u16,
    pub fingerprint_sha256: String,
    pub alpn: Option<String>,
    pub redundancy_mode: Option<RedundancyMode>,
    pub connect_timeout_ms: Option<u64>,
    #[serde(default)]
    pub direct_fallback_addr: Option<String>,
    #[serde(default)]
    pub disabled_classes: Option<Vec<String>>,
    /// Treat the session as dead after this long without any inbound QUIC datagram (keep-alives
    /// arrive every 10 s on a healthy idle path). A server that vanished without sending
    /// CONNECTION_CLOSE (reboot) would otherwise hold requests until the 120 s idle timeout.
    #[serde(default)]
    pub path_silence_fallback_ms: Option<u64>,
    /// Strictly read-only paths prefetched inside the 0-RTT reconnect flight (server enforces an
    /// explicit allowlist; defaults to `["/.well-known/t3/environment"]`).
    #[serde(default = "default_prefetch_paths")]
    pub prefetch_paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TunnelEnsureResult {
    pub tunnel_key: String,
    pub local_http_base_url: String,
    pub local_ws_base_url: String,
    pub remote_addr: String,
    pub rtt_ms: f64,
    pub redundancy_factor: u8,
    pub bulk_sidecar: bool,
    pub bulk_pipeline_depth: u32,
    /// ALPN the server picked for the interactive session (`t3-quic/2` or legacy `t3-quic/1`).
    pub negotiated_alpn: String,
    pub quic_channel_pool: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuicRpcStreamOpenRequest {
    pub tunnel_key: String,
    pub lane: RpcLane,
    pub path: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    pub body: String,
    #[serde(default)]
    pub channel: Option<QuicChannelDispatch>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum QuicRpcStreamEvent {
    #[serde(rename_all = "camelCase")]
    Open {
        stream_id: u64,
        status: u16,
        headers: HashMap<String, String>,
    },
    #[serde(rename_all = "camelCase")]
    Data { stream_id: u64, data: String },
    #[serde(rename_all = "camelCase")]
    End { stream_id: u64 },
    #[serde(rename_all = "camelCase")]
    Error {
        stream_id: u64,
        error: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        status: Option<u16>,
        #[serde(skip_serializing_if = "Option::is_none")]
        reclaim_required: Option<bool>,
    },
    #[serde(rename_all = "camelCase")]
    TunnelClosed {
        tunnel_key: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
}

pub type RpcEventCallback = Arc<dyn Fn(QuicRpcStreamEvent) + Send + Sync>;
pub(crate) type SharedRpcEventCallback = Arc<std::sync::RwLock<Option<RpcEventCallback>>>;

pub(crate) fn emit_rpc_event(slot: &SharedRpcEventCallback, event: QuicRpcStreamEvent) {
    let cb = slot.read().ok().and_then(|guard| guard.clone());
    if let Some(cb) = cb {
        cb(event);
    }
}

pub(crate) fn drain_valid_utf8(pending: &mut Vec<u8>) -> Option<String> {
    if pending.is_empty() {
        return None;
    }
    let mut out = String::new();
    loop {
        if pending.is_empty() {
            break;
        }
        match std::str::from_utf8(pending) {
            Ok(valid) => {
                out.push_str(valid);
                pending.clear();
                break;
            }
            Err(err) => {
                let valid_len = err.valid_up_to();
                if valid_len > 0 {
                    if let Ok(prefix) = std::str::from_utf8(&pending[..valid_len]) {
                        out.push_str(prefix);
                    }
                    pending.drain(..valid_len);
                }
                match err.error_len() {
                    None => break,
                    Some(invalid_len) => {
                        out.push('\u{FFFD}');
                        pending.drain(..invalid_len.min(pending.len()));
                    }
                }
            }
        }
    }
    if out.is_empty() { None } else { Some(out) }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectFileDownloadRequest {
    pub tunnel_key: Option<String>,
    pub remote_host: Option<String>,
    pub path: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    pub dest_path: String,
    #[serde(default = "default_file_priority")]
    pub priority: u8,
}

fn default_file_priority() -> u8 {
    1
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
    pub zero_rtt_attempts: u64,
    pub zero_rtt_accepted: u64,
    pub zero_rtt_prefetch_hits: u64,
    /// ALPN of the live interactive session; `t3-quic/1` has no bulk sidecar, no datagrams and
    /// no per-request routing.
    pub negotiated_alpn: String,
    #[serde(flatten)]
    pub bulk: BulkMetricsSnapshot,
    #[serde(flatten)]
    pub semantic: SemanticMetricsSnapshot,
    #[serde(flatten)]
    pub video: PreviewVideoMetricsSnapshot,
    pub disabled_classes: Vec<String>,
    /// A direct HTTPS/TCP origin forwarder is configured, so traffic keeps flowing while the
    /// QUIC session is down.
    pub direct_fallback_available: bool,
    /// Error from the most recent failed QUIC re-dial, cleared on reconnect.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_reconnect_error: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub history_5m: Vec<TelemetrySample>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub history_1h: Vec<TelemetrySample>,
}

struct SessionHandle {
    tunnel_key: String,
    conn: quinn::Connection,
    is_v2: bool,
    bulk: Option<Arc<BulkPlane>>,
    video_router: Option<Arc<PreviewVideoRouter>>,
    semantic_metrics: Arc<SemanticMetricsAtomic>,
    pooled_channels: SessionPooledChannelMap,
    socket: Arc<AdaptiveRedundancySocket>,
}

enum TunnelActorMsg {
    GetSession {
        force_dial: bool,
        stale_conn_stable_id: Option<usize>,
        reply: oneshot::Sender<Result<SessionHandle, String>>,
    },
    BulkSidecarReady {
        generation: u64,
        plane: Arc<BulkPlane>,
        _dcid_reg: Arc<BulkDcidRegistration>,
    },
    BulkSidecarFailed {
        generation: u64,
    },
    Migrate,
    SetRedundancy(RedundancyMode),
    Shutdown,
}

struct ManagedTunnel {
    remote_host: String,
    result: TunnelEnsureResult,
    actor_tx: mpsc::Sender<TunnelActorMsg>,
    status_rx: watch::Receiver<TunnelStatusSnapshot>,
    bulk_metrics: Arc<BulkMetricsAtomic>,
    semantic_metrics: Arc<SemanticMetricsAtomic>,
    video_metrics: Arc<PreviewVideoMetricsAtomic>,
    telemetry: Arc<TunnelTelemetryHistory>,
    disabled_classes: Arc<DisabledClassesAtomic>,
}

enum ManagerMsg {
    Ensure {
        req: TunnelEnsureRequest,
        reply: oneshot::Sender<Result<TunnelEnsureResult, String>>,
    },
    SpawnCompleted {
        key: String,
        manager_generation: u64,
        outcome: Result<ManagedTunnel, String>,
    },
    GetSession {
        tunnel_key: Option<String>,
        remote_host: Option<String>,
        stale_conn_stable_id: Option<usize>,
        reply: oneshot::Sender<Result<SessionHandle, String>>,
    },
    GetStatuses {
        include_history: bool,
        reply: oneshot::Sender<Vec<TunnelStatusSnapshot>>,
    },
    MigrateAll,
    SetRedundancyMode(RedundancyMode),
    SetDisabledClasses(Vec<String>),
    CloseAll,
}

struct ActiveDownloadGuard {
    map: Arc<std::sync::Mutex<HashMap<String, Arc<DirectDownloadProgress>>>>,
    key: String,
    entry: Arc<DirectDownloadProgress>,
}

impl Drop for ActiveDownloadGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.map.lock()
            && guard
                .get(&self.key)
                .is_some_and(|existing| Arc::ptr_eq(existing, &self.entry))
        {
            guard.remove(&self.key);
        }
    }
}

struct RpcStreamCleanupGuard {
    stream_id: u64,
    lane: RpcLane,
    metrics: Arc<SemanticMetricsAtomic>,
    active_streams: Arc<std::sync::Mutex<HashMap<u64, oneshot::Sender<()>>>>,
}

impl Drop for RpcStreamCleanupGuard {
    fn drop(&mut self) {
        self.metrics.record_rpc_stream_close(self.lane);
        if let Ok(mut guard) = self.active_streams.lock() {
            guard.remove(&self.stream_id);
        }
    }
}

/// Thread-safe, lock-free handle to the in-process QUIC client tunnel manager.
#[derive(Clone)]
pub struct QuicClientManager {
    tx: mpsc::Sender<ManagerMsg>,
    active_downloads: Arc<std::sync::Mutex<HashMap<String, Arc<DirectDownloadProgress>>>>,
    rpc_event_callback: SharedRpcEventCallback,
    next_rpc_stream_id: Arc<AtomicU64>,
    active_rpc_streams: Arc<std::sync::Mutex<HashMap<u64, oneshot::Sender<()>>>>,
    active_pooled_requests: ActivePooledRequestMap,
    profile_store: Arc<TransferProfileStore>,
}

impl QuicClientManager {
    /// Spawn the manager actor on the given Tokio runtime handle.
    pub fn spawn(handle: &tokio::runtime::Handle) -> Self {
        let (tx, rx) = mpsc::channel(128);
        let rpc_event_callback: SharedRpcEventCallback = Arc::new(std::sync::RwLock::new(None));
        let profile_store = Arc::new(TransferProfileStore::default());
        handle.spawn(run_manager_actor(
            tx.clone(),
            rx,
            Arc::clone(&rpc_event_callback),
            Arc::clone(&profile_store),
        ));
        Self {
            tx,
            active_downloads: Arc::new(std::sync::Mutex::new(HashMap::new())),
            rpc_event_callback,
            next_rpc_stream_id: Arc::new(AtomicU64::new(1)),
            active_rpc_streams: Arc::new(std::sync::Mutex::new(HashMap::new())),
            active_pooled_requests: Arc::new(std::sync::Mutex::new(HashMap::new())),
            profile_store,
        }
    }

    pub fn set_rpc_event_callback(&self, cb: Option<RpcEventCallback>) {
        if let Ok(mut guard) = self.rpc_event_callback.write() {
            *guard = cb;
        }
    }

    /// Retrieve and remove the last recorded client transfer profile for `transfer_id`
    /// (populated on both completed and failed Android APK transfers).
    pub fn take_transfer_profile(&self, transfer_id: &str) -> Option<TransferProfile> {
        self.profile_store.take(transfer_id)
    }

    /// Inspect without removing a recorded client transfer profile for `transfer_id`.
    pub fn peek_transfer_profile(&self, transfer_id: &str) -> Option<TransferProfile> {
        self.profile_store.peek(transfer_id)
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
        self.get_statuses_with_options(true).await
    }

    pub async fn get_statuses_with_options(
        &self,
        include_history: bool,
    ) -> Vec<TunnelStatusSnapshot> {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(ManagerMsg::GetStatuses {
                include_history,
                reply: reply_tx,
            })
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

    pub fn set_disabled_classes(&self, classes: Vec<String>) {
        let _ = self.tx.try_send(ManagerMsg::SetDisabledClasses(classes));
    }

    pub fn close_all(&self) {
        if let Ok(mut guard) = self.active_rpc_streams.lock() {
            for (_, cancel_tx) in guard.drain() {
                let _ = cancel_tx.send(());
            }
        }
        let pooled: Vec<(Arc<ClientPooledChannel>, u32)> = self
            .active_pooled_requests
            .lock()
            .map(|mut guard| guard.drain().map(|(_, pair)| pair).collect())
            .unwrap_or_default();
        for (channel, msg_id) in pooled {
            channel.cancel_request(msg_id);
        }
        let _ = self.tx.try_send(ManagerMsg::CloseAll);
    }

    async fn open_pooled_rpc_stream(
        &self,
        req: QuicRpcStreamOpenRequest,
        dispatch: QuicChannelDispatch,
    ) -> Result<u64, String> {
        let affiliation = dispatch.to_affiliation()?;
        let channel_id = dispatch.channel_id;
        let mut session = self
            .resolve_session(Some(req.tunnel_key.clone()), None, None)
            .await?;
        if !session.is_v2 {
            return Err(
                "QUIC tunnel negotiated legacy t3-quic/1 without multi-stream RPC".to_string(),
            );
        }

        let body_bytes = req.body.as_bytes().to_vec();

        // Fast path: reuse an existing live pooled channel stream for this connection generation.
        let cached_channel = session
            .pooled_channels
            .lock()
            .ok()
            .and_then(|guard| guard.get(&channel_id).cloned())
            .filter(|ch| ch.is_alive());

        if let Some(ch) = cached_channel {
            let attempt_stream_id = self.next_rpc_stream_id.fetch_add(1, Ordering::Relaxed);
            match ch
                .send_request(
                    attempt_stream_id,
                    req.lane,
                    dispatch.claim,
                    affiliation.clone(),
                    req.path.clone(),
                    req.headers.clone(),
                    body_bytes.clone(),
                )
                .await
            {
                Ok(()) => return Ok(attempt_stream_id),
                Err(PooledSendError::Local(msg)) => return Err(msg),
                Err(PooledSendError::Transport(_)) => {
                    evict_pooled_channel(&session.pooled_channels, channel_id, &ch);
                }
            }
        }

        // Open a fresh pooled bidi stream on the current session (or reconnect once if stale).
        let (send, recv) = match session.conn.open_bi().await {
            Ok(pair) => pair,
            Err(_) => {
                let stale_id = session.conn.stable_id();
                let refreshed = self
                    .resolve_session(Some(req.tunnel_key.clone()), None, Some(stale_id))
                    .await?;
                if !refreshed.is_v2 {
                    return Err(
                        "QUIC tunnel negotiated legacy t3-quic/1 without multi-stream RPC"
                            .to_string(),
                    );
                }
                session = refreshed;
                session
                    .conn
                    .open_bi()
                    .await
                    .map_err(|e| format!("failed to open pooled QUIC channel stream: {e}"))?
            }
        };

        let fresh = ClientPooledChannel::spawn(
            channel_id,
            send,
            recv,
            session.conn.clone(),
            session.tunnel_key.clone(),
            Arc::clone(&session.pooled_channels),
            Arc::clone(&self.active_pooled_requests),
            Arc::clone(&session.semantic_metrics),
            Arc::clone(&self.rpc_event_callback),
        );

        let selected = {
            let mut duplicate_to_close: Option<Arc<ClientPooledChannel>> = None;
            let winner = if let Ok(mut guard) = session.pooled_channels.lock() {
                if let Some(existing) = guard.get(&channel_id)
                    && existing.is_alive()
                {
                    duplicate_to_close = Some(Arc::clone(&fresh));
                    Arc::clone(existing)
                } else {
                    guard.insert(channel_id, Arc::clone(&fresh));
                    Arc::clone(&fresh)
                }
            } else {
                Arc::clone(&fresh)
            };
            if let Some(dup) = duplicate_to_close {
                dup.shutdown();
            }
            winner
        };

        let fresh_stream_id = self.next_rpc_stream_id.fetch_add(1, Ordering::Relaxed);
        if let Err(err) = selected
            .send_request(
                fresh_stream_id,
                req.lane,
                true,
                affiliation,
                req.path,
                req.headers,
                body_bytes,
            )
            .await
        {
            if matches!(err, PooledSendError::Transport(_)) {
                evict_pooled_channel(&session.pooled_channels, channel_id, &selected);
            }
            return Err(err.into_message());
        }
        Ok(fresh_stream_id)
    }

    /// Open a dedicated logical QUIC bidirectional stream (`STREAM_KIND_RPC_STREAM = 0x07`)
    /// or send on a pooled affiliated channel (`STREAM_KIND_CHANNEL_POOL = 0x0A`) directly on
    /// the live `quinn::Connection`.
    pub async fn open_rpc_stream(&self, mut req: QuicRpcStreamOpenRequest) -> Result<u64, String> {
        if let Some(dispatch) = req.channel.take() {
            return self.open_pooled_rpc_stream(req, dispatch).await;
        }
        let session = self
            .resolve_session(Some(req.tunnel_key.clone()), None, None)
            .await?;
        if !session.is_v2 {
            return Err(
                "QUIC tunnel negotiated legacy t3-quic/1 without multi-stream RPC".to_string(),
            );
        }
        let (mut send, mut recv, active_conn, metrics) = match session.conn.open_bi().await {
            Ok((send, recv)) => (send, recv, session.conn, session.semantic_metrics),
            Err(_) => {
                let stale_id = session.conn.stable_id();
                let refreshed = self
                    .resolve_session(Some(req.tunnel_key.clone()), None, Some(stale_id))
                    .await?;
                if !refreshed.is_v2 {
                    return Err(
                        "QUIC tunnel negotiated legacy t3-quic/1 without multi-stream RPC"
                            .to_string(),
                    );
                }
                let (send, recv) = refreshed
                    .conn
                    .open_bi()
                    .await
                    .map_err(|e| format!("failed to open QUIC RPC stream: {e}"))?;
                (send, recv, refreshed.conn, refreshed.semantic_metrics)
            }
        };

        let lane = req.lane;
        let up_bytes = client_write_rpc_stream_req(
            &mut send,
            lane,
            &req.path,
            &req.headers,
            req.body.as_bytes(),
        )
        .await?;
        metrics.record_rpc_stream_open(lane);
        metrics.record_rpc_bytes(lane, up_bytes, 0);

        let stream_id = self.next_rpc_stream_id.fetch_add(1, Ordering::Relaxed);
        let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();
        if let Ok(mut guard) = self.active_rpc_streams.lock() {
            guard.insert(stream_id, cancel_tx);
        }

        let callback = Arc::clone(&self.rpc_event_callback);
        let active_streams = Arc::clone(&self.active_rpc_streams);
        let tunnel_key = session.tunnel_key;

        tokio::spawn(async move {
            let _guard = RpcStreamCleanupGuard {
                stream_id,
                lane,
                metrics: Arc::clone(&metrics),
                active_streams,
            };

            let head_res = tokio::select! {
                biased;
                _ = &mut cancel_rx => {
                    let _ = send.reset(0u32.into());
                    let _ = recv.stop(0u32.into());
                    return;
                }
                res = client_read_rpc_stream_head(&mut recv) => res,
            };

            let (head, head_bytes) = match head_res {
                Ok(pair) => pair,
                Err(err) => {
                    let msg = err.to_string();
                    emit_rpc_event(
                        &callback,
                        QuicRpcStreamEvent::Error {
                            stream_id,
                            error: msg.clone(),
                            status: None,
                            reclaim_required: None,
                        },
                    );
                    if active_conn.close_reason().is_some() {
                        emit_rpc_event(
                            &callback,
                            QuicRpcStreamEvent::TunnelClosed {
                                tunnel_key,
                                error: Some(msg),
                            },
                        );
                    }
                    return;
                }
            };
            metrics.record_rpc_bytes(lane, 0, head_bytes);
            emit_rpc_event(
                &callback,
                QuicRpcStreamEvent::Open {
                    stream_id,
                    status: head.status,
                    headers: head.headers,
                },
            );

            let mut pending_utf8 = Vec::<u8>::new();
            loop {
                let chunk_res = tokio::select! {
                    biased;
                    _ = &mut cancel_rx => {
                        let _ = send.reset(0u32.into());
                        let _ = recv.stop(0u32.into());
                        return;
                    }
                    res = client_read_rpc_stream_chunk(&mut recv) => res,
                };
                match chunk_res {
                    Ok(Some(chunk)) => {
                        metrics.record_rpc_bytes(lane, 0, 4 + chunk.len() as u64);
                        pending_utf8.extend_from_slice(&chunk);
                        if let Some(text) = drain_valid_utf8(&mut pending_utf8) {
                            emit_rpc_event(
                                &callback,
                                QuicRpcStreamEvent::Data {
                                    stream_id,
                                    data: text,
                                },
                            );
                        }
                    }
                    Ok(None) => {
                        if !pending_utf8.is_empty() {
                            let tail = String::from_utf8_lossy(&pending_utf8).into_owned();
                            emit_rpc_event(
                                &callback,
                                QuicRpcStreamEvent::Data {
                                    stream_id,
                                    data: tail,
                                },
                            );
                        }
                        emit_rpc_event(&callback, QuicRpcStreamEvent::End { stream_id });
                        return;
                    }
                    Err(err) => {
                        let msg = err.to_string();
                        emit_rpc_event(
                            &callback,
                            QuicRpcStreamEvent::Error {
                                stream_id,
                                error: msg.clone(),
                                status: None,
                                reclaim_required: None,
                            },
                        );
                        if active_conn.close_reason().is_some() {
                            emit_rpc_event(
                                &callback,
                                QuicRpcStreamEvent::TunnelClosed {
                                    tunnel_key,
                                    error: Some(msg),
                                },
                            );
                        }
                        return;
                    }
                }
            }
        });

        Ok(stream_id)
    }

    /// Immediately cancel an active QUIC RPC stream, sending `FRAME_CANCEL` on pooled channels
    /// or resetting the QUIC stream for legacy `0x07` streams so the server aborts only that fiber.
    pub fn close_rpc_stream(&self, stream_id: u64) {
        let pooled = self
            .active_pooled_requests
            .lock()
            .ok()
            .and_then(|mut guard| guard.remove(&stream_id));
        if let Some((channel, msg_id)) = pooled {
            channel.cancel_request(msg_id);
            return;
        }
        let cancel_tx = self
            .active_rpc_streams
            .lock()
            .ok()
            .and_then(|mut guard| guard.remove(&stream_id));
        if let Some(tx) = cancel_tx {
            let _ = tx.send(());
        }
    }

    async fn resolve_session(
        &self,
        tunnel_key: Option<String>,
        remote_host: Option<String>,
        stale_conn_stable_id: Option<usize>,
    ) -> Result<SessionHandle, String> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(ManagerMsg::GetSession {
                tunnel_key,
                remote_host,
                stale_conn_stable_id,
                reply: reply_tx,
            })
            .await
            .map_err(|_| "QUIC manager closed".to_string())?;
        reply_rx
            .await
            .map_err(|_| "QUIC manager dropped reply".to_string())?
    }

    async fn resolve_bulk_session(
        &self,
        tunnel_key: Option<String>,
        remote_host: Option<String>,
        op_name: &str,
    ) -> Result<
        (
            quinn::Connection,
            Arc<BulkPlane>,
            Arc<SemanticMetricsAtomic>,
            Arc<AdaptiveRedundancySocket>,
        ),
        String,
    > {
        let deadline = tokio::time::Instant::now() + BULK_SIDECAR_CONNECT_TIMEOUT;
        loop {
            let session = self
                .resolve_session(tunnel_key.clone(), remote_host.clone(), None)
                .await?;
            if let Some(bulk) = session.bulk.filter(|b| b.is_alive()) {
                return Ok((
                    session.conn,
                    bulk,
                    session.semantic_metrics,
                    session.socket,
                ));
            }
            if !session.is_v2 {
                return Err(format!(
                    "QUIC tunnel is using legacy t3-quic/1 without bulk sidecar for {op_name}"
                ));
            }
            if session.conn.close_reason().is_some() || tokio::time::Instant::now() >= deadline {
                return Err(format!("QUIC bulk sidecar is not ready for {op_name}"));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Query live byte progress for an in-flight `download_file_to_path` targeting `dest_path`.
    pub fn get_download_progress(&self, dest_path: &str) -> Option<DirectDownloadProgressSnapshot> {
        let guard = self.active_downloads.lock().ok()?;
        guard.get(dest_path).map(|p| p.snapshot())
    }

    /// Download a remote T3 HTTP resource directly to a local file via `quinn_bulk::FileBulkReceiver`
    /// with zero intermediate HTTP loopback copies and whole-file BLAKE3 verification.
    pub async fn download_file_to_path(
        &self,
        req: DirectFileDownloadRequest,
    ) -> Result<DirectFileDownloadResult, String> {
        let progress = Arc::new(DirectDownloadProgress::default());
        if let Ok(mut guard) = self.active_downloads.lock() {
            guard.insert(req.dest_path.clone(), Arc::clone(&progress));
        }
        let _guard = ActiveDownloadGuard {
            map: Arc::clone(&self.active_downloads),
            key: req.dest_path.clone(),
            entry: Arc::clone(&progress),
        };
        let (conn, bulk, semantic_metrics, socket) = self
            .resolve_bulk_session(req.tunnel_key, req.remote_host, "direct file download")
            .await?;
        let dest = PathBuf::from(&req.dest_path);
        let result = client_download_file_to_path(
            &conn,
            &bulk,
            req.path,
            req.headers,
            &dest,
            BulkPriority(req.priority.min(2)),
            DirectFileDownloadOptions {
                progress: Some(progress),
                socket: Some(socket),
                profile_store: Some(Arc::clone(&self.profile_store)),
            },
        )
        .await?;
        semantic_metrics.record_bytes(TransportClass::BulkFile, 0, result.bytes_written);
        Ok(result)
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

fn negotiated_alpn(conn: &quinn::Connection) -> String {
    conn.handshake_data()
        .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|h| h.protocol)
        .and_then(|p| String::from_utf8(p).ok())
        .unwrap_or_default()
}

fn is_v2_connection(conn: &quinn::Connection) -> bool {
    let proto = conn
        .handshake_data()
        .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|h| h.protocol);
    match proto.as_deref() {
        Some(p) if p == LEGACY_ALPN.as_bytes() => false,
        Some(_) => true,
        None => false,
    }
}

#[derive(Clone)]
struct TunnelTicketStore {
    interactive_tls: Arc<rustls::ClientConfig>,
    bulk_tls: Arc<rustls::ClientConfig>,
    known_v2: Arc<AtomicBool>,
}

impl TunnelTicketStore {
    fn new(expected_fp: [u8; 32], alpn: &str) -> Result<Self, String> {
        Ok(Self {
            interactive_tls: build_interactive_client_tls(expected_fp, alpn)?,
            bulk_tls: build_bulk_client_tls(expected_fp)?,
            known_v2: Arc::new(AtomicBool::new(false)),
        })
    }
}

struct DialInteractiveOutcome {
    conn: quinn::Connection,
    pre_registered_bulk: Option<([u8; 16], usize)>,
}

#[allow(clippy::too_many_arguments)]
async fn dial_interactive_connection(
    endpoint: &quinn::Endpoint,
    remote_addr: SocketAddr,
    timeout: Duration,
    known_v2: bool,
    prefetch_paths: &[String],
    prefetch_cache: &ReconnectPrefetchCache,
    zero_rtt_attempts: &AtomicU64,
    zero_rtt_accepted_counter: &AtomicU64,
) -> Result<DialInteractiveOutcome, String> {
    let connecting = endpoint
        .connect(remote_addr, "t3-quic.local")
        .map_err(|e| format!("QUIC connect setup error: {e}"))?;
    match connecting.into_0rtt() {
        // Send strictly read-only reconnect prefetch + idempotent bulk session registration in
        // Flight 1 (0-RTT), while still waiting for `zero_rtt_accepted` within `timeout` so a
        // dead/rebooted host fails quickly instead of hanging requests until the 120 s idle
        // timeout. When the server is alive, both handshake confirmation and the prefetched
        // discovery response return together in 1 RTT.
        Ok((conn, zero_rtt_accepted)) => {
            zero_rtt_attempts.fetch_add(1, Ordering::Relaxed);
            let mut bulk_sid_sent: Option<[u8; 16]> = None;
            let prefetch_recv = if known_v2 {
                let mut sid = [0u8; 16];
                rand::rng().fill_bytes(&mut sid);
                let req = ReconnectPrefetchRequest {
                    paths: prefetch_paths.to_vec(),
                    bulk_session_id: Some(sid),
                    bulk_requested_depth: DEFAULT_BULK_PIPELINE_DEPTH as u8,
                };
                match client_write_reconnect_prefetch(&conn, &req).await {
                    Ok(recv) => {
                        bulk_sid_sent = Some(sid);
                        Some(recv)
                    }
                    Err(_) => None,
                }
            } else {
                None
            };

            match tokio::time::timeout(timeout, zero_rtt_accepted).await {
                Ok(accepted) => match conn.close_reason() {
                    Some(reason) => {
                        Err(format!("QUIC handshake to {remote_addr} failed: {reason}"))
                    }
                    None => {
                        let mut pre_registered_bulk = None;
                        if accepted {
                            zero_rtt_accepted_counter.fetch_add(1, Ordering::Relaxed);
                            if let Some(recv) = prefetch_recv
                                && let Ok(Ok(resp)) = tokio::time::timeout(
                                    timeout.min(Duration::from_millis(800)),
                                    client_read_reconnect_prefetch(recv),
                                )
                                .await
                            {
                                prefetch_cache.store_items(resp.items);
                                if let (Some(sid), Some(max_depth)) =
                                    (bulk_sid_sent, resp.bulk_max_depth)
                                {
                                    pre_registered_bulk = Some((
                                        sid,
                                        usize::from(max_depth)
                                            .clamp(1, DEFAULT_BULK_PIPELINE_DEPTH),
                                    ));
                                }
                            }
                        }
                        Ok(DialInteractiveOutcome {
                            conn,
                            pre_registered_bulk,
                        })
                    }
                },
                Err(_) => {
                    conn.close(0u32.into(), b"handshake timeout");
                    Err(format!(
                        "QUIC handshake to {remote_addr} timed out after {}ms",
                        timeout.as_millis()
                    ))
                }
            }
        }
        Err(connecting) => {
            let conn = tokio::time::timeout(timeout, connecting)
                .await
                .map_err(|_| {
                    format!(
                        "QUIC handshake to {remote_addr} timed out after {}ms",
                        timeout.as_millis()
                    )
                })?
                .map_err(|e| format!("QUIC handshake to {remote_addr} failed: {e}"))?;
            Ok(DialInteractiveOutcome {
                conn,
                pre_registered_bulk: None,
            })
        }
    }
}

/// Establish the `t3-quic-bulk/1` sidecar on the same `quinn::Endpoint` and bind it to
/// the interactive `t3-quic/2` connection via `STREAM_KIND_CONTROL` (or reuse the session id
/// already registered in interactive 0-RTT).
#[allow(clippy::too_many_arguments)]
async fn establish_bulk_sidecar(
    endpoint: quinn::Endpoint,
    interactive_conn: quinn::Connection,
    socket: Arc<AdaptiveRedundancySocket>,
    remote_addr: SocketAddr,
    bulk_metrics: Arc<BulkMetricsAtomic>,
    bulk_tls: Arc<rustls::ClientConfig>,
    pre_registered_bulk: Option<([u8; 16], usize)>,
) -> Result<(Arc<BulkPlane>, Arc<BulkDcidRegistration>), String> {
    let (session_id, server_max_depth) = if let Some((sid, max_depth)) = pre_registered_bulk {
        (sid, max_depth.clamp(1, DEFAULT_BULK_PIPELINE_DEPTH))
    } else {
        let mut sid = [0u8; 16];
        rand::rng().fill_bytes(&mut sid);
        let requested_depth = DEFAULT_BULK_PIPELINE_DEPTH as u8;

        // 1. Register session_id on the interactive connection's control stream.
        let (mut ctrl_tx, mut ctrl_rx) =
            tokio::time::timeout(BULK_SIDECAR_CONNECT_TIMEOUT, interactive_conn.open_bi())
                .await
                .map_err(|_| "timed out opening interactive control stream".to_string())?
                .map_err(|e| format!("failed opening interactive control stream: {e}"))?;
        let mut reg_msg = [0u8; 18];
        reg_msg[0] = STREAM_KIND_CONTROL;
        reg_msg[1..17].copy_from_slice(&sid);
        reg_msg[17] = requested_depth;
        ctrl_tx
            .write_all(&reg_msg)
            .await
            .map_err(|e| format!("failed writing control bind msg: {e}"))?;
        ctrl_tx
            .finish()
            .map_err(|e| format!("failed finishing control bind msg: {e}"))?;

        let mut ack = [0u8; 1];
        tokio::time::timeout(BULK_SIDECAR_CONNECT_TIMEOUT, ctrl_rx.read_exact(&mut ack))
            .await
            .map_err(|_| "timed out awaiting control bind ack".to_string())?
            .map_err(|e| format!("failed reading control bind ack: {e}"))?;
        let max_depth = usize::from(ack[0]).clamp(1, DEFAULT_BULK_PIPELINE_DEPTH);
        (sid, max_depth)
    };

    // 2. Dial `t3-quic-bulk/1` on the exact same QUIC endpoint and UDP port, using 0-RTT when a
    //    session ticket is cached so the idempotent bind request travels in Flight 1.
    let rtt_hint = interactive_conn.rtt().max(Duration::from_millis(10));
    let (bulk_cfg, cc_bridge, dcid_reg) = build_bulk_client_config(bulk_tls, rtt_hint, &socket)?;
    let connecting = endpoint
        .connect_with(bulk_cfg, remote_addr, "t3-quic.local")
        .map_err(|e| format!("bulk sidecar connect setup error: {e}"))?;

    let (bulk_conn, negotiated_depth) = match connecting.into_0rtt() {
        Ok((bulk_conn, zero_rtt_accepted)) => {
            let sent_early =
                client_send_bulk_bind_req(&bulk_conn, session_id, server_max_depth as u8)
                    .await
                    .is_ok();
            match tokio::time::timeout(BULK_SIDECAR_CONNECT_TIMEOUT, zero_rtt_accepted).await {
                Ok(accepted) => {
                    if let Some(reason) = bulk_conn.close_reason() {
                        return Err(format!("bulk sidecar handshake failed: {reason}"));
                    }
                    let depth = if accepted && sent_early {
                        client_recv_bulk_bind_ack(&bulk_conn).await?
                    } else {
                        client_bind_bulk_sidecar(&bulk_conn, session_id, server_max_depth as u8)
                            .await?
                    };
                    (bulk_conn, depth)
                }
                Err(_) => {
                    bulk_conn.close(0u32.into(), b"bulk handshake timeout");
                    return Err("bulk sidecar handshake timed out".to_string());
                }
            }
        }
        Err(connecting) => {
            let bulk_conn = tokio::time::timeout(BULK_SIDECAR_CONNECT_TIMEOUT, connecting)
                .await
                .map_err(|_| "bulk sidecar handshake timed out".to_string())?
                .map_err(|e| format!("bulk sidecar handshake failed: {e}"))?;
            let depth =
                client_bind_bulk_sidecar(&bulk_conn, session_id, server_max_depth as u8).await?;
            (bulk_conn, depth)
        }
    };

    let plane = Arc::new(BulkPlane::new_client(
        bulk_conn,
        Some(cc_bridge),
        rtt_hint,
        negotiated_depth,
        bulk_metrics,
    ));
    Ok((plane, dcid_reg))
}

async fn spawn_tunnel(
    req: TunnelEnsureRequest,
    key: String,
    default_mode: RedundancyMode,
    disabled_classes: Arc<DisabledClassesAtomic>,
    ticket_store: TunnelTicketStore,
    rpc_event_callback: SharedRpcEventCallback,
    profile_store: Arc<TransferProfileStore>,
) -> Result<ManagedTunnel, String> {
    let direct_fallback_addr = req
        .direct_fallback_addr
        .as_deref()
        .and_then(|raw| raw.parse::<SocketAddr>().ok());
    let mode = req.redundancy_mode.unwrap_or(default_mode);
    let connect_timeout = Duration::from_millis(
        req.connect_timeout_ms
            .unwrap_or(DEFAULT_CONNECT_TIMEOUT_MS)
            .max(500),
    );
    let remote_target = format_remote_target(&req.remote_host, req.quic_port);
    let remote_addr = resolve_remote_addr(&remote_target).await?;

    let bulk_tls = Arc::clone(&ticket_store.bulk_tls);
    let client_cfg = build_interactive_client_config(Arc::clone(&ticket_store.interactive_tls))?;
    let bind_udp = unspecified_for(remote_addr);
    let initial_socket = AdaptiveRedundancySocket::bind(bind_udp, client_redundancy_config(mode))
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

    let prefetch_cache = Arc::new(ReconnectPrefetchCache::default());
    let zero_rtt_attempts = Arc::new(AtomicU64::new(0));
    let zero_rtt_accepted = Arc::new(AtomicU64::new(0));
    let prefetch_paths = req.prefetch_paths.clone();

    let initial_dial = dial_interactive_connection(
        &endpoint,
        remote_addr,
        connect_timeout,
        ticket_store.known_v2.load(Ordering::Relaxed),
        &prefetch_paths,
        &prefetch_cache,
        &zero_rtt_attempts,
        &zero_rtt_accepted,
    )
    .await?;
    let initial_conn = initial_dial.conn;
    let initial_is_v2 = is_v2_connection(&initial_conn);
    if initial_is_v2 {
        ticket_store.known_v2.store(true, Ordering::Relaxed);
    }
    let initial_rtt_ms = initial_conn.rtt().as_secs_f64() * 1000.0;
    let initial_factor = initial_socket.redundancy_factor();
    let bulk_metrics = Arc::new(BulkMetricsAtomic::default());
    let semantic_metrics = Arc::new(SemanticMetricsAtomic::default());
    let video_metrics = Arc::new(PreviewVideoMetricsAtomic::default());
    let telemetry = Arc::new(TunnelTelemetryHistory::new());
    let initial_video_router = if initial_is_v2 && initial_conn.max_datagram_size().is_some() {
        Some(PreviewVideoRouter::spawn(initial_conn.clone()))
    } else {
        None
    };

    let (actor_tx, mut actor_rx) = mpsc::channel::<TunnelActorMsg>(256);

    // Spawn the v2 bulk sidecar without blocking high-RTT ensure_tunnel calls: on low-RTT links
    // (<80 ms) wait up to 1.5s inline so LAN/local tests see bulk_sidecar=true immediately; on
    // WAN links return right after interactive QUIC connects while the sidecar finishes in the
    // background without cancelling its in-flight handshake.
    let (initial_bulk, initial_dcid_reg, initial_bulk_inflight) = if initial_is_v2 {
        let (bulk_init_tx, bulk_init_rx) =
            oneshot::channel::<Option<(Arc<BulkPlane>, Arc<BulkDcidRegistration>)>>();
        let bg_ep = endpoint.clone();
        let bg_conn = initial_conn.clone();
        let bg_sock = Arc::clone(&initial_socket);
        let bg_metrics = Arc::clone(&bulk_metrics);
        let bg_tls = Arc::clone(&bulk_tls);
        let bg_actor_tx = actor_tx.clone();
        let pre_registered = initial_dial.pre_registered_bulk;
        tokio::spawn(async move {
            match establish_bulk_sidecar(
                bg_ep,
                bg_conn,
                bg_sock,
                remote_addr,
                bg_metrics,
                bg_tls,
                pre_registered,
            )
            .await
            {
                Ok((plane, reg)) => {
                    if let Err(Some((plane, reg))) = bulk_init_tx.send(Some((plane, reg))) {
                        let _ = bg_actor_tx
                            .send(TunnelActorMsg::BulkSidecarReady {
                                generation: 1,
                                plane,
                                _dcid_reg: reg,
                            })
                            .await;
                    }
                }
                Err(_) => {
                    if bulk_init_tx.send(None).is_err() {
                        let _ = bg_actor_tx
                            .send(TunnelActorMsg::BulkSidecarFailed { generation: 1 })
                            .await;
                    }
                }
            }
        });
        let inline_budget = if initial_rtt_ms < 80.0 {
            Duration::from_millis(1_500)
        } else {
            Duration::from_millis(50)
        };
        match tokio::time::timeout(inline_budget, bulk_init_rx).await {
            Ok(Ok(Some((plane, reg)))) => (Some(plane), Some(reg), false),
            Ok(Ok(None)) | Ok(Err(_)) => (None, None, false),
            Err(_) => (None, None, true),
        }
    } else {
        (None, None, false)
    };

    let tcp_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| format!("failed to bind local loopback TCP listener: {e}"))?;
    let bound_tcp = tcp_listener
        .local_addr()
        .map_err(|e| format!("failed to query local loopback TCP addr: {e}"))?;

    let local_http_base_url = format!("http://127.0.0.1:{}", bound_tcp.port());
    let local_ws_base_url = format!("ws://127.0.0.1:{}", bound_tcp.port());

    let bulk_ready_now = initial_bulk.as_ref().is_some_and(|b| b.is_alive());
    let bulk_depth_now = initial_bulk
        .as_ref()
        .map(|b| b.pipeline_depth() as u32)
        .unwrap_or(0);

    let result = TunnelEnsureResult {
        tunnel_key: key.clone(),
        local_http_base_url: local_http_base_url.clone(),
        local_ws_base_url,
        remote_addr: remote_addr.to_string(),
        rtt_ms: initial_rtt_ms,
        redundancy_factor: initial_factor,
        bulk_sidecar: bulk_ready_now,
        bulk_pipeline_depth: bulk_depth_now,
        negotiated_alpn: negotiated_alpn(&initial_conn),
        quic_channel_pool: initial_is_v2,
    };

    let initial_bulk_snap = bulk_metrics.snapshot(bulk_ready_now, bulk_depth_now as usize);
    let initial_sem_snap = semantic_metrics.snapshot();
    let initial_video_snap = video_metrics.snapshot();
    telemetry.record(TelemetryRawCounters {
        connected: true,
        rtt_ms: initial_rtt_ms,
        loss_pct: 0.0,
        redundancy_factor: u32::from(initial_factor),
        bulk_goodput_mbps: initial_bulk_snap.bulk_goodput_mbps,
        bulk_bytes_total: initial_bulk_snap.bulk_bytes_sent + initial_bulk_snap.bulk_bytes_received,
        bulk_transfers_total: initial_bulk_snap.bulk_transfers_sent
            + initial_bulk_snap.bulk_transfers_received,
        streams_control: initial_sem_snap.streams_control,
        streams_terminal: initial_sem_snap.streams_terminal,
        streams_realtime_audio: initial_sem_snap.streams_realtime_audio,
        streams_realtime_media: initial_sem_snap.streams_realtime_media,
        streams_preview_tunnel: initial_sem_snap.streams_preview_tunnel,
        bytes_up_total: initial_sem_snap.bytes_up,
        bytes_down_total: initial_sem_snap.bytes_down,
        class_bytes_total: initial_sem_snap.class_bytes(),
        video_frames_delivered: initial_video_snap.video_frames_delivered,
        video_frames_dropped: initial_video_snap.video_frames_dropped,
        video_fec_recovered: initial_video_snap.video_fec_recovered,
    });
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
        zero_rtt_attempts: zero_rtt_attempts.load(Ordering::Relaxed),
        zero_rtt_accepted: zero_rtt_accepted.load(Ordering::Relaxed),
        zero_rtt_prefetch_hits: prefetch_cache.hits(),
        negotiated_alpn: negotiated_alpn(&initial_conn),
        bulk: initial_bulk_snap,
        semantic: initial_sem_snap,
        video: initial_video_snap,
        disabled_classes: disabled_classes.as_names(),
        direct_fallback_available: direct_fallback_addr.is_some(),
        last_reconnect_error: None,
        history_5m: Vec::new(),
        history_1h: Vec::new(),
    };

    let (status_tx, status_rx) = watch::channel(initial_status);

    // Local loopback TCP accept loop dispatching HTTP/1.1 requests onto v2 interactive+bulk
    // or legacy raw TCP streams.
    let accept_actor_tx = actor_tx.clone();
    let accept_semantic_metrics = Arc::clone(&semantic_metrics);
    let accept_video_metrics = Arc::clone(&video_metrics);
    let accept_disabled_classes = Arc::clone(&disabled_classes);
    let accept_prefetch_cache = Arc::clone(&prefetch_cache);
    let accept_profile_store = Arc::clone(&profile_store);
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _peer)) = tcp_listener.accept().await else {
                break;
            };
            let tx = accept_actor_tx.clone();
            let sem = Arc::clone(&accept_semantic_metrics);
            let vid = Arc::clone(&accept_video_metrics);
            let dis = Arc::clone(&accept_disabled_classes);
            let pcache = Arc::clone(&accept_prefetch_cache);
            let pstore = Arc::clone(&accept_profile_store);
            tokio::spawn(async move {
                let (reply_tx, reply_rx) = oneshot::channel();
                if tx
                    .send(TunnelActorMsg::GetSession {
                        force_dial: false,
                        stale_conn_stable_id: None,
                        reply: reply_tx,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
                let session = match reply_rx.await {
                    Ok(Ok(session)) => session,
                    _ => {
                        // QUIC is down (server restarted without a bridge, UDP blocked, or
                        // reconnect backing off). Keep the app online over direct HTTPS.
                        if let Some(fallback_addr) = direct_fallback_addr {
                            sem.record_direct_fallback();
                            bridge_tcp_to_direct(fallback_addr, tcp).await;
                        }
                        return;
                    }
                };
                if session.is_v2 {
                    let refresh_tx = tx.clone();
                    let refresh_session: SessionRefreshFn = Box::new(move |stale_id| {
                        Box::pin(async move {
                            let (r_tx, r_rx) = oneshot::channel();
                            if refresh_tx
                                .send(TunnelActorMsg::GetSession {
                                    force_dial: false,
                                    stale_conn_stable_id: Some(stale_id),
                                    reply: r_tx,
                                })
                                .await
                                .is_err()
                            {
                                return None;
                            }
                            r_rx.await.ok()?.ok().map(|s| QuicClientSession {
                                conn: s.conn,
                                is_v2: s.is_v2,
                                bulk: s.bulk,
                                video_router: s.video_router,
                                socket: Some(s.socket),
                            })
                        })
                    });
                    handle_client_tcp_v2(
                        session.conn,
                        session.bulk,
                        sem,
                        session.video_router,
                        vid,
                        dis,
                        direct_fallback_addr,
                        Some(pcache),
                        Some(refresh_session),
                        Some(session.socket),
                        Some(pstore),
                        tcp,
                    )
                    .await;
                } else {
                    let opened = match session.conn.open_bi().await {
                        Ok(streams) => Some(streams),
                        Err(_) => {
                            let (r_tx, r_rx) = oneshot::channel();
                            if tx
                                .send(TunnelActorMsg::GetSession {
                                    force_dial: false,
                                    stale_conn_stable_id: Some(session.conn.stable_id()),
                                    reply: r_tx,
                                })
                                .await
                                .is_ok()
                                && let Ok(Ok(refreshed)) = r_rx.await
                            {
                                refreshed.conn.open_bi().await.ok()
                            } else {
                                None
                            }
                        }
                    };
                    if let Some((send, recv)) = opened {
                        sem.record_stream(TransportClass::Control);
                        bridge_quic_and_tcp_metered(send, recv, tcp, sem, TransportClass::Control)
                            .await;
                    } else if let Some(fallback_addr) = direct_fallback_addr {
                        sem.record_direct_fallback();
                        bridge_tcp_to_direct(fallback_addr, tcp).await;
                    }
                }
            });
        }
    });

    let remote_host_norm = req.remote_host.trim().to_ascii_lowercase();
    // Single-owner per-tunnel actor managing interactive + bulk lifecycle, handover migration,
    // stall watchdog, and live status publishing.
    let actor_tx_bg = actor_tx.clone();
    let actor_bulk_metrics = Arc::clone(&bulk_metrics);
    let actor_semantic_metrics = Arc::clone(&semantic_metrics);
    let actor_video_metrics = Arc::clone(&video_metrics);
    let actor_telemetry = Arc::clone(&telemetry);
    let actor_disabled_classes = Arc::clone(&disabled_classes);
    let actor_prefetch_cache = Arc::clone(&prefetch_cache);
    let actor_zero_rtt_attempts = Arc::clone(&zero_rtt_attempts);
    let actor_zero_rtt_accepted = Arc::clone(&zero_rtt_accepted);
    let actor_bulk_tls = Arc::clone(&bulk_tls);
    let actor_known_v2 = Arc::clone(&ticket_store.known_v2);
    tokio::spawn(async move {
        let mut current_socket = initial_socket;
        let mut current_conn = initial_conn;
        let mut current_is_v2 = initial_is_v2;
        let mut current_bulk = initial_bulk;
        let mut current_video_router = initial_video_router;
        let mut current_pooled_channels: SessionPooledChannelMap =
            Arc::new(std::sync::Mutex::new(HashMap::new()));
        let mut _current_dcid_reg = initial_dcid_reg;
        let mut current_remote = remote_addr;
        let mut session_gen: u64 = 1;
        let mut bulk_dial_inflight = initial_bulk_inflight;

        let mut last_route_ip: Option<IpAddr> = probe_route_local_ip(current_remote);
        let mut feeder_handle =
            spawn_quinn_loss_feeder(current_conn.clone(), Arc::clone(&current_socket));

        let reconnects = AtomicU64::new(0);
        let migrations = AtomicU64::new(0);
        let mut reconnect_backoff = Duration::ZERO;
        let mut next_reconnect_at: Option<tokio::time::Instant> = None;
        let mut last_reconnect_error: Option<String> = None;
        let path_silence_limit = Duration::from_millis(
            req.path_silence_fallback_ms
                .unwrap_or(DEFAULT_PATH_SILENCE_FALLBACK_MS)
                .max(1_000),
        );
        let mut last_rx_at = tokio::time::Instant::now();

        let initial_stats = current_conn.stats();
        let mut prev_rx_datagrams = initial_stats.udp_rx.datagrams;
        let mut prev_lost_packets = initial_stats.path.lost_packets;
        let mut stall_ticks: u32 = 0;

        let mut handover_ticker = tokio::time::interval(HANDOVER_POLL_INTERVAL);
        handover_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut telemetry_ticker = tokio::time::interval(Duration::from_secs(2));
        telemetry_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let spawn_bulk_redial =
            |ep: &quinn::Endpoint,
             conn: &quinn::Connection,
             sock: &Arc<AdaptiveRedundancySocket>,
             remote: SocketAddr,
             generation: u64,
             tx: &mpsc::Sender<TunnelActorMsg>,
             metrics: &Arc<BulkMetricsAtomic>,
             pre_registered: Option<([u8; 16], usize)>| {
                let ep = ep.clone();
                let conn = conn.clone();
                let sock = Arc::clone(sock);
                let tx = tx.clone();
                let metrics = Arc::clone(metrics);
                let b_tls = Arc::clone(&actor_bulk_tls);
                tokio::spawn(async move {
                    match establish_bulk_sidecar(
                        ep,
                        conn,
                        sock,
                        remote,
                        metrics,
                        b_tls,
                        pre_registered,
                    )
                    .await
                    {
                        Ok((plane, reg)) => {
                            let _ = tx
                                .send(TunnelActorMsg::BulkSidecarReady {
                                    generation,
                                    plane,
                                    _dcid_reg: reg,
                                })
                                .await;
                        }
                        Err(_) => {
                            let _ = tx
                                .send(TunnelActorMsg::BulkSidecarFailed { generation })
                                .await;
                        }
                    }
                });
            };

        // If initial v2 bulk sidecar failed inline (not already in flight), retry in background.
        if current_is_v2 && current_bulk.is_none() && !bulk_dial_inflight {
            bulk_dial_inflight = true;
            spawn_bulk_redial(
                &endpoint,
                &current_conn,
                &current_socket,
                current_remote,
                session_gen,
                &actor_tx_bg,
                &actor_bulk_metrics,
                None,
            );
        }

        let do_migrate = |ep: &quinn::Endpoint,
                          remote: SocketAddr,
                          sock: &mut Arc<AdaptiveRedundancySocket>,
                          conn: &quinn::Connection,
                          feeder: &mut tokio::task::JoinHandle<()>,
                          mig_counter: &AtomicU64| {
            let bind_addr = unspecified_for(remote);
            // migrate_adaptive_endpoint preserves bulk_dcid_table() and migrates BOTH the
            // interactive and bulk sidecar connections on the shared Endpoint!
            if let Ok(new_sock) = migrate_adaptive_endpoint(ep, bind_addr, sock) {
                feeder.abort();
                *sock = new_sock;
                *feeder = spawn_quinn_loss_feeder(conn.clone(), Arc::clone(sock));
                mig_counter.fetch_add(1, Ordering::Relaxed);
            }
        };

        let mut was_connected = true;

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
                        last_rx_at = tokio::time::Instant::now();
                    } else if lost_increased {
                        stall_ticks = stall_ticks.saturating_add(1);
                    }

                    let path_stalled = stall_ticks >= STALL_CONSECUTIVE_LOSS_TICKS;
                    let alive = current_conn.close_reason().is_none();
                    let connected = alive && last_rx_at.elapsed() < path_silence_limit;
                    if was_connected && !connected {
                        emit_rpc_event(
                            &rpc_event_callback,
                            QuicRpcStreamEvent::TunnelClosed {
                                tunnel_key: key.clone(),
                                error: last_reconnect_error.clone().or_else(|| {
                                    current_conn.close_reason().map(|r| r.to_string())
                                }),
                            },
                        );
                    }
                    was_connected = connected;

                    // Heal a dead session on our own once the backoff expires, so traffic moves
                    // back from the direct HTTPS fallback to QUIC without waiting for a request.
                    if !connected
                        && next_reconnect_at.is_none_or(|at| tokio::time::Instant::now() >= at)
                    {
                        let tx = actor_tx_bg.clone();
                        tokio::spawn(async move {
                            let (probe_tx, probe_rx) = oneshot::channel();
                            if tx
                                .send(TunnelActorMsg::GetSession {
                                    force_dial: false,
                                    stale_conn_stable_id: None,
                                    reply: probe_tx,
                                })
                                .await
                                .is_ok()
                            {
                                let _ = probe_rx.await;
                            }
                        });
                    }

                    if alive && (route_changed || path_stalled) {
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

                    // 3. Heal bulk sidecar in background if it dropped while interactive is live.
                    let bulk_alive = current_bulk.as_ref().is_some_and(|b| b.is_alive());
                    if !bulk_alive && current_bulk.is_some() {
                        current_bulk = None;
                        _current_dcid_reg = None;
                        bulk_dial_inflight = false;
                    }
                    if alive && current_is_v2 && current_bulk.is_none() && !bulk_dial_inflight {
                        bulk_dial_inflight = true;
                        spawn_bulk_redial(
                            &endpoint,
                            &current_conn,
                            &current_socket,
                            current_remote,
                            session_gen,
                            &actor_tx_bg,
                            &actor_bulk_metrics,
                            None,
                        );
                    }

                    // 4. Publish fresh combined flaky + bulk metrics snapshot.
                    let m: FlakyMetrics = current_socket.metrics();
                    let rtt_ms = if m.srtt_ms > 0.0 {
                        m.srtt_ms
                    } else {
                        current_conn.rtt().as_secs_f64() * 1000.0
                    };
                    let bulk_snap = match current_bulk.as_ref() {
                        Some(plane) => plane.metrics(),
                        None => actor_bulk_metrics.snapshot(false, 0),
                    };
                    let sem_snap = actor_semantic_metrics.snapshot();
                    let video_snap = actor_video_metrics.snapshot();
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
                        zero_rtt_attempts: actor_zero_rtt_attempts.load(Ordering::Relaxed),
                        zero_rtt_accepted: actor_zero_rtt_accepted.load(Ordering::Relaxed),
                        zero_rtt_prefetch_hits: actor_prefetch_cache.hits(),
                        negotiated_alpn: negotiated_alpn(&current_conn),
                        bulk: bulk_snap,
                        semantic: sem_snap,
                        video: video_snap,
                        disabled_classes: actor_disabled_classes.as_names(),
                        direct_fallback_available: direct_fallback_addr.is_some(),
                        last_reconnect_error: last_reconnect_error.clone(),
                        history_5m: Vec::new(),
                        history_1h: Vec::new(),
                    });
                }
                _ = telemetry_ticker.tick() => {
                    let connected = current_conn.close_reason().is_none()
                        && last_rx_at.elapsed() < path_silence_limit;
                    let m: FlakyMetrics = current_socket.metrics();
                    let rtt_ms = if m.srtt_ms > 0.0 {
                        m.srtt_ms
                    } else {
                        current_conn.rtt().as_secs_f64() * 1000.0
                    };
                    let bulk_snap = match current_bulk.as_ref() {
                        Some(plane) => plane.metrics(),
                        None => actor_bulk_metrics.snapshot(false, 0),
                    };
                    let sem_snap = actor_semantic_metrics.snapshot();
                    let video_snap = actor_video_metrics.snapshot();
                    actor_telemetry.record(TelemetryRawCounters {
                        connected,
                        rtt_ms,
                        loss_pct: m.raw_loss_rate.max(m.quic_loss_rate) * 100.0,
                        redundancy_factor: u32::from(m.redundancy_factor),
                        bulk_goodput_mbps: bulk_snap.bulk_goodput_mbps,
                        bulk_bytes_total: bulk_snap.bulk_bytes_sent + bulk_snap.bulk_bytes_received,
                        bulk_transfers_total: bulk_snap.bulk_transfers_sent + bulk_snap.bulk_transfers_received,
                        streams_control: sem_snap.streams_control,
                        streams_terminal: sem_snap.streams_terminal,
                        streams_realtime_audio: sem_snap.streams_realtime_audio,
                        streams_realtime_media: sem_snap.streams_realtime_media,
                        streams_preview_tunnel: sem_snap.streams_preview_tunnel,
                        bytes_up_total: sem_snap.bytes_up,
                        bytes_down_total: sem_snap.bytes_down,
                        class_bytes_total: sem_snap.class_bytes(),
                        video_frames_delivered: video_snap.video_frames_delivered,
                        video_frames_dropped: video_snap.video_frames_dropped,
                        video_fec_recovered: video_snap.video_fec_recovered,
                    });
                }
                maybe_msg = actor_rx.recv() => {
                    let Some(msg) = maybe_msg else {
                        break;
                    };
                    match msg {
                        TunnelActorMsg::GetSession {
                            force_dial,
                            stale_conn_stable_id,
                            reply,
                        } => {
                            let marked_stale = stale_conn_stable_id
                                .is_some_and(|id| id == current_conn.stable_id());
                            let alive = !marked_stale && current_conn.close_reason().is_none();
                            let silent = alive && last_rx_at.elapsed() >= path_silence_limit;
                            let backing_off = !force_dial
                                && next_reconnect_at
                                    .is_some_and(|at| tokio::time::Instant::now() < at);
                            // Without a direct fallback, a silent session is still the best
                            // bet while backing off: it may recover before the idle timeout.
                            if alive && (!silent || (backing_off && direct_fallback_addr.is_none())) {
                                let bulk = current_bulk.as_ref().filter(|b| b.is_alive()).cloned();
                                let _ = reply.send(Ok(SessionHandle {
                                    tunnel_key: key.clone(),
                                    conn: current_conn.clone(),
                                    is_v2: current_is_v2,
                                    bulk,
                                    video_router: current_video_router.clone(),
                                    semantic_metrics: Arc::clone(&actor_semantic_metrics),
                                    pooled_channels: Arc::clone(&current_pooled_channels),
                                    socket: Arc::clone(&current_socket),
                                }));
                            } else if backing_off {
                                let _ = reply.send(Err(last_reconnect_error
                                    .clone()
                                    .unwrap_or_else(|| "QUIC reconnect backing off".to_string())));
                            } else {
                                if let Ok(resolved) = resolve_remote_addr(&remote_target).await {
                                    current_remote = resolved;
                                }
                                do_migrate(
                                    &endpoint,
                                    current_remote,
                                    &mut current_socket,
                                    &current_conn,
                                    &mut feeder_handle,
                                    &migrations,
                                );
                                actor_prefetch_cache.clear();
                                match dial_interactive_connection(
                                    &endpoint,
                                    current_remote,
                                    connect_timeout,
                                    current_is_v2 || actor_known_v2.load(Ordering::Relaxed),
                                    &prefetch_paths,
                                    &actor_prefetch_cache,
                                    &actor_zero_rtt_attempts,
                                    &actor_zero_rtt_accepted,
                                )
                                .await
                                {
                                    Ok(dial) => {
                                        if was_connected {
                                            emit_rpc_event(
                                                &rpc_event_callback,
                                                QuicRpcStreamEvent::TunnelClosed {
                                                    tunnel_key: key.clone(),
                                                    error: Some(
                                                        "QUIC session reconnected".to_string(),
                                                    ),
                                                },
                                            );
                                        }
                                        was_connected = true;
                                        feeder_handle.abort();
                                        let old_pooled = std::mem::replace(
                                            &mut current_pooled_channels,
                                            Arc::new(std::sync::Mutex::new(HashMap::new())),
                                        );
                                        shutdown_pooled_channels(&old_pooled);
                                        current_conn = dial.conn;
                                        current_is_v2 = is_v2_connection(&current_conn);
                                        if current_is_v2 {
                                            actor_known_v2.store(true, Ordering::Relaxed);
                                        }
                                        current_bulk = None;
                                        current_video_router = if current_is_v2
                                            && current_conn.max_datagram_size().is_some()
                                        {
                                            Some(PreviewVideoRouter::spawn(current_conn.clone()))
                                        } else {
                                            None
                                        };
                                        _current_dcid_reg = None;
                                        session_gen = session_gen.wrapping_add(1);
                                        bulk_dial_inflight = false;
                                        feeder_handle = spawn_quinn_loss_feeder(
                                            current_conn.clone(),
                                            Arc::clone(&current_socket),
                                        );
                                        if current_is_v2 {
                                            bulk_dial_inflight = true;
                                            spawn_bulk_redial(
                                                &endpoint,
                                                &current_conn,
                                                &current_socket,
                                                current_remote,
                                                session_gen,
                                                &actor_tx_bg,
                                                &actor_bulk_metrics,
                                                dial.pre_registered_bulk,
                                            );
                                        }
                                        let st = current_conn.stats();
                                        prev_rx_datagrams = st.udp_rx.datagrams;
                                        prev_lost_packets = st.path.lost_packets;
                                        stall_ticks = 0;
                                        reconnects.fetch_add(1, Ordering::Relaxed);
                                        reconnect_backoff = Duration::ZERO;
                                        next_reconnect_at = None;
                                        last_reconnect_error = None;
                                        last_rx_at = tokio::time::Instant::now();
                                        let _ = reply.send(Ok(SessionHandle {
                                            tunnel_key: key.clone(),
                                            conn: current_conn.clone(),
                                            is_v2: current_is_v2,
                                            bulk: None,
                                            video_router: current_video_router.clone(),
                                            semantic_metrics: Arc::clone(&actor_semantic_metrics),
                                            pooled_channels: Arc::clone(&current_pooled_channels),
                                            socket: Arc::clone(&current_socket),
                                        }));
                                    }
                                    Err(err) => {
                                        reconnect_backoff = next_reconnect_backoff(reconnect_backoff);
                                        next_reconnect_at =
                                            Some(tokio::time::Instant::now() + reconnect_backoff);
                                        last_reconnect_error = Some(err.clone());
                                        if silent && direct_fallback_addr.is_none() {
                                            let bulk = current_bulk
                                                .as_ref()
                                                .filter(|b| b.is_alive())
                                                .cloned();
                                            let _ = reply.send(Ok(SessionHandle {
                                                tunnel_key: key.clone(),
                                                conn: current_conn.clone(),
                                                is_v2: current_is_v2,
                                                bulk,
                                                video_router: current_video_router.clone(),
                                                semantic_metrics: Arc::clone(
                                                    &actor_semantic_metrics,
                                                ),
                                                pooled_channels: Arc::clone(
                                                    &current_pooled_channels,
                                                ),
                                                socket: Arc::clone(&current_socket),
                                            }));
                                        } else {
                                            let _ = reply.send(Err(err));
                                        }
                                    }
                                }
                            }
                        }
                        TunnelActorMsg::BulkSidecarReady {
                            generation,
                            plane,
                            _dcid_reg,
                        } => {
                            if generation == session_gen {
                                bulk_dial_inflight = false;
                            }
                            if generation == session_gen && current_conn.close_reason().is_none() {
                                current_bulk = Some(plane);
                                _current_dcid_reg = Some(_dcid_reg);
                            } else {
                                plane.connection().close(0u32.into(), b"stale sidecar");
                            }
                        }
                        TunnelActorMsg::BulkSidecarFailed { generation } => {
                            if generation == session_gen {
                                bulk_dial_inflight = false;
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
                            apply_redundancy_mode(&current_socket, new_mode);
                        }
                        TunnelActorMsg::Shutdown => {
                            break;
                        }
                    }
                }
            }
        }

        emit_rpc_event(
            &rpc_event_callback,
            QuicRpcStreamEvent::TunnelClosed {
                tunnel_key: key.clone(),
                error: Some("tunnel shutdown".to_string()),
            },
        );
        shutdown_pooled_channels(&current_pooled_channels);
        feeder_handle.abort();
        if let Some(plane) = current_bulk {
            plane.connection().close(0u32.into(), b"shutdown");
        }
        endpoint.close(0u32.into(), b"shutdown");
    });

    Ok(ManagedTunnel {
        remote_host: remote_host_norm,
        result,
        actor_tx,
        status_rx,
        bulk_metrics,
        semantic_metrics,
        video_metrics,
        telemetry,
        disabled_classes,
    })
}

type EnsureReply = oneshot::Sender<Result<TunnelEnsureResult, String>>;

async fn run_manager_actor(
    self_tx: mpsc::Sender<ManagerMsg>,
    mut rx: mpsc::Receiver<ManagerMsg>,
    rpc_event_callback: SharedRpcEventCallback,
    profile_store: Arc<TransferProfileStore>,
) {
    let mut tunnels: HashMap<String, ManagedTunnel> = HashMap::new();
    let mut in_flight_spawns: HashMap<String, (u64, Vec<EnsureReply>)> = HashMap::new();
    let mut manager_generation: u64 = 1;
    let mut ticket_stores: HashMap<String, TunnelTicketStore> = HashMap::new();
    let mut default_mode = RedundancyMode::Auto;
    let disabled_classes = Arc::new(DisabledClassesAtomic::default());

    while let Some(msg) = rx.recv().await {
        match msg {
            ManagerMsg::Ensure { req, reply } => {
                if let Some(ref classes) = req.disabled_classes {
                    disabled_classes.set_from_names(classes);
                }
                let key = tunnel_key(&req);
                if let Some(existing) = tunnels.get(&key) {
                    if !existing.actor_tx.is_closed() {
                        // Only hand back a tunnel whose QUIC session is live (or re-dials now).
                        // Explicit ensure calls bypass reconnect backoff so a recovered UDP path
                        // reconnects over 0-RTT immediately even when TCP fallback is dead.
                        let tx = existing.actor_tx.clone();
                        let result = existing.result.clone();
                        tokio::spawn(async move {
                            let (s_tx, s_rx) = oneshot::channel();
                            if tx
                                .send(TunnelActorMsg::GetSession {
                                    force_dial: true,
                                    stale_conn_stable_id: None,
                                    reply: s_tx,
                                })
                                .await
                                .is_err()
                            {
                                let _ = reply.send(Err("QUIC tunnel actor closed".to_string()));
                                return;
                            }
                            let outcome = match s_rx.await {
                                Ok(Ok(_session)) => Ok(result),
                                Ok(Err(err)) => Err(err),
                                Err(_) => Err("QUIC tunnel dropped session reply".to_string()),
                            };
                            let _ = reply.send(outcome);
                        });
                        continue;
                    }
                    tunnels.remove(&key);
                }
                if let Some((_, waiters)) = in_flight_spawns.get_mut(&key) {
                    waiters.push(reply);
                    continue;
                }
                let expected_fp = match decode_fingerprint_hex(&req.fingerprint_sha256) {
                    Ok(fp) => fp,
                    Err(err) => {
                        let _ = reply.send(Err(err));
                        continue;
                    }
                };
                let alpn = req
                    .alpn
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| DEFAULT_ALPN.to_string());
                let ticket_key = format!("{key}:{alpn}");
                let ticket_store = if let Some(existing) = ticket_stores.get(&ticket_key) {
                    existing.clone()
                } else {
                    match TunnelTicketStore::new(expected_fp, &alpn) {
                        Ok(store) => {
                            ticket_stores.insert(ticket_key, store.clone());
                            store
                        }
                        Err(err) => {
                            let _ = reply.send(Err(err));
                            continue;
                        }
                    }
                };
                let spawn_gen = manager_generation;
                in_flight_spawns.insert(key.clone(), (spawn_gen, vec![reply]));
                let spawn_tx = self_tx.clone();
                let spawn_disabled = Arc::clone(&disabled_classes);
                let spawn_cb = Arc::clone(&rpc_event_callback);
                let spawn_profile_store = Arc::clone(&profile_store);
                let spawn_mode = default_mode;
                tokio::spawn(async move {
                    let outcome = spawn_tunnel(
                        req,
                        key.clone(),
                        spawn_mode,
                        spawn_disabled,
                        ticket_store,
                        spawn_cb,
                        spawn_profile_store,
                    )
                    .await;
                    let _ = spawn_tx
                        .send(ManagerMsg::SpawnCompleted {
                            key,
                            manager_generation: spawn_gen,
                            outcome,
                        })
                        .await;
                });
            }
            ManagerMsg::SpawnCompleted {
                key,
                manager_generation: spawn_gen,
                outcome,
            } => {
                if spawn_gen != manager_generation {
                    if let Ok(managed) = outcome {
                        let _ = managed.actor_tx.try_send(TunnelActorMsg::Shutdown);
                    }
                    continue;
                }
                let waiters = in_flight_spawns
                    .remove(&key)
                    .map(|(_, w)| w)
                    .unwrap_or_default();
                match outcome {
                    Ok(managed) => {
                        let res = managed.result.clone();
                        tunnels.insert(key, managed);
                        for waiter in waiters {
                            let _ = waiter.send(Ok(res.clone()));
                        }
                    }
                    Err(err) => {
                        for waiter in waiters {
                            let _ = waiter.send(Err(err.clone()));
                        }
                    }
                }
            }
            ManagerMsg::GetSession {
                tunnel_key,
                remote_host,
                stale_conn_stable_id,
                reply,
            } => {
                let target = if let Some(ref k) = tunnel_key {
                    tunnels.get(k)
                } else if let Some(ref h) = remote_host {
                    let norm = h.trim().to_ascii_lowercase();
                    tunnels.values().find(|t| t.remote_host == norm)
                } else if tunnels.len() == 1 {
                    tunnels.values().next()
                } else {
                    None
                };
                let Some(managed) = target else {
                    let _ = reply.send(Err("no matching active QUIC tunnel".to_string()));
                    continue;
                };
                let tx = managed.actor_tx.clone();
                tokio::spawn(async move {
                    let (s_tx, s_rx) = oneshot::channel();
                    if tx
                        .send(TunnelActorMsg::GetSession {
                            force_dial: true,
                            stale_conn_stable_id,
                            reply: s_tx,
                        })
                        .await
                        .is_err()
                    {
                        let _ = reply.send(Err("QUIC tunnel actor closed".to_string()));
                        return;
                    }
                    let res = s_rx
                        .await
                        .unwrap_or_else(|_| Err("QUIC tunnel dropped session reply".to_string()));
                    let _ = reply.send(res);
                });
            }
            ManagerMsg::GetStatuses {
                include_history,
                reply,
            } => {
                let snapshots = tunnels
                    .values()
                    .map(|t| {
                        let mut snap = t.status_rx.borrow().clone();
                        snap.bulk = t
                            .bulk_metrics
                            .snapshot(snap.bulk.bulk_ready, snap.bulk.bulk_pipeline_depth as usize);
                        snap.semantic = t.semantic_metrics.snapshot();
                        snap.video = t.video_metrics.snapshot();
                        if include_history {
                            let (h5m, h1h) = t.telemetry.snapshot();
                            snap.history_5m = h5m;
                            snap.history_1h = h1h;
                        }
                        snap.disabled_classes = t.disabled_classes.as_names();
                        snap
                    })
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
            ManagerMsg::SetDisabledClasses(classes) => {
                disabled_classes.set_from_names(&classes);
            }
            ManagerMsg::CloseAll => {
                manager_generation = manager_generation.wrapping_add(1);
                for (_, (_, waiters)) in in_flight_spawns.drain() {
                    for waiter in waiters {
                        let _ = waiter.send(Err("QUIC manager closed".to_string()));
                    }
                }
                for (_, t) in tunnels.drain() {
                    let _ = t.actor_tx.try_send(TunnelActorMsg::Shutdown);
                }
            }
        }
    }

    for (_, (_, waiters)) in in_flight_spawns.drain() {
        for waiter in waiters {
            let _ = waiter.send(Err("QUIC manager closed".to_string()));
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
    use quinn_flaky::{LossSimConfig, LossyUdpBridge};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    fn temp_cert_dir(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "t3-quic-core-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[tokio::test]
    async fn in_process_manager_pinning_handover_and_upstream_swap() {
        let temp_dir = temp_cert_dir("handover");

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
                direct_fallback_addr: None,
                disabled_classes: None,
                path_silence_fallback_ms: None,
                prefetch_paths: Vec::new(),
            })
            .await
            .is_err()
        );

        // 2. Pinned fingerprint connects in-process with v2 + bulk sidecar.
        let res = mgr
            .ensure_tunnel(TunnelEnsureRequest {
                remote_host: "127.0.0.1".into(),
                quic_port: server.ready.port,
                fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
                alpn: None,
                redundancy_mode: Some(RedundancyMode::Fixed2),
                connect_timeout_ms: Some(2_000),
                direct_fallback_addr: None,
                disabled_classes: None,
                path_silence_fallback_ms: None,
                prefetch_paths: Vec::new(),
            })
            .await
            .expect("ensure tunnel");
        assert!(res.bulk_sidecar, "expected bulk sidecar ready on v2");
        assert_eq!(res.bulk_pipeline_depth, DEFAULT_BULK_PIPELINE_DEPTH as u32);

        let local_port: u16 = res
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();

        // Non-HTTP raw passthrough works cleanly.
        let mut c1 = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
            .await
            .unwrap();
        c1.write_all(b"hello").await.unwrap();
        let mut resp = [0u8; 64];
        let n = c1.read(&mut resp).await.unwrap();
        assert_eq!(&resp[..n], b"v1:hello");

        // 3. Migrate client endpoint (interactive + bulk simultaneously) & hot-swap upstream.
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

    #[tokio::test]
    async fn parallel_http_bulk_downloads_chunked_and_uploads_under_10_percent_loss() {
        let temp_dir = temp_cert_dir("bulk-lossy");

        // Local mock T3 HTTP/1.1 server handling:
        // - GET /download/<id> -> 320 KiB fixed-length response (promoted to quinn-bulk)
        // - GET /chunked/<id>  -> 280 KiB chunked JSON response (promoted to quinn-bulk!)
        // - POST /upload/<id>  -> verifies 256 KiB upload body (received via quinn-bulk) and replies BLAKE3 hex
        // - GET /ping          -> small 4-byte response (stays on interactive plane)
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            while let Ok((stream, _)) = upstream.accept().await {
                tokio::spawn(async move {
                    let (r, mut w) = stream.into_split();
                    let mut reader = BufReader::new(r);
                    loop {
                        let mut req_line = String::new();
                        match reader.read_line(&mut req_line).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {}
                        }
                        let mut content_len = 0usize;
                        loop {
                            let mut h = String::new();
                            if reader.read_line(&mut h).await.unwrap_or(0) == 0 || h == "\r\n" {
                                break;
                            }
                            if let Some((k, v)) = h.split_once(':')
                                && k.trim().eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                        }
                        let mut parts = req_line.split_whitespace();
                        let method = parts.next().unwrap_or("");
                        let path = parts.next().unwrap_or("/");

                        if method == "POST" && path.starts_with("/upload/") {
                            let mut body = vec![0u8; content_len];
                            if reader.read_exact(&mut body).await.is_err() {
                                break;
                            }
                            let digest = blake3::hash(&body).to_hex().to_string();
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n{}",
                                digest.len(),
                                digest
                            );
                            if w.write_all(resp.as_bytes()).await.is_err() {
                                break;
                            }
                        } else if method == "GET" && path.starts_with("/download/") {
                            let seed: u8 = path
                                .rsplit('/')
                                .next()
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(1);
                            let payload: Vec<u8> = (0..(320 * 1024))
                                .map(|i| ((i * 13 + usize::from(seed) * 7) & 0xff) as u8)
                                .collect();
                            let head = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n",
                                payload.len()
                            );
                            if w.write_all(head.as_bytes()).await.is_err()
                                || w.write_all(&payload).await.is_err()
                            {
                                break;
                            }
                        } else if method == "GET" && path.starts_with("/chunked/") {
                            let seed: u8 = path
                                .rsplit('/')
                                .next()
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(2);
                            let head = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n";
                            if w.write_all(head.as_bytes()).await.is_err() {
                                break;
                            }
                            // Send 14 chunks of 20 KiB each = 280 KiB total.
                            for c in 0..14usize {
                                let chunk: Vec<u8> = (0..(20 * 1024))
                                    .map(|i| b'a' + (((i + c + usize::from(seed)) % 26) as u8))
                                    .collect();
                                let line = format!("{:x}\r\n", chunk.len());
                                if w.write_all(line.as_bytes()).await.is_err()
                                    || w.write_all(&chunk).await.is_err()
                                    || w.write_all(b"\r\n").await.is_err()
                                {
                                    return;
                                }
                            }
                            if w.write_all(b"0\r\n\r\n").await.is_err() {
                                break;
                            }
                        } else {
                            let resp = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\npong";
                            if w.write_all(resp.as_bytes()).await.is_err() {
                                break;
                            }
                        }
                    }
                });
            }
        });

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Auto,
        )
        .expect("start server");

        // Route all client<->server UDP traffic through a 10% symmetric packet-loss bridge!
        let bridge = LossyUdpBridge::start(
            SocketAddr::from((Ipv4Addr::LOCALHOST, server.ready.port)),
            LossSimConfig::with_jitter(0.10, 5, 3, 202612),
        )
        .await
        .expect("start lossy UDP bridge");

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let res = mgr
            .ensure_tunnel(TunnelEnsureRequest {
                remote_host: "127.0.0.1".into(),
                quic_port: bridge.client_facing_addr().port(),
                fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
                alpn: None,
                redundancy_mode: Some(RedundancyMode::Auto),
                connect_timeout_ms: Some(5_000),
                direct_fallback_addr: None,
                disabled_classes: None,
                path_silence_fallback_ms: None,
                prefetch_paths: Vec::new(),
            })
            .await
            .expect("ensure tunnel under 10% loss");
        assert!(
            res.bulk_sidecar,
            "bulk sidecar must come up cleanly under 10% loss"
        );

        let local_port: u16 = res
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();

        // Fire 6 parallel bulk operations simultaneously (2 fixed downloads, 2 chunked downloads,
        // 2 uploads) PLUS concurrent interactive pings!
        let mut tasks = tokio::task::JoinSet::new();

        for seed in 1u8..=2 {
            tasks.spawn(async move {
                let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
                    .await
                    .unwrap();
                let req = format!(
                    "GET /download/{seed} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
                );
                tcp.write_all(req.as_bytes()).await.unwrap();
                let mut raw = Vec::new();
                tcp.read_to_end(&mut raw).await.unwrap();
                let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                let body = &raw[split..];
                let expected: Vec<u8> = (0..(320 * 1024))
                    .map(|i| ((i * 13 + usize::from(seed) * 7) & 0xff) as u8)
                    .collect();
                assert_eq!(body.len(), expected.len());
                assert_eq!(body, expected.as_slice());
            });
        }

        for seed in 3u8..=4 {
            tasks.spawn(async move {
                let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
                    .await
                    .unwrap();
                let req = format!(
                    "GET /chunked/{seed} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
                );
                tcp.write_all(req.as_bytes()).await.unwrap();
                let mut raw = Vec::new();
                tcp.read_to_end(&mut raw).await.unwrap();
                let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                let headers = std::str::from_utf8(&raw[..split]).unwrap();
                // Chunked response must have been promoted to exact Content-Length!
                assert!(
                    headers.contains("Content-Length: 286720"),
                    "expected promoted Content-Length header, got:\n{headers}"
                );
                let body = &raw[split..];
                let mut expected = Vec::with_capacity(280 * 1024);
                for c in 0..14usize {
                    for i in 0..(20 * 1024) {
                        expected.push(b'a' + (((i + c + usize::from(seed)) % 26) as u8));
                    }
                }
                assert_eq!(body, expected.as_slice());
            });
        }

        for seed in 5u8..=6 {
            tasks.spawn(async move {
                let payload: Vec<u8> = (0..(256 * 1024))
                    .map(|i| ((i * 29 + usize::from(seed) * 11) & 0xff) as u8)
                    .collect();
                let expected_hex = blake3::hash(&payload).to_hex().to_string();
                let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
                    .await
                    .unwrap();
                let req = format!(
                    "POST /upload/{seed} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    payload.len()
                );
                tcp.write_all(req.as_bytes()).await.unwrap();
                tcp.write_all(&payload).await.unwrap();
                let mut raw = Vec::new();
                tcp.read_to_end(&mut raw).await.unwrap();
                let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                assert_eq!(std::str::from_utf8(&raw[split..]).unwrap(), expected_hex);
            });
        }

        // Interactive ping running alongside the 6 parallel bulk transfers.
        tasks.spawn(async move {
            let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
                .await
                .unwrap();
            tcp.write_all(b"GET /ping HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut raw = Vec::new();
            tcp.read_to_end(&mut raw).await.unwrap();
            assert!(raw.ends_with(b"pong"));
        });

        while let Some(joined) = tasks.join_next().await {
            joined.expect("parallel transfer task panicked");
        }

        // Allow one status tick so metrics publish.
        tokio::time::sleep(Duration::from_millis(850)).await;
        let statuses = mgr.get_statuses().await;
        assert_eq!(statuses.len(), 1);
        let snap = &statuses[0];
        assert!(snap.bulk.bulk_ready);
        assert!(
            snap.bulk.bulk_transfers_received >= 4,
            "expected >= 4 bulk downloads (2 fixed + 2 chunked), got {}",
            snap.bulk.bulk_transfers_received
        );
        assert!(
            snap.bulk.bulk_transfers_sent >= 2,
            "expected >= 2 bulk uploads, got {}",
            snap.bulk.bulk_transfers_sent
        );
        assert!(snap.bulk.bulk_bytes_received >= 2 * 320 * 1024 + 2 * 280 * 1024);
        assert!(snap.bulk.bulk_bytes_sent >= 2 * 256 * 1024);

        mgr.close_all();
        server.shutdown();
        server_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    async fn spawn_echo_upstream() -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let echo_task = tokio::spawn(async move {
            while let Ok((mut s, _)) = upstream.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 256];
                    if let Ok(n) = s.read(&mut buf).await
                        && n > 0
                    {
                        let _ = s.write_all(&buf[..n]).await;
                    }
                });
            }
        });
        (upstream_addr, echo_task)
    }

    async fn echo_roundtrip(local_http_base_url: &str, payload: &[u8]) -> Vec<u8> {
        let local_port: u16 = local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let mut c = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
            .await
            .unwrap();
        c.write_all(payload).await.unwrap();
        let mut resp = [0u8; 256];
        let n = c.read(&mut resp).await.unwrap();
        resp[..n].to_vec()
    }

    fn legacy_pin_request(port: u16, fingerprint: &str) -> TunnelEnsureRequest {
        TunnelEnsureRequest {
            remote_host: "127.0.0.1".into(),
            quic_port: port,
            fingerprint_sha256: fingerprint.to_string(),
            alpn: Some(LEGACY_ALPN.to_string()),
            redundancy_mode: Some(RedundancyMode::Auto),
            connect_timeout_ms: Some(2_000),
            direct_fallback_addr: None,
            disabled_classes: None,
            path_silence_fallback_ms: None,
            prefetch_paths: Vec::new(),
        }
    }

    #[tokio::test]
    async fn legacy_v1_only_server_still_works_and_counts_bytes() {
        let temp_dir = temp_cert_dir("legacy-v1");
        let (upstream_addr, echo_task) = spawn_echo_upstream().await;

        // A server that only speaks t3-quic/1 (older bridge builds).
        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            &temp_dir,
            LEGACY_ALPN.to_string(),
            RedundancyMode::Auto,
        )
        .expect("start v1-only server");

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let res = mgr
            .ensure_tunnel(legacy_pin_request(
                server.ready.port,
                &server.ready.fingerprint_sha256,
            ))
            .await
            .expect("client connects to v1-only server");
        assert!(!res.bulk_sidecar);
        assert_eq!(res.negotiated_alpn, LEGACY_ALPN);
        assert_eq!(
            echo_roundtrip(&res.local_http_base_url, b"legacy-v1-ok").await,
            b"legacy-v1-ok"
        );

        // Raw v1 splices are accounted as control traffic in both directions.
        tokio::time::sleep(Duration::from_millis(900)).await;
        let snap = mgr.get_statuses().await.pop().expect("tunnel status");
        assert_eq!(snap.negotiated_alpn, LEGACY_ALPN);
        assert_eq!(snap.semantic.streams_control, 1);
        assert_eq!(snap.semantic.bytes_up, 12);
        assert_eq!(snap.semantic.bytes_down, 12);
        assert_eq!(snap.semantic.bytes_control, 24);

        mgr.close_all();
        server.shutdown();
        echo_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test]
    async fn stale_legacy_pin_negotiates_v2_with_v2_server() {
        let temp_dir = temp_cert_dir("legacy-pin-v2");
        let (upstream_addr, echo_task) = spawn_echo_upstream().await;

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Auto,
        )
        .expect("start v2 server");

        // The desktop app stored `alpn: "t3-quic/1"` while the server only spoke v1. Now that
        // the server speaks v2, the session must come up as v2 with the bulk sidecar.
        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let res = mgr
            .ensure_tunnel(legacy_pin_request(
                server.ready.port,
                &server.ready.fingerprint_sha256,
            ))
            .await
            .expect("stale v1 pin connects to v2 server");
        assert_eq!(res.negotiated_alpn, DEFAULT_ALPN);
        assert!(
            res.bulk_sidecar,
            "v2 session should bring up the bulk sidecar"
        );
        assert_eq!(
            echo_roundtrip(&res.local_http_base_url, b"raw-over-v2").await,
            b"raw-over-v2"
        );

        mgr.close_all();
        server.shutdown();
        echo_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test]
    async fn http_keep_alive_handles_mixed_small_and_bulk_requests_on_one_socket() {
        let temp_dir = temp_cert_dir("keepalive");
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let srv_task = tokio::spawn(async move {
            while let Ok((stream, _)) = upstream.accept().await {
                tokio::spawn(async move {
                    let (r, mut w) = stream.into_split();
                    let mut reader = BufReader::new(r);
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        let mut content_len = 0usize;
                        loop {
                            let mut h = String::new();
                            if reader.read_line(&mut h).await.unwrap_or(0) == 0 || h == "\r\n" {
                                break;
                            }
                            if let Some((k, v)) = h.split_once(':')
                                && k.trim().eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                        }
                        if line.starts_with("GET /small ") {
                            let _ = w
                                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nsmall")
                                .await;
                        } else if line.starts_with("GET /big ") {
                            let body = vec![0xABu8; 160 * 1024];
                            let head = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                                body.len()
                            );
                            let _ = w.write_all(head.as_bytes()).await;
                            let _ = w.write_all(&body).await;
                        } else if line.starts_with("POST /big ") {
                            let mut body = vec![0u8; content_len];
                            if reader.read_exact(&mut body).await.is_err() {
                                break;
                            }
                            let reply = format!("{}", body.len());
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                                reply.len(),
                                reply
                            );
                            let _ = w.write_all(resp.as_bytes()).await;
                        } else {
                            break;
                        }
                    }
                });
            }
        });

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Auto,
        )
        .expect("start server");

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let res = mgr
            .ensure_tunnel(TunnelEnsureRequest {
                remote_host: "127.0.0.1".into(),
                quic_port: server.ready.port,
                fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
                alpn: None,
                redundancy_mode: Some(RedundancyMode::Auto),
                connect_timeout_ms: Some(2_000),
                direct_fallback_addr: None,
                disabled_classes: None,
                path_silence_fallback_ms: None,
                prefetch_paths: Vec::new(),
            })
            .await
            .expect("ensure tunnel");
        assert!(res.bulk_sidecar);

        let local_port: u16 = res
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let tcp = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
            .await
            .unwrap();
        let (r, mut w) = tcp.into_split();
        let mut reader = BufReader::new(r);

        async fn read_fixed_resp(
            reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
        ) -> Vec<u8> {
            let mut len = 0usize;
            loop {
                let mut h = String::new();
                reader.read_line(&mut h).await.unwrap();
                if h == "\r\n" {
                    break;
                }
                if let Some((k, v)) = h.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    len = v.trim().parse().unwrap();
                }
            }
            let mut body = vec![0u8; len];
            reader.read_exact(&mut body).await.unwrap();
            body
        }

        // Request 1: small GET
        w.write_all(b"GET /small HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();
        assert_eq!(read_fixed_resp(&mut reader).await, b"small");

        // Request 2: large bulk GET on the SAME keep-alive TCP socket
        w.write_all(b"GET /big HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();
        let big = read_fixed_resp(&mut reader).await;
        assert_eq!(big.len(), 160 * 1024);
        assert!(big.iter().all(|&b| b == 0xAB));

        // Request 3: large bulk POST on the SAME keep-alive TCP socket
        let up = vec![0xCDu8; 140 * 1024];
        let req = format!(
            "POST /big HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\n\r\n",
            up.len()
        );
        w.write_all(req.as_bytes()).await.unwrap();
        w.write_all(&up).await.unwrap();
        assert_eq!(read_fixed_resp(&mut reader).await, b"143360");

        // Request 4: small GET with Connection: close
        w.write_all(b"GET /small HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        assert_eq!(read_fixed_resp(&mut reader).await, b"small");

        // Every request/response byte of the keep-alive socket is control traffic and counted:
        // the 160 KiB download and the 140 KiB upload, in the right directions. Status snapshots
        // are republished on the 750 ms handover tick.
        tokio::time::sleep(Duration::from_millis(900)).await;
        let snap = mgr.get_statuses().await.pop().expect("tunnel status");
        assert!(
            snap.semantic.bytes_down >= 160 * 1024,
            "download bytes not counted: {}",
            snap.semantic.bytes_down
        );
        assert!(
            snap.semantic.bytes_up >= 140 * 1024,
            "upload bytes not counted: {}",
            snap.semantic.bytes_up
        );
        assert_eq!(
            snap.semantic.bytes_control,
            snap.semantic.bytes_up + snap.semantic.bytes_down
        );

        mgr.close_all();
        server.shutdown();
        srv_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test]
    async fn semantic_dag_batch_and_direct_disk_file_transfer_under_10_percent_loss() {
        let temp_dir = temp_cert_dir("semantic-dag-file");
        std::fs::create_dir_all(&temp_dir).unwrap();

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let saw_quic_bulk_header = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_flag = Arc::clone(&saw_quic_bulk_header);

        let srv_task = tokio::spawn(async move {
            while let Ok((stream, _)) = upstream.accept().await {
                let flag = Arc::clone(&saw_flag);
                tokio::spawn(async move {
                    let (r, mut w) = stream.into_split();
                    let mut reader = BufReader::new(r);
                    let mut line = String::new();
                    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let mut content_len = 0usize;
                    loop {
                        let mut h = String::new();
                        if reader.read_line(&mut h).await.unwrap_or(0) == 0 || h == "\r\n" {
                            break;
                        }
                        if let Some((k, v)) = h.split_once(':') {
                            if k.trim().eq_ignore_ascii_case("content-length") {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                            if k.trim().eq_ignore_ascii_case("x-t3-quic-bulk") && v.trim() == "1" {
                                flag.store(true, Ordering::Relaxed);
                            }
                        }
                    }
                    let path = line.split_whitespace().nth(1).unwrap_or("/");
                    if line.starts_with("POST /api/attachments/upload/") {
                        let mut body = vec![0u8; content_len];
                        if reader.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        let hash = blake3::hash(&body).to_hex().to_string();
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n{}",
                            hash.len(),
                            hash
                        );
                        let _ = w.write_all(resp.as_bytes()).await;
                    } else if path == "/api/orchestration/threads/t1/bounded" {
                        let body =
                            format!("{{\"thread\":\"t1\",\"pad\":\"{}\"}}", "x".repeat(40_000));
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-T3-Transport-Class: bulk-snapshot\r\nX-T3-Bulk-Priority: 0\r\nContent-Length: {}\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = w.write_all(resp.as_bytes()).await;
                    } else if path == "/api/orchestration/threads/t1/diff" {
                        let body = format!("{{\"diff\":\"{}\"}}", "+line\n".repeat(8_000));
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-T3-Transport-Class: bulk-snapshot\r\nX-T3-Bulk-Priority: 1\r\nContent-Length: {}\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = w.write_all(resp.as_bytes()).await;
                    } else if path == "/api/mobile/android/apk" {
                        let apk: Vec<u8> = (0..(400 * 1024))
                            .map(|i| ((i * 37 + 9) & 0xff) as u8)
                            .collect();
                        let head = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.android.package-archive\r\nX-T3-Transport-Class: bulk-file\r\nX-T3-Bulk-Priority: 2\r\nContent-Length: {}\r\n\r\n",
                            apk.len()
                        );
                        let _ = w.write_all(head.as_bytes()).await;
                        let _ = w.write_all(&apk).await;
                    }
                });
            }
        });

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Auto,
        )
        .expect("start server");

        let bridge = LossyUdpBridge::start(
            SocketAddr::from((Ipv4Addr::LOCALHOST, server.ready.port)),
            LossSimConfig::with_jitter(0.10, 4, 2, 202618),
        )
        .await
        .expect("start lossy bridge");

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let ensured = mgr
            .ensure_tunnel(TunnelEnsureRequest {
                remote_host: "127.0.0.1".into(),
                quic_port: bridge.client_facing_addr().port(),
                fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
                alpn: None,
                redundancy_mode: Some(RedundancyMode::Auto),
                connect_timeout_ms: Some(5_000),
                direct_fallback_addr: None,
                disabled_classes: None,
                path_silence_fallback_ms: None,
                prefetch_paths: Vec::new(),
            })
            .await
            .expect("ensure tunnel");
        assert!(ensured.bulk_sidecar);

        // 1. Direct-to-disk FileBulkReceiver download (simulating Android APK self-update)
        // with active-download progress cleanup on completion.
        let dest_apk = temp_dir.join("downloaded.apk");
        let dest_apk_str = dest_apk.display().to_string();
        assert!(mgr.get_download_progress(&dest_apk_str).is_none());
        let dl = mgr
            .download_file_to_path(DirectFileDownloadRequest {
                tunnel_key: None,
                remote_host: Some("127.0.0.1".into()),
                path: "/api/mobile/android/apk".into(),
                headers: HashMap::new(),
                dest_path: dest_apk_str.clone(),
                priority: 2,
            })
            .await
            .expect("direct file download under 10% loss");
        assert!(
            mgr.get_download_progress(&dest_apk_str).is_none(),
            "active download progress entry must be removed after completion"
        );
        assert_eq!(dl.status, 200);
        assert_eq!(dl.bytes_written, 400 * 1024);
        let downloaded_bytes = std::fs::read(&dest_apk).unwrap();
        let expected_apk: Vec<u8> = (0..(400 * 1024))
            .map(|i| ((i * 37 + 9) & 0xff) as u8)
            .collect();
        assert_eq!(downloaded_bytes, expected_apk);
        assert_eq!(
            dl.blake3_hex,
            blake3::hash(&expected_apk).to_hex().to_string()
        );
        assert!(
            saw_quic_bulk_header.load(Ordering::Relaxed),
            "expected X-T3-Quic-Bulk: 1 header on loopback upstream"
        );

        tokio::time::sleep(Duration::from_millis(850)).await;
        let statuses = mgr.get_statuses().await;
        assert!(statuses[0].bulk.direct_file_transfers >= 1);

        mgr.close_all();
        server.shutdown();
        srv_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn preview_video_streams_jpegs_over_unreliable_quic_datagrams_under_loss() {
        let temp_dir =
            std::env::temp_dir().join(format!("t3-quic-preview-video-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();

        // Fake T3 `/api/preview-stream/ws` server sending control JSON + 8 live JPEG frames,
        // awaiting an exact `{"type":"ack"}` per frame just like ServerBrowserStream.ts!
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let total_acks = Arc::new(AtomicU64::new(0));
        let total_acks_srv = Arc::clone(&total_acks);

        let srv_task = tokio::spawn(async move {
            let (mut sock, _) = upstream.accept().await.unwrap();
            let mut head = Vec::new();
            let mut tmp = [0u8; 1024];
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                head.extend_from_slice(&tmp[..n]);
                if head.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            sock.write_all(
                b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: dummy\r\n\r\n",
            )
            .await
            .unwrap();

            // Send initial control JSON frame.
            crate::preview_video::write_ws_frame(
                &mut sock,
                0x1,
                br#"{"type":"frameCapSupported"}"#,
                false,
            )
            .await
            .unwrap();

            // Send 8 synthetic JPEG frames (12 KiB each) and wait for each ack.
            let mut pending_frag = None;
            for idx in 1u8..=8 {
                let mut jpeg = vec![idx; 12_000];
                jpeg[0] = 0xFF;
                jpeg[1] = 0xD8;
                jpeg[2] = idx;
                crate::preview_video::write_ws_frame(&mut sock, 0x2, &jpeg, false)
                    .await
                    .unwrap();
                let ack = crate::preview_video::read_ws_message(&mut sock, &mut pending_frag)
                    .await
                    .expect("expected ack from client or synthetic drop ack");
                assert_eq!(ack.opcode, 0x1);
                assert_eq!(ack.payload, br#"{"type":"ack"}"#);
                total_acks_srv.fetch_add(1, Ordering::Relaxed);
            }

            // Send final control frame after all video frames.
            crate::preview_video::write_ws_frame(
                &mut sock,
                0x1,
                br#"{"type":"viewport","width":1280,"height":800}"#,
                false,
            )
            .await
            .unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
        });

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Auto,
        )
        .expect("start server");

        let bridge = LossyUdpBridge::start(
            SocketAddr::from((Ipv4Addr::LOCALHOST, server.ready.port)),
            LossSimConfig::with_jitter(0.08, 4, 2, 202619),
        )
        .await
        .expect("start lossy bridge");

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let ensured = mgr
            .ensure_tunnel(TunnelEnsureRequest {
                remote_host: "127.0.0.1".into(),
                quic_port: bridge.client_facing_addr().port(),
                fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
                alpn: Some(DEFAULT_ALPN.into()),
                redundancy_mode: Some(RedundancyMode::Auto),
                connect_timeout_ms: Some(5_000),
                direct_fallback_addr: None,
                disabled_classes: None,
                path_silence_fallback_ms: None,
                prefetch_paths: Vec::new(),
            })
            .await
            .expect("ensure tunnel");

        let local_port: u16 = ensured
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let mut client_tcp = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
            .await
            .unwrap();
        client_tcp
            .write_all(
                b"GET /api/preview-stream/ws?threadId=t1&tabId=tab1 HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
            )
            .await
            .unwrap();

        // Read 101 Switching Protocols without consuming subsequent WebSocket bytes.
        let mut resp = Vec::new();
        let mut byte = [0u8; 1];
        loop {
            let n = client_tcp.read(&mut byte).await.unwrap();
            assert!(n > 0, "EOF before 101 response end");
            resp.push(byte[0]);
            if resp.ends_with(b"\r\n\r\n") {
                break;
            }
        }
        let resp_str = String::from_utf8_lossy(&resp);
        assert!(
            resp_str.contains("101 Switching Protocols"),
            "got: {resp_str}"
        );

        // Consume frames until the final viewport control message arrives.
        let mut pending_frag = None;
        let mut saw_frame_cap = false;
        let mut saw_viewport = false;
        let mut delivered_jpegs = 0usize;

        while !saw_viewport {
            let msg = tokio::time::timeout(
                Duration::from_secs(10),
                crate::preview_video::read_ws_message(&mut client_tcp, &mut pending_frag),
            )
            .await
            .expect("preview video message timeout")
            .expect("preview video message read");
            match msg.opcode {
                0x1 => {
                    let text = String::from_utf8_lossy(&msg.payload);
                    if text.contains("frameCapSupported") {
                        saw_frame_cap = true;
                    } else if text.contains("viewport") {
                        saw_viewport = true;
                    }
                }
                0x2 => {
                    assert_eq!(msg.payload.len(), 12_000);
                    assert_eq!(msg.payload[0], 0xFF);
                    assert_eq!(msg.payload[1], 0xD8);
                    delivered_jpegs += 1;
                    // Browser sends ack back for every delivered JPEG.
                    crate::preview_video::write_ws_frame(
                        &mut client_tcp,
                        0x1,
                        br#"{"type":"ack"}"#,
                        true,
                    )
                    .await
                    .unwrap();
                }
                _ => {}
            }
        }

        assert!(saw_frame_cap);
        assert!(saw_viewport);
        assert!(
            delivered_jpegs >= 5,
            "expected most JPEGs to arrive via datagram + XOR FEC under 8% loss, got {delivered_jpegs}"
        );
        assert_eq!(
            total_acks.load(Ordering::Relaxed),
            8,
            "server must receive an exact ack for all 8 frames (real + synthetic drop acks)"
        );

        tokio::time::sleep(Duration::from_millis(850)).await;
        let statuses = mgr.get_statuses().await;
        assert!(statuses[0].video.video_frames_delivered >= delivered_jpegs as u64);
        assert!(!statuses[0].history_5m.is_empty());
        assert!(!statuses[0].history_1h.is_empty());

        mgr.close_all();
        server.shutdown();
        srv_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn per_class_quic_disable_routes_only_disabled_class_to_direct_tcp_fallback() {
        let temp_dir = temp_cert_dir("per-class-disable");
        let quic_hits = Arc::new(AtomicU64::new(0));
        let fallback_hits = Arc::new(AtomicU64::new(0));

        // Server 1: behind QUIC bridge.
        let quic_upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let quic_upstream_addr = quic_upstream.local_addr().unwrap();
        let quic_hits_srv = Arc::clone(&quic_hits);
        let q_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = quic_upstream.accept().await else {
                    break;
                };
                let hits = Arc::clone(&quic_hits_srv);
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let _ = sock.read(&mut buf).await;
                    hits.fetch_add(1, Ordering::Relaxed);
                    let _ = sock
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nQUIC")
                        .await;
                });
            }
        });

        // Server 2: direct TCP/HTTPS fallback (bypassing QUIC completely).
        let direct_fallback = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let direct_fallback_addr = direct_fallback.local_addr().unwrap();
        let fallback_hits_srv = Arc::clone(&fallback_hits);
        let f_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = direct_fallback.accept().await else {
                    break;
                };
                let hits = Arc::clone(&fallback_hits_srv);
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let _ = sock.read(&mut buf).await;
                    hits.fetch_add(1, Ordering::Relaxed);
                    let _ = sock
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nDIRECT")
                        .await;
                });
            }
        });

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            quic_upstream_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Off,
        )
        .expect("start server");

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let ensured = mgr
            .ensure_tunnel(TunnelEnsureRequest {
                remote_host: "127.0.0.1".into(),
                quic_port: server.ready.port,
                fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
                alpn: Some(DEFAULT_ALPN.into()),
                redundancy_mode: Some(RedundancyMode::Off),
                connect_timeout_ms: Some(3_000),
                direct_fallback_addr: Some(direct_fallback_addr.to_string()),
                disabled_classes: Some(vec!["bulk-file".into()]),
                path_silence_fallback_ms: None,
                prefetch_paths: Vec::new(),
            })
            .await
            .expect("ensure tunnel");

        let local_port: u16 = ensured
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();

        async fn fetch_body(port: u16, path: &str) -> String {
            let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .unwrap();
            let req =
                format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
            tcp.write_all(req.as_bytes()).await.unwrap();
            let mut resp = Vec::new();
            tcp.read_to_end(&mut resp).await.unwrap();
            let text = String::from_utf8_lossy(&resp);
            text.split("\r\n\r\n").nth(1).unwrap_or("").to_string()
        }

        // `bulk-file` is disabled -> goes to direct TCP fallback!
        assert_eq!(
            fetch_body(local_port, "/api/assets/photo.png").await,
            "DIRECT"
        );
        // `bulk-snapshot` is still enabled -> goes over QUIC!
        assert_eq!(
            fetch_body(local_port, "/api/orchestration/shell").await,
            "QUIC"
        );

        // Live toggle: re-enable `bulk-file` and disable `bulk-snapshot` without reconnecting!
        mgr.set_disabled_classes(vec!["bulk-snapshot".into()]);
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert_eq!(
            fetch_body(local_port, "/api/assets/photo.png").await,
            "QUIC"
        );
        assert_eq!(
            fetch_body(local_port, "/api/orchestration/shell").await,
            "DIRECT"
        );

        assert_eq!(quic_hits.load(Ordering::Relaxed), 2);
        assert_eq!(fallback_hits.load(Ordering::Relaxed), 2);

        mgr.close_all();
        server.shutdown();
        q_task.abort();
        f_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dead_quic_session_serves_loopback_over_direct_fallback_and_fails_ensure() {
        let temp_dir = temp_cert_dir("dead-session-fallback");

        async fn serve_fixed(listener: TcpListener, body: &'static str) {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let _ = sock.read(&mut buf).await;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        }

        let quic_upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let quic_upstream_addr = quic_upstream.local_addr().unwrap();
        let q_task = tokio::spawn(serve_fixed(quic_upstream, "QUIC"));
        let direct_fallback = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let direct_fallback_addr = direct_fallback.local_addr().unwrap();
        let f_task = tokio::spawn(serve_fixed(direct_fallback, "DIRECT"));

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            quic_upstream_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Off,
        )
        .expect("start server");
        // Route UDP through a bridge we can black-hole, the way a rebooting host disappears
        // without sending CONNECTION_CLOSE.
        let bridge = LossyUdpBridge::start(
            SocketAddr::from((Ipv4Addr::LOCALHOST, server.ready.port)),
            LossSimConfig::symmetric(0.0, 202620),
        )
        .await
        .expect("start UDP bridge");

        let request = TunnelEnsureRequest {
            remote_host: "127.0.0.1".into(),
            quic_port: bridge.client_facing_addr().port(),
            fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
            alpn: Some(DEFAULT_ALPN.into()),
            redundancy_mode: Some(RedundancyMode::Off),
            connect_timeout_ms: Some(800),
            direct_fallback_addr: Some(direct_fallback_addr.to_string()),
            disabled_classes: None,
            path_silence_fallback_ms: Some(1_500),
            prefetch_paths: Vec::new(),
        };
        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let ensured = mgr
            .ensure_tunnel(request.clone())
            .await
            .expect("ensure tunnel");
        let local_port: u16 = ensured
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();

        async fn fetch_body(port: u16, path: &str) -> String {
            let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .unwrap();
            let req =
                format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
            tcp.write_all(req.as_bytes()).await.unwrap();
            let mut resp = Vec::new();
            tokio::time::timeout(Duration::from_secs(10), tcp.read_to_end(&mut resp))
                .await
                .expect("loopback response timeout")
                .unwrap();
            let text = String::from_utf8_lossy(&resp);
            text.split("\r\n\r\n").nth(1).unwrap_or("").to_string()
        }

        assert_eq!(
            fetch_body(local_port, "/api/orchestration/shell").await,
            "QUIC"
        );

        // The server host vanishes silently. Wait past the path-silence limit.
        bridge.set_loss_rates(1.0, 1.0).await.unwrap();
        tokio::time::sleep(Duration::from_millis(2_500)).await;

        // First request pays one failed re-dial, then falls back to direct HTTPS.
        assert_eq!(
            fetch_body(local_port, "/api/orchestration/shell").await,
            "DIRECT"
        );
        // During backoff, requests go straight to the fallback without waiting for a dial.
        let started = std::time::Instant::now();
        assert_eq!(fetch_body(local_port, "/ws").await, "DIRECT");
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "backoff must skip the re-dial, took {:?}",
            started.elapsed()
        );

        // Re-ensuring a dead tunnel must fail so the caller re-checks the server over HTTPS.
        assert!(mgr.ensure_tunnel(request).await.is_err());

        tokio::time::sleep(Duration::from_millis(850)).await;
        let statuses = mgr.get_statuses().await;
        assert_eq!(statuses.len(), 1);
        assert!(!statuses[0].connected);
        assert!(statuses[0].direct_fallback_available);
        assert!(statuses[0].semantic.direct_fallback_connections >= 2);
        assert!(statuses[0].last_reconnect_error.is_some());

        mgr.close_all();
        server.shutdown();
        q_task.abort();
        f_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn zero_rtt_reconnect_prefetches_allowed_readonly_updates_and_rejects_disallowed_paths() {
        assert!(crate::http_proxy::is_reconnect_prefetch_path_allowed(
            "/.well-known/t3/environment"
        ));
        assert!(crate::http_proxy::is_reconnect_prefetch_path_allowed(
            "/api/mobile/android/update"
        ));
        assert!(!crate::http_proxy::is_reconnect_prefetch_path_allowed(
            "/api/orchestration/dispatch"
        ));
        assert!(!crate::http_proxy::is_reconnect_prefetch_path_allowed(
            "/.well-known/t3/environment\r\nX-Injected: 1"
        ));

        let temp_dir = temp_cert_dir("zero-rtt-prefetch");
        let env_hits = Arc::new(AtomicU64::new(0));
        let disallowed_hits = Arc::new(AtomicU64::new(0));

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let env_hits_srv = Arc::clone(&env_hits);
        let disallowed_hits_srv = Arc::clone(&disallowed_hits);
        let srv_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = upstream.accept().await else {
                    break;
                };
                let env_hits = Arc::clone(&env_hits_srv);
                let disallowed_hits = Arc::clone(&disallowed_hits_srv);
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    if first_line.starts_with("GET /.well-known/t3/environment ") {
                        let count = env_hits.fetch_add(1, Ordering::Relaxed) + 1;
                        let body = format!("{{\"environmentId\":\"env-1\",\"seq\":{count}}}");
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else if first_line.contains("/api/orchestration/dispatch") {
                        disallowed_hits.fetch_add(1, Ordering::Relaxed);
                        let _ = sock
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK",
                            )
                            .await;
                    } else {
                        let _ = sock
                            .write_all(
                                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                    }
                });
            }
        });

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Off,
        )
        .expect("start server");

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let req = TunnelEnsureRequest {
            remote_host: "127.0.0.1".into(),
            quic_port: server.ready.port,
            fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
            alpn: Some(DEFAULT_ALPN.into()),
            redundancy_mode: Some(RedundancyMode::Off),
            connect_timeout_ms: Some(2_000),
            direct_fallback_addr: None,
            disabled_classes: None,
            path_silence_fallback_ms: None,
            prefetch_paths: vec![
                "/.well-known/t3/environment".into(),
                "/api/orchestration/dispatch".into(),
            ],
        };

        // 1. Initial connection establishes TLS 1.3 key exchange and caches 0-RTT session tickets.
        let first = mgr
            .ensure_tunnel(req.clone())
            .await
            .expect("initial tunnel");
        assert!(first.bulk_sidecar, "initial bulk sidecar should be ready");
        // Allow TLS 1.3 NewSessionTicket messages to arrive on both interactive and bulk sessions.
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Tear down active connections while preserving cached TLS 1.3 tickets on the manager.
        mgr.close_all();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(env_hits.load(Ordering::Relaxed), 0);

        // 2. Reconnect uses 0-RTT, prefetches `/.well-known/t3/environment` during Flight 1, and
        //    re-establishes the bulk sidecar without an extra STREAM_KIND_CONTROL RTT.
        let second = mgr
            .ensure_tunnel(req)
            .await
            .expect("0-RTT reconnect tunnel");
        assert!(second.bulk_sidecar, "0-RTT bulk sidecar should be ready");
        assert_eq!(
            env_hits.load(Ordering::Relaxed),
            1,
            "server should have prefetched /.well-known/t3/environment during 0-RTT"
        );
        assert_eq!(
            disallowed_hits.load(Ordering::Relaxed),
            0,
            "disallowed mutating path must never be fetched in 0-RTT"
        );

        let local_port: u16 = second
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
            .await
            .unwrap();
        tcp.write_all(
            b"GET /.well-known/t3/environment HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
        let mut raw = Vec::new();
        tcp.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8_lossy(&raw);
        assert!(
            text.contains("X-T3-Quic-0RTT-Prefetch: 1"),
            "expected prefetched response header, got:\n{text}"
        );
        assert!(text.contains("\"environmentId\":\"env-1\""));
        // Serving from prefetch cache must NOT have hit upstream a second time!
        assert_eq!(env_hits.load(Ordering::Relaxed), 1);

        tokio::time::sleep(Duration::from_millis(850)).await;
        let statuses = mgr.get_statuses().await;
        assert_eq!(statuses.len(), 1);
        assert!(
            statuses[0].zero_rtt_attempts >= 1,
            "expected >= 1 0-RTT attempt, got {}",
            statuses[0].zero_rtt_attempts
        );
        assert!(
            statuses[0].zero_rtt_accepted >= 1,
            "expected >= 1 accepted 0-RTT reconnect, got {}",
            statuses[0].zero_rtt_accepted
        );
        assert_eq!(statuses[0].zero_rtt_prefetch_hits, 1);

        mgr.close_all();
        server.shutdown();
        srv_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test]
    async fn detached_quic_bridge_rides_out_upstream_restart_without_dropping_requests() {
        let temp_dir = std::env::temp_dir().join(format!(
            "t3-quic-detach-handover-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();

        let upstream1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream1_addr = upstream1.local_addr().unwrap();
        let srv1 = tokio::spawn(async move {
            while let Ok((mut sock, _)) = upstream1.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\ngen1",
                        )
                        .await;
                });
            }
        });

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream1_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Off,
        )
        .expect("start server");

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let tunnel = mgr
            .ensure_tunnel(TunnelEnsureRequest {
                remote_host: "127.0.0.1".into(),
                quic_port: server.ready.port,
                fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
                alpn: Some(DEFAULT_ALPN.into()),
                redundancy_mode: Some(RedundancyMode::Off),
                connect_timeout_ms: Some(2_000),
                direct_fallback_addr: None,
                disabled_classes: None,
                path_silence_fallback_ms: None,
                prefetch_paths: Vec::new(),
            })
            .await
            .expect("ensure tunnel");
        let local_port: u16 = tunnel
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();

        // Confirm gen1 works over QUIC.
        {
            let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
                .await
                .unwrap();
            tcp.write_all(b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut raw = Vec::new();
            tcp.read_to_end(&mut raw).await.unwrap();
            assert!(String::from_utf8_lossy(&raw).contains("gen1"));
        }

        // Simulate T3 restart handover: bridge detaches, gen1 stops listening.
        server.set_detached(true);
        srv1.abort();
        let _ = srv1.await;

        // Fire an HTTP request over the surviving QUIC session while upstream is completely down.
        let req_task = tokio::spawn(async move {
            let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
                .await
                .unwrap();
            tcp.write_all(b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut raw = Vec::new();
            tcp.read_to_end(&mut raw).await.unwrap();
            String::from_utf8_lossy(&raw).into_owned()
        });

        // Wait 250ms before successor T3 binds and reattaches to the bridge.
        tokio::time::sleep(Duration::from_millis(250)).await;
        let upstream2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream2_addr = upstream2.local_addr().unwrap();
        let srv2 = tokio::spawn(async move {
            while let Ok((mut sock, _)) = upstream2.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\ngen2",
                        )
                        .await;
                });
            }
        });
        server.set_upstream(upstream2_addr);
        server.set_detached(false);

        let reply = tokio::time::timeout(Duration::from_secs(5), req_task)
            .await
            .expect("request should not time out during handover")
            .unwrap();
        assert!(
            reply.contains("200 OK") && reply.contains("gen2"),
            "expected gen2 response after handover, got:\n{reply}"
        );

        mgr.close_all();
        server.shutdown();
        srv2.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn quic_session_zero_rtt_reconnect_and_stale_refresh_survive_dead_tcp_fallback() {
        let temp_dir = temp_cert_dir("dead-tcp-fallback");

        let quic_upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let quic_upstream_addr = quic_upstream.local_addr().unwrap();
        let q_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = quic_upstream.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.starts_with("GET /ws ") {
                        let _ = sock
                            .write_all(
                                b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\nws-ok",
                            )
                            .await;
                    } else {
                        let _ = sock
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nQUIC",
                            )
                            .await;
                    }
                });
            }
        });

        // Dead TCP fallback: bind and immediately drop listener so TCP connections get ECONNREFUSED.
        let dead_tcp_addr = {
            let dead = TcpListener::bind("127.0.0.1:0").await.unwrap();
            dead.local_addr().unwrap()
        };

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            quic_upstream_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Off,
        )
        .expect("start server");

        let bridge = LossyUdpBridge::start(
            SocketAddr::from((Ipv4Addr::LOCALHOST, server.ready.port)),
            LossSimConfig::symmetric(0.0, 202630),
        )
        .await
        .expect("start UDP bridge");

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let mut req = TunnelEnsureRequest {
            remote_host: "127.0.0.1".into(),
            quic_port: bridge.client_facing_addr().port(),
            fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
            alpn: Some(DEFAULT_ALPN.into()),
            redundancy_mode: Some(RedundancyMode::Off),
            connect_timeout_ms: Some(1_000),
            direct_fallback_addr: Some(dead_tcp_addr.to_string()),
            // Initially disable bulk-file, then verify ensure_tunnel with Some(vec![]) clears it.
            disabled_classes: Some(vec!["bulk-file".into()]),
            path_silence_fallback_ms: Some(1_200),
            prefetch_paths: vec!["/.well-known/t3/environment".into()],
        };

        let ensured = mgr
            .ensure_tunnel(req.clone())
            .await
            .expect("initial tunnel");
        let local_port: u16 = ensured
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();

        async fn fetch_raw(port: u16, request: &str) -> String {
            let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .unwrap();
            tcp.write_all(request.as_bytes()).await.unwrap();
            let mut resp = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), tcp.read_to_end(&mut resp))
                .await
                .expect("loopback response timeout")
                .unwrap();
            String::from_utf8_lossy(&resp).into_owned()
        }

        // 1. Re-enabling all classes via ensure_tunnel(disabled_classes: Some([])) must clear
        //    previous disable state so bulk-file routes over QUIC instead of dead TCP.
        req.disabled_classes = Some(Vec::new());
        mgr.ensure_tunnel(req.clone())
            .await
            .expect("ensure clearing disabled_classes");
        let asset_resp = fetch_raw(
            local_port,
            "GET /api/assets/photo.png HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            asset_resp.ends_with("QUIC"),
            "expected QUIC response after clearing disabled_classes, got: {asset_resp}"
        );

        // 2. WebSocket upgrade works over QUIC while direct TCP fallback is dead.
        let ws_resp = fetch_raw(
            local_port,
            "GET /ws HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n",
        )
        .await;
        assert!(
            ws_resp.contains("101 Switching Protocols") && ws_resp.ends_with("ws-ok"),
            "expected WS upgrade over QUIC, got: {ws_resp}"
        );

        // Allow TLS 1.3 NewSessionTicket + handover tick to settle before simulating UDP outage.
        tokio::time::sleep(Duration::from_millis(200)).await;

        // 3. Simulate brief UDP outage past path_silence_limit (750ms tick + 1200ms silence)
        //    so the tunnel enters reconnect_backoff, then restore UDP.
        bridge.set_loss_rates(1.0, 1.0).await.unwrap();
        tokio::time::sleep(Duration::from_millis(2_200)).await;
        // Trigger one failed re-dial so reconnect_backoff is active.
        assert!(mgr.ensure_tunnel(req.clone()).await.is_err());

        // Restore UDP immediately (while reconnect_backoff is still pending!).
        bridge.set_loss_rates(0.0, 0.0).await.unwrap();
        // Explicit ensure_tunnel must bypass reconnect_backoff and re-dial QUIC immediately over UDP.
        let reconnected = mgr
            .ensure_tunnel(req.clone())
            .await
            .expect("ensure_tunnel must bypass backoff and reconnect over UDP");
        assert_eq!(reconnected.local_http_base_url, ensured.local_http_base_url);

        let after_reconnect = fetch_raw(
            local_port,
            "GET /api/orchestration/shell HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            after_reconnect.ends_with("QUIC"),
            "expected QUIC response after backoff-bypass reconnect, got: {after_reconnect}"
        );

        // 4. Verify status reports connected via QUIC after backoff-bypass reconnect.
        tokio::time::sleep(Duration::from_millis(850)).await;
        let statuses = mgr.get_statuses().await;
        assert_eq!(statuses.len(), 1);
        assert!(
            statuses[0].connected,
            "tunnel must report connected over QUIC"
        );
        assert!(statuses[0].reconnects >= 1);
        assert!(statuses[0].zero_rtt_attempts >= 1);
        assert!(statuses[0].last_reconnect_error.is_none());
        assert!(statuses[0].disabled_classes.is_empty());

        // 5. Verify a fresh 0-RTT reconnect from cached TLS 1.3 tickets succeeds purely over UDP
        //    even while direct TCP fallback is dead.
        mgr.close_all();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let zero_rtt_ensured = mgr
            .ensure_tunnel(req)
            .await
            .expect("0-RTT reconnect must succeed over UDP while TCP is dead");
        let zero_rtt_port: u16 = zero_rtt_ensured
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let zero_rtt_resp = fetch_raw(
            zero_rtt_port,
            "GET /api/orchestration/shell HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            zero_rtt_resp.ends_with("QUIC"),
            "expected QUIC response after 0-RTT reconnect, got: {zero_rtt_resp}"
        );
        tokio::time::sleep(Duration::from_millis(850)).await;
        let zero_rtt_statuses = mgr.get_statuses().await;
        assert_eq!(zero_rtt_statuses.len(), 1);
        assert!(zero_rtt_statuses[0].connected);
        assert!(zero_rtt_statuses[0].zero_rtt_accepted >= 1);

        mgr.close_all();
        server.shutdown();
        q_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test]
    async fn multi_stream_rpc_isolates_lanes_priorities_cancellation_and_telemetry() {
        let temp_dir = temp_cert_dir("multistream-rpc");
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();

        let (stalled_cancelled_tx, stalled_cancelled_rx) = oneshot::channel::<()>();
        let stalled_cancelled_tx = Arc::new(std::sync::Mutex::new(Some(stalled_cancelled_tx)));
        let (thread_second_chunk_tx, thread_second_chunk_rx) = oneshot::channel::<()>();
        let thread_second_chunk_rx =
            Arc::new(tokio::sync::Mutex::new(Some(thread_second_chunk_rx)));

        let stalled_cancel_clone = Arc::clone(&stalled_cancelled_tx);
        let thread_trigger_clone = Arc::clone(&thread_second_chunk_rx);
        let upstream_task = tokio::spawn(async move {
            while let Ok((tcp, _)) = upstream.accept().await {
                let stalled_cancel = Arc::clone(&stalled_cancel_clone);
                let thread_trigger = Arc::clone(&thread_trigger_clone);
                tokio::spawn(async move {
                    let (read_half, mut write_half) = tcp.into_split();
                    let mut reader = BufReader::new(read_half);
                    let mut req_line = String::new();
                    if reader.read_line(&mut req_line).await.is_err() {
                        return;
                    }
                    let mut headers = HashMap::new();
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        if line == "\r\n" || line == "\n" {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':') {
                            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                        }
                    }
                    let content_len: usize = headers
                        .get("content-length")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    let mut body = vec![0u8; content_len];
                    if content_len > 0 && reader.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    let body_str = String::from_utf8_lossy(&body);
                    let lane_header = headers.get("x-t3-rpc-lane").cloned().unwrap_or_default();

                    if req_line.contains("mode=stalled") {
                        // Emit HTTP 200 chunked headers + one chunk, then stall waiting for client cancel.
                        let _ = write_half
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Type: application/ndjson\r\nTransfer-Encoding: chunked\r\n\r\n",
                            )
                            .await;
                        let first = format!("{{\"lane\":\"{lane_header}\",\"seq\":1}}\n");
                        let chunk = format!("{:x}\r\n{first}\r\n", first.len());
                        let _ = write_half.write_all(chunk.as_bytes()).await;
                        let _ = write_half.flush().await;
                        // Wait until QUIC server drops TCP on client reset.
                        let mut drain = [0u8; 64];
                        loop {
                            match reader.read(&mut drain).await {
                                Ok(0) | Err(_) => {
                                    if let Ok(mut slot) = stalled_cancel.lock()
                                        && let Some(tx) = slot.take()
                                    {
                                        let _ = tx.send(());
                                    }
                                    break;
                                }
                                Ok(_) => {}
                            }
                        }
                    } else if req_line.contains("mode=thread") {
                        // Streaming subscription that stays open while sibling stalled stream is cancelled.
                        let _ = write_half
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Type: application/ndjson\r\nTransfer-Encoding: chunked\r\n\r\n",
                            )
                            .await;
                        let c1 = "{\"event\":\"chunk1-🚀\"}\n";
                        let _ = write_half
                            .write_all(format!("{:x}\r\n{c1}\r\n", c1.len()).as_bytes())
                            .await;
                        let _ = write_half.flush().await;

                        if let Some(rx) = thread_trigger.lock().await.take() {
                            let _ = rx.await;
                        }
                        let c2 = "{\"event\":\"chunk2-after-cancel\"}\n";
                        let _ = write_half
                            .write_all(format!("{:x}\r\n{c2}\r\n0\r\n\r\n", c2.len()).as_bytes())
                            .await;
                        let _ = write_half.flush().await;
                    } else {
                        // Fast unary rpc-actions echo proving zero HOL blocking from stalled read stream.
                        let auth = headers.get("authorization").cloned().unwrap_or_default();
                        let resp_body = format!(
                            "{{\"lane\":\"{lane_header}\",\"auth\":\"{auth}\",\"echo\":{body_str}}}\n"
                        );
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/ndjson\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                            resp_body.len()
                        );
                        let _ = write_half.write_all(resp.as_bytes()).await;
                        let _ = write_half.flush().await;
                    }
                });
            }
        });

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Off,
        )
        .expect("start quic server");
        assert!(server.ready.quic_rpc_streams);

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<QuicRpcStreamEvent>();
        mgr.set_rpc_event_callback(Some(Arc::new(move |ev| {
            let _ = ev_tx.send(ev);
        })));

        let ensured = mgr
            .ensure_tunnel(TunnelEnsureRequest {
                remote_host: "127.0.0.1".into(),
                quic_port: server.ready.port,
                fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
                alpn: Some(DEFAULT_ALPN.into()),
                redundancy_mode: Some(RedundancyMode::Off),
                connect_timeout_ms: Some(2_000),
                direct_fallback_addr: None,
                disabled_classes: None,
                path_silence_fallback_ms: None,
                prefetch_paths: Vec::new(),
            })
            .await
            .expect("ensure tunnel");
        assert!(!ensured.tunnel_key.is_empty());

        // 1. Open stalled rpc-reads stream + streaming rpc-thread subscription.
        let stalled_id = mgr
            .open_rpc_stream(QuicRpcStreamOpenRequest {
                tunnel_key: ensured.tunnel_key.clone(),
                lane: RpcLane::RpcReads,
                path: "/api/rpc/quic?mode=stalled".into(),
                headers: HashMap::new(),
                body: "{\"tag\":\"read\"}".into(),
                channel: None,
            })
            .await
            .expect("open stalled read stream");

        let thread_id = mgr
            .open_rpc_stream(QuicRpcStreamOpenRequest {
                tunnel_key: ensured.tunnel_key.clone(),
                lane: RpcLane::RpcThread,
                path: "/api/rpc/quic?mode=thread".into(),
                headers: HashMap::new(),
                body: "{\"tag\":\"thread\"}".into(),
                channel: None,
            })
            .await
            .expect("open thread stream");

        // Wait for first chunks on both streams.
        let mut saw_stalled_chunk = false;
        let mut saw_thread_chunk1 = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !(saw_stalled_chunk && saw_thread_chunk1) {
            let ev = tokio::time::timeout_at(deadline, ev_rx.recv())
                .await
                .expect("initial chunks timeout")
                .expect("event channel open");
            if let QuicRpcStreamEvent::Data { stream_id, data } = ev {
                if stream_id == stalled_id && data.contains("\"lane\":\"rpc-reads\"") {
                    saw_stalled_chunk = true;
                } else if stream_id == thread_id && data.contains("chunk1-🚀") {
                    saw_thread_chunk1 = true;
                }
            }
        }

        // 2. While stalled_id is stuck, open high-priority rpc-actions stream; it MUST complete immediately.
        let mut action_headers = HashMap::new();
        action_headers.insert("Authorization".into(), "Bearer test-token".into());
        let action_id = mgr
            .open_rpc_stream(QuicRpcStreamOpenRequest {
                tunnel_key: ensured.tunnel_key.clone(),
                lane: RpcLane::RpcActions,
                path: "/api/rpc/quic?mode=action".into(),
                headers: action_headers,
                body: "{\"ok\":true}".into(),
                channel: None,
            })
            .await
            .expect("open action stream");

        let mut action_body = String::new();
        let mut action_ended = false;
        let action_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !action_ended {
            let ev = tokio::time::timeout_at(action_deadline, ev_rx.recv())
                .await
                .expect("action stream must not be blocked by stalled read stream")
                .expect("event channel open");
            match ev {
                QuicRpcStreamEvent::Data { stream_id, data } if stream_id == action_id => {
                    action_body.push_str(&data);
                }
                QuicRpcStreamEvent::End { stream_id } if stream_id == action_id => {
                    action_ended = true;
                }
                _ => {}
            }
        }
        assert!(
            action_body.contains("\"lane\":\"rpc-actions\""),
            "body={action_body}"
        );
        assert!(
            action_body.contains("\"auth\":\"Bearer test-token\""),
            "body={action_body}"
        );
        assert!(action_body.contains("\"ok\":true"), "body={action_body}");

        // 3. Cancel ONLY the stalled rpc-reads stream; upstream TCP must abort promptly while thread_id survives.
        mgr.close_rpc_stream(stalled_id);
        tokio::time::timeout(Duration::from_secs(2), stalled_cancelled_rx)
            .await
            .expect("server must drop upstream TCP promptly when client cancels QUIC RPC stream")
            .expect("cancel signal");

        // Trigger second chunk on sibling rpc-thread stream and verify clean delivery + End.
        let _ = thread_second_chunk_tx.send(());
        let mut saw_thread_chunk2 = false;
        let mut thread_ended = false;
        let thread_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !thread_ended {
            let ev = tokio::time::timeout_at(thread_deadline, ev_rx.recv())
                .await
                .expect("sibling thread stream must stay alive after stalled stream cancellation")
                .expect("event channel open");
            match ev {
                QuicRpcStreamEvent::Data { stream_id, data } if stream_id == thread_id => {
                    if data.contains("chunk2-after-cancel") {
                        saw_thread_chunk2 = true;
                    }
                }
                QuicRpcStreamEvent::End { stream_id } if stream_id == thread_id => {
                    thread_ended = true;
                }
                _ => {}
            }
        }
        assert!(saw_thread_chunk2);

        // 4. Verify per-lane priority order and telemetry snapshot counts.
        assert!(
            RpcLane::RpcActions.quic_stream_priority() > RpcLane::RpcConfig.quic_stream_priority()
        );
        assert!(
            RpcLane::RpcConfig.quic_stream_priority() > RpcLane::RpcShell.quic_stream_priority()
        );
        assert!(
            RpcLane::RpcShell.quic_stream_priority() > RpcLane::RpcThread.quic_stream_priority()
        );
        assert!(
            RpcLane::RpcThread.quic_stream_priority() > RpcLane::RpcTerminal.quic_stream_priority()
        );
        assert!(
            RpcLane::RpcTerminal.quic_stream_priority() > RpcLane::RpcReads.quic_stream_priority()
        );
        assert!(
            RpcLane::RpcReads.quic_stream_priority() > RpcLane::RpcTelemetry.quic_stream_priority()
        );

        tokio::time::sleep(Duration::from_millis(850)).await;
        let statuses = mgr.get_statuses().await;
        assert_eq!(statuses.len(), 1);
        let sem = &statuses[0].semantic;
        assert_eq!(
            sem.rpc_lane_streams[usize::from(RpcLane::RpcActions.to_wire_byte())],
            1
        );
        assert_eq!(
            sem.rpc_lane_streams[usize::from(RpcLane::RpcReads.to_wire_byte())],
            1
        );
        assert_eq!(
            sem.rpc_lane_streams[usize::from(RpcLane::RpcThread.to_wire_byte())],
            1
        );
        assert!(sem.rpc_lane_bytes[usize::from(RpcLane::RpcActions.to_wire_byte())] > 0);
        assert!(sem.rpc_lane_bytes[usize::from(RpcLane::RpcThread.to_wire_byte())] > 0);
        assert_eq!(
            sem.rpc_lane_active_streams,
            [0; crate::semantic::RPC_LANE_COUNT]
        );

        mgr.close_all();
        server.shutdown();
        upstream_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test]
    async fn all_seven_rpc_lanes_bulk_snapshot_direct_file_and_throughput_telemetry() {
        let temp_dir = temp_cert_dir("all-lanes-and-stats");
        let snapshot_payload = "S".repeat(32 * 1024);
        let file_payload = vec![0x5Au8; 48 * 1024];
        let upload_payload = vec![0xA5u8; 40 * 1024];

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let snap_clone = snapshot_payload.clone();
        let file_clone = file_payload.clone();
        let upstream_task = tokio::spawn(async move {
            while let Ok((tcp, _)) = upstream.accept().await {
                let snap = snap_clone.clone();
                let file = file_clone.clone();
                tokio::spawn(async move {
                    let (read_half, mut write_half) = tcp.into_split();
                    let mut reader = BufReader::new(read_half);
                    let mut req_line = String::new();
                    if reader.read_line(&mut req_line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let mut headers = HashMap::new();
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0
                            || line == "\r\n"
                            || line == "\n"
                        {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':') {
                            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                        }
                    }
                    let content_len: usize = headers
                        .get("content-length")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    let mut body = vec![0u8; content_len];
                    if content_len > 0 && reader.read_exact(&mut body).await.is_err() {
                        return;
                    }

                    if req_line.starts_with("POST /api/rpc/quic") {
                        let lane = headers.get("x-t3-rpc-lane").cloned().unwrap_or_default();
                        let resp_body = format!("{{\"lane\":\"{lane}\",\"ok\":true}}\n");
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                            resp_body.len()
                        );
                        let _ = write_half.write_all(resp.as_bytes()).await;
                    } else if req_line.starts_with("GET /api/orchestration/threads/t1/snapshot") {
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-T3-Transport-Class: bulk-snapshot\r\nX-T3-Bulk-Priority: 0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{snap}",
                            snap.len()
                        );
                        let _ = write_half.write_all(resp.as_bytes()).await;
                    } else if req_line.starts_with("GET /api/assets/test.bin") {
                        let head = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nX-T3-Transport-Class: bulk-file\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            file.len()
                        );
                        let _ = write_half.write_all(head.as_bytes()).await;
                        let _ = write_half.write_all(&file).await;
                    } else if req_line.starts_with("POST /api/attachments/upload/t1") {
                        let resp_body = format!("{{\"received\":{}}}", body.len());
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                            resp_body.len()
                        );
                        let _ = write_half.write_all(resp.as_bytes()).await;
                    }
                    let _ = write_half.flush().await;
                });
            }
        });

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Off,
        )
        .expect("start quic server");

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<QuicRpcStreamEvent>();
        mgr.set_rpc_event_callback(Some(Arc::new(move |ev| {
            let _ = ev_tx.send(ev);
        })));

        let ensured = mgr
            .ensure_tunnel(TunnelEnsureRequest {
                remote_host: "127.0.0.1".into(),
                quic_port: server.ready.port,
                fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
                alpn: Some(DEFAULT_ALPN.into()),
                redundancy_mode: Some(RedundancyMode::Off),
                connect_timeout_ms: Some(2_000),
                direct_fallback_addr: None,
                disabled_classes: None,
                path_silence_fallback_ms: None,
                prefetch_paths: Vec::new(),
            })
            .await
            .expect("ensure tunnel");
        assert!(ensured.bulk_sidecar);

        // 1. Open and complete one RPC stream on EVERY SINGLE ONE of the 7 logical lanes.
        let mut pending_end = std::collections::HashSet::new();
        for lane in RpcLane::ALL {
            let id = mgr
                .open_rpc_stream(QuicRpcStreamOpenRequest {
                    tunnel_key: ensured.tunnel_key.clone(),
                    lane,
                    path: "/api/rpc/quic?orchestrationProtocol=2".into(),
                    headers: HashMap::new(),
                    body: format!("{{\"lane\":\"{}\"}}\n", lane.as_str()),
                    channel: None,
                })
                .await
                .expect("open lane stream");
            pending_end.insert(id);
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !pending_end.is_empty() {
            let ev = tokio::time::timeout_at(deadline, ev_rx.recv())
                .await
                .expect("rpc lane completion timeout")
                .expect("event channel");
            if let QuicRpcStreamEvent::End { stream_id } = ev {
                pending_end.remove(&stream_id);
            }
        }

        // 2. Fetch P0 thread snapshot over loopback HTTP -> promoted to bulk sidecar.
        let local_port: u16 = ensured
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let mut tcp = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
            .await
            .expect("connect loopback");
        tcp.write_all(
            b"GET /api/orchestration/threads/t1/snapshot HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
        let mut resp_bytes = Vec::new();
        tcp.read_to_end(&mut resp_bytes).await.unwrap();
        let resp_str = String::from_utf8_lossy(&resp_bytes);
        assert!(resp_str.contains(&snapshot_payload));

        // 3. Direct-to-disk download and HTTP bulk upload over loopback.
        let download_dest = temp_dir.join("downloaded.bin");
        let dl = mgr
            .download_file_to_path(DirectFileDownloadRequest {
                tunnel_key: Some(ensured.tunnel_key.clone()),
                remote_host: None,
                path: "/api/assets/test.bin".into(),
                headers: HashMap::new(),
                dest_path: download_dest.display().to_string(),
                priority: 1,
            })
            .await
            .expect("direct download");
        assert_eq!(dl.bytes_written, file_payload.len() as u64);

        let mut upload_tcp = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
            .await
            .expect("connect loopback for upload");
        let upload_head = format!(
            "POST /api/attachments/upload/t1 HTTP/1.1\r\nHost: 127.0.0.1\r\nX-T3-Transport-Class: bulk-file\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            upload_payload.len()
        );
        upload_tcp.write_all(upload_head.as_bytes()).await.unwrap();
        upload_tcp.write_all(&upload_payload).await.unwrap();
        let mut upload_resp = Vec::new();
        upload_tcp.read_to_end(&mut upload_resp).await.unwrap();
        assert!(
            String::from_utf8_lossy(&upload_resp)
                .contains(&format!("\"received\":{}", upload_payload.len()))
        );

        // Immediately verify live status overlay (without waiting for 2s handover ticker)
        // and verify include_history = false omits history arrays.
        let summary_only = mgr.get_statuses_with_options(false).await;
        assert_eq!(summary_only.len(), 1);
        assert!(summary_only[0].history_5m.is_empty());
        assert!(summary_only[0].history_1h.is_empty());

        let live = mgr.get_statuses().await;
        assert_eq!(live.len(), 1);
        let sem = &live[0].semantic;
        let bulk = &live[0].bulk;
        for lane in RpcLane::ALL {
            let idx = usize::from(lane.to_wire_byte());
            assert_eq!(
                sem.rpc_lane_streams[idx],
                1,
                "lane {} missing stream count",
                lane.as_str()
            );
            assert!(
                sem.rpc_lane_bytes[idx] > 0,
                "lane {} missing bytes",
                lane.as_str()
            );
        }
        assert!(sem.streams_control >= 6);
        assert_eq!(sem.streams_terminal, 1);
        assert!(sem.bytes_control > 0);
        assert!(sem.bytes_terminal > 0);
        assert!(sem.bytes_bulk_snapshot >= snapshot_payload.len() as u64);
        assert!(sem.bytes_bulk_file >= (file_payload.len() + upload_payload.len()) as u64);
        assert!(sem.bytes_up >= upload_payload.len() as u64);
        assert!(sem.bytes_down >= (snapshot_payload.len() + file_payload.len()) as u64);
        assert_eq!(bulk.bulk_priority_0_transfers, 1);
        assert_eq!(bulk.direct_file_transfers, 1);
        assert_eq!(bulk.bulk_file_transfers, 2);

        // Wait for one 2s telemetry tick and confirm non-zero throughput & class rate buckets.
        // Transfers may straddle a 2s tick boundary under load, so check across all recorded samples.
        tokio::time::sleep(Duration::from_millis(2_200)).await;
        let after_tick = mgr.get_statuses().await;
        assert!(
            after_tick[0]
                .history_5m
                .iter()
                .any(|s| s.down_bytes_per_sec > 0)
                && after_tick[0]
                    .history_5m
                    .iter()
                    .any(|s| s.up_bytes_per_sec > 0),
            "5m history must record non-zero up/down throughput: {:?}",
            after_tick[0].history_5m
        );
        assert!(
            after_tick[0]
                .history_1h
                .iter()
                .any(|s| s.down_bytes_per_sec > 0)
                && after_tick[0]
                    .history_1h
                    .iter()
                    .any(|s| s.up_bytes_per_sec > 0),
            "1h history must reflect live non-zero throughput: {:?}",
            after_tick[0].history_1h
        );
        for class in [
            TransportClass::Control,
            TransportClass::Terminal,
            TransportClass::BulkSnapshot,
            TransportClass::BulkFile,
        ] {
            let idx = usize::from(class.to_wire_byte());
            assert!(
                after_tick[0]
                    .history_5m
                    .iter()
                    .any(|s| s.class_bytes_per_sec[idx] > 0),
                "5m history missing non-zero throughput for class {class:?}: {:?}",
                after_tick[0].history_5m
            );
        }

        mgr.close_all();
        server.shutdown();
        upstream_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[tokio::test]
    async fn concurrent_ensure_tunnel_coalesces_and_high_rtt_does_not_block_on_bulk_sidecar() {
        let temp_dir = temp_cert_dir("high-rtt-coalesce");
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            &temp_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Auto,
        )
        .expect("start quic server");

        // Simulate a 160ms+ WAN link (80ms each way) with 5% packet loss.
        let bridge = LossyUdpBridge::start(
            format!("127.0.0.1:{}", server.ready.port).parse().unwrap(),
            LossSimConfig::with_jitter(0.05, 80, 10, 202624),
        )
        .await
        .expect("start high-RTT UDP bridge");

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let make_req = || TunnelEnsureRequest {
            remote_host: "127.0.0.1".into(),
            quic_port: bridge.client_facing_addr().port(),
            fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
            alpn: Some(DEFAULT_ALPN.into()),
            redundancy_mode: Some(RedundancyMode::Auto),
            connect_timeout_ms: Some(5_000),
            direct_fallback_addr: None,
            disabled_classes: None,
            path_silence_fallback_ms: None,
            prefetch_paths: Vec::new(),
        };

        let started = std::time::Instant::now();
        let (first, second) =
            tokio::join!(mgr.ensure_tunnel(make_req()), mgr.ensure_tunnel(make_req()));
        let elapsed = started.elapsed();
        let r1 = first.expect("first ensure");
        let r2 = second.expect("second ensure");
        assert_eq!(r1.tunnel_key, r2.tunnel_key);
        assert_eq!(r1.local_http_base_url, r2.local_http_base_url);
        assert!(
            r1.rtt_ms >= 80.0,
            "expected WAN RTT >= 80ms, got {}",
            r1.rtt_ms
        );
        assert!(
            elapsed < Duration::from_millis(2_000),
            "high-RTT ensure_tunnel must not stall behind bulk sidecar (took {elapsed:?})"
        );

        // Background bulk sidecar must still finish attaching without being cancelled.
        let bulk_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        let mut bulk_ready = false;
        while tokio::time::Instant::now() < bulk_deadline {
            let statuses = mgr.get_statuses().await;
            if statuses.first().is_some_and(|s| s.bulk.bulk_ready) {
                bulk_ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            bulk_ready,
            "background bulk sidecar should attach on high-RTT link"
        );

        mgr.close_all();
        server.shutdown();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }
}
