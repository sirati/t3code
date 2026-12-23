//! Reusable QUIC flaky-link + parallel bulk server frontend backed by `quinn-flaky` and
//! `quinn-bulk`, with hot-swappable upstream TCP address so T3 server restarts and update
//! handoffs keep active interactive and bulk QUIC connections alive.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use quinn_flaky::{AdaptiveRedundancySocket, spawn_quinn_loss_feeder};
use serde::Serialize;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};

use crate::bulk::{
    BulkMetricsAtomic, BulkPlane, DEFAULT_BULK_PIPELINE_DEPTH, server_accept_bulk_bind,
    server_send_bulk_bind_ack,
};
use crate::http_proxy::{
    STREAM_KIND_BULK_BATCH, STREAM_KIND_CONTROL, STREAM_KIND_DIRECT_FILE, STREAM_KIND_HTTP_BULK,
    STREAM_KIND_PREVIEW_VIDEO, STREAM_KIND_RAW_TCP, STREAM_KIND_RECONNECT_PREFETCH,
    bridge_quic_and_tcp, handle_server_bulk_batch_stream, handle_server_direct_file_stream,
    handle_server_http_bulk_stream, server_read_reconnect_prefetch_req,
    server_write_reconnect_prefetch_resp,
};
use crate::preview_video::{PreviewVideoMetricsAtomic, handle_server_preview_video_stream};
use crate::redundancy::{RedundancyMode, apply_redundancy_mode, server_redundancy_config};
use crate::semantic::TransportClass;
use crate::tls::load_or_create_server_identity;
use crate::transport::{
    LEGACY_ALPN, build_bulk_server_config, build_endpoint_config, build_interactive_server_config,
    is_bulk_initial_dcid,
};

const BULK_SESSION_TTL: Duration = Duration::from_secs(60 * 60);

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QuicServerReady {
    pub listen_addr: String,
    pub port: u16,
    pub fingerprint_sha256: String,
    pub alpn: String,
    pub adaptive_redundancy: bool,
    pub bulk_sidecar: bool,
    pub bulk_pipeline_depth: u32,
}

pub struct QuicServerHandle {
    pub ready: QuicServerReady,
    pub socket: Arc<AdaptiveRedundancySocket>,
    pub endpoint: quinn::Endpoint,
    upstream_tx: watch::Sender<SocketAddr>,
    shutdown_tx: watch::Sender<bool>,
}

impl QuicServerHandle {
    pub fn set_upstream(&self, upstream: SocketAddr) {
        let _ = self.upstream_tx.send(upstream);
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
    fn spawn(server_metrics: Arc<BulkMetricsAtomic>) -> Self {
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

fn negotiated_alpn(conn: &quinn::Connection) -> Option<String> {
    conn.handshake_data()
        .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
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

    let socket = AdaptiveRedundancySocket::bind(listen_addr, server_redundancy_config(mode))
        .map_err(|e| format!("failed to bind QUIC UDP socket on {listen_addr}: {e}"))?;
    let bound_addr = socket
        .local_addr()
        .map_err(|e| format!("failed to query bound UDP address: {e}"))?;

    let interactive_server_cfg = build_interactive_server_config(&identity, &alpn)?;
    let (bulk_server_cfg, _bulk_cc_bridge) = build_bulk_server_config(&identity, &socket)?;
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

    let ready = QuicServerReady {
        listen_addr: bound_addr.to_string(),
        port: bound_addr.port(),
        fingerprint_sha256: identity.fingerprint_sha256,
        alpn,
        adaptive_redundancy: !matches!(mode, RedundancyMode::Off),
        bulk_sidecar: true,
        bulk_pipeline_depth: DEFAULT_BULK_PIPELINE_DEPTH as u32,
    };

    let (upstream_tx, upstream_rx) = watch::channel(initial_upstream);
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let server_metrics = Arc::new(BulkMetricsAtomic::default());
    let registry = BulkSessionRegistry::spawn(server_metrics);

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
                    let upstream_watch = upstream_rx.clone();
                    let reg = registry.clone();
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
                        let is_legacy = negotiated_alpn(&conn).as_deref() == Some(LEGACY_ALPN);

                        if is_legacy {
                            while let Ok((send, recv)) = conn.accept_bi().await {
                                let upstream = *upstream_watch.borrow();
                                tokio::spawn(async move {
                                    if let Ok(tcp) = TcpStream::connect(upstream).await {
                                        bridge_quic_and_tcp(send, recv, tcp).await;
                                    }
                                });
                            }
                            return;
                        }

                        // v2 interactive session: supports STREAM_KIND_CONTROL, STREAM_KIND_RAW_TCP,
                        // STREAM_KIND_HTTP_BULK, STREAM_KIND_BULK_BATCH, STREAM_KIND_DIRECT_FILE,
                        // and STREAM_KIND_PREVIEW_VIDEO (unreliable QUIC DATAGRAM live video).
                        let (bulk_tx, bulk_rx) = watch::channel::<Option<Arc<BulkPlane>>>(None);
                        let video_metrics = Arc::new(PreviewVideoMetricsAtomic::default());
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
                                    let upstream = *upstream_watch.borrow();
                                    tokio::spawn(async move {
                                        if let Ok(tcp) = TcpStream::connect(upstream).await {
                                            bridge_quic_and_tcp(send, recv, tcp).await;
                                        }
                                    });
                                }
                                STREAM_KIND_HTTP_BULK => {
                                    let upstream = *upstream_watch.borrow();
                                    let bulk = bulk_rx.borrow().clone();
                                    tokio::spawn(async move {
                                        handle_server_http_bulk_stream(send, recv, upstream, bulk)
                                            .await;
                                    });
                                }
                                STREAM_KIND_BULK_BATCH => {
                                    let upstream = *upstream_watch.borrow();
                                    let bulk = bulk_rx.borrow().clone();
                                    tokio::spawn(async move {
                                        handle_server_bulk_batch_stream(send, recv, upstream, bulk)
                                            .await;
                                    });
                                }
                                STREAM_KIND_DIRECT_FILE => {
                                    let upstream = *upstream_watch.borrow();
                                    let bulk = bulk_rx.borrow().clone();
                                    tokio::spawn(async move {
                                        handle_server_direct_file_stream(
                                            send, recv, upstream, bulk,
                                        )
                                        .await;
                                    });
                                }
                                STREAM_KIND_PREVIEW_VIDEO => {
                                    let upstream = *upstream_watch.borrow();
                                    let video_conn = conn.clone();
                                    let vm = Arc::clone(&video_metrics);
                                    tokio::spawn(async move {
                                        handle_server_preview_video_stream(
                                            video_conn, send, recv, upstream, vm,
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
                                    let upstream = *upstream_watch.borrow();
                                    tokio::spawn(async move {
                                        server_write_reconnect_prefetch_resp(
                                            send,
                                            upstream,
                                            prefetch_req.paths,
                                            bulk_max_depth,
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
        socket,
        endpoint,
        upstream_tx,
        shutdown_tx,
    })
}
