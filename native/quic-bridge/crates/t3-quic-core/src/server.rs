//! Reusable QUIC flaky-link server frontend with hot-swappable upstream TCP address
//! so T3 server restarts and update handoffs keep active QUIC connections alive.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use serde::Serialize;
use tokio::net::TcpStream;
use tokio::sync::watch;

use crate::monitor::spawn_quinn_loss_feeder;
use crate::redundancy::RedundancyMode;
use crate::socket::{AdaptiveRedundancySocket, RedundancyConfig};
use crate::tls::load_or_create_server_identity;
use crate::transport::{build_endpoint_config, build_server_config};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QuicServerReady {
    pub listen_addr: String,
    pub port: u16,
    pub fingerprint_sha256: String,
    pub alpn: String,
    pub adaptive_redundancy: bool,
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
        self.socket.set_mode(mode);
    }

    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        self.endpoint.close(0u32.into(), b"shutdown");
    }
}

pub async fn bridge_quic_and_tcp(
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

pub fn start_quic_server(
    listen_addr: SocketAddr,
    initial_upstream: SocketAddr,
    cert_dir: &Path,
    alpn: String,
    mode: RedundancyMode,
) -> Result<QuicServerHandle, String> {
    let identity = load_or_create_server_identity(cert_dir)
        .map_err(|e| format!("failed to initialize QUIC TLS identity: {e}"))?;
    let server_cfg = build_server_config(&identity, &alpn)?;

    let socket = AdaptiveRedundancySocket::bind(listen_addr, RedundancyConfig::server(mode))
        .map_err(|e| format!("failed to bind QUIC UDP socket on {listen_addr}: {e}"))?;
    let bound_addr = socket
        .local_addr()
        .map_err(|e| format!("failed to query bound UDP address: {e}"))?;

    let runtime =
        quinn::default_runtime().ok_or_else(|| "no async runtime available".to_string())?;
    let endpoint = quinn::Endpoint::new_with_abstract_socket(
        build_endpoint_config(),
        Some(server_cfg),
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
    };

    let (upstream_tx, upstream_rx) = watch::channel(initial_upstream);
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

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
                    let sock_clone = Arc::clone(&accept_sock);
                    let upstream_watch = upstream_rx.clone();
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
                                    let upstream = *upstream_watch.borrow();
                                    tokio::spawn(async move {
                                        if let Ok(tcp) = TcpStream::connect(upstream).await {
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
    });

    Ok(QuicServerHandle {
        ready,
        socket,
        endpoint,
        upstream_tx,
        shutdown_tx,
    })
}
