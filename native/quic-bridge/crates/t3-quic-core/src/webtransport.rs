//! W3C WebTransport over HTTP/3 (`h3` ALPN) server handler sharing the same UDP port
//! and `UpstreamConnector` as native `t3-quic/2` connections.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use thiserror::Error;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use web_transport_proto::{
    ConnectError, ConnectRequest, ConnectResponse, Frame, Settings, SettingsError, StreamUni,
    VarInt,
};

use crate::channel_pool::{
    ConnectionChannelTable, STREAM_KIND_CHANNEL_POOL, handle_server_channel_pool_stream,
};
use crate::http_proxy::{
    IO_CHUNK_BYTES, STREAM_KIND_RPC_STREAM, drain_recv_fin, forward_http_response_body_chunks,
    handle_server_rpc_stream, is_blocked_internal_proxy_path, is_stripped_internal_proxy_header,
    parse_http_head, parse_http_response_headers, read_http_head, read_u8, read_u32, read_u64,
    sanitize_http_header_value,
};
use crate::semantic::TransportClass;
use crate::server::UpstreamConnector;

/// Generic HTTP/1.1 request/response over a WebTransport bidirectional stream.
pub const STREAM_KIND_WT_HTTP: u8 = 0x08;
/// RTT + QUIC path packet-loss telemetry probe over a WebTransport bidirectional stream.
pub const STREAM_KIND_WT_PING: u8 = 0x09;
/// Accepted WebTransport Extended CONNECT path prefix.
pub const WEBTRANSPORT_PATH: &str = "/t3-wt";

const WT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const WT_REJECT_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_WT_HANDSHAKE_BYTES: usize = 16 * 1024;
const MAX_PARKED_UNI_STREAMS: usize = 64;
const MAX_PENDING_UNI_READERS: usize = 32;
const MAX_WT_HTTP_META_BYTES: usize = 64 * 1024;
const MAX_WT_HTTP_BODY_BYTES: usize = 32 * 1024 * 1024;
const WT_HTTP_RESPONSE_MODE_RAW: u8 = 0;

#[derive(Debug, Error)]
enum WebTransportError {
    #[error("unexpected end of stream")]
    UnexpectedEof,
    #[error("WebTransport handshake frame exceeds size limit")]
    FrameTooLarge,
    #[error("invalid HTTP/3 SETTINGS: {0}")]
    Settings(#[from] SettingsError),
    #[error("invalid WebTransport CONNECT request: {0}")]
    Connect(#[from] ConnectError),
    #[error("peer H3 SETTINGS does not enable WebTransport")]
    WebTransportNotEnabled,
    #[error("QUIC stream error: {0}")]
    Stream(String),
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WtHttpWireMeta {
    method: String,
    path: String,
    #[serde(default)]
    headers: HashMap<String, String>,
}

async fn read_varint_with_raw(
    recv: &mut quinn::RecvStream,
) -> Result<(VarInt, [u8; 8], usize), WebTransportError> {
    let mut raw = [0u8; 8];
    recv.read_exact(&mut raw[..1])
        .await
        .map_err(|_| WebTransportError::UnexpectedEof)?;
    let len = 1usize << (raw[0] >> 6);
    if len > 1 {
        recv.read_exact(&mut raw[1..len])
            .await
            .map_err(|_| WebTransportError::UnexpectedEof)?;
    }
    let mut slice = &raw[..len];
    let val = VarInt::decode(&mut slice).map_err(|_| WebTransportError::UnexpectedEof)?;
    Ok((val, raw, len))
}

async fn read_varint(recv: &mut quinn::RecvStream) -> Result<VarInt, WebTransportError> {
    let (val, _, _) = read_varint_with_raw(recv).await?;
    Ok(val)
}

async fn read_h3_settings(
    recv: &mut quinn::RecvStream,
    stream_type_prefix: &[u8],
) -> Result<Settings, WebTransportError> {
    let mut buf = Vec::with_capacity(128);
    buf.extend_from_slice(stream_type_prefix);
    let mut tmp = [0u8; 512];
    loop {
        let mut cursor = buf.as_slice();
        match Settings::decode(&mut cursor) {
            Ok(settings) => return Ok(settings),
            Err(SettingsError::UnexpectedEnd) => {
                if buf.len() >= MAX_WT_HANDSHAKE_BYTES {
                    return Err(WebTransportError::FrameTooLarge);
                }
                match recv.read(&mut tmp).await {
                    Ok(Some(n)) => buf.extend_from_slice(&tmp[..n]),
                    Ok(None) => return Err(WebTransportError::UnexpectedEof),
                    Err(e) => return Err(WebTransportError::Stream(e.to_string())),
                }
            }
            Err(err) => return Err(WebTransportError::Settings(err)),
        }
    }
}

async fn read_connect_request(
    recv: &mut quinn::RecvStream,
) -> Result<ConnectRequest, WebTransportError> {
    let mut buf = Vec::with_capacity(512);
    let mut tmp = [0u8; 1024];
    loop {
        let mut cursor = buf.as_slice();
        match ConnectRequest::decode(&mut cursor) {
            Ok(req) => return Ok(req),
            Err(ConnectError::UnexpectedEnd) => {
                if buf.len() >= MAX_WT_HANDSHAKE_BYTES {
                    return Err(WebTransportError::FrameTooLarge);
                }
                match recv.read(&mut tmp).await {
                    Ok(Some(n)) => buf.extend_from_slice(&tmp[..n]),
                    Ok(None) => return Err(WebTransportError::UnexpectedEof),
                    Err(e) => return Err(WebTransportError::Stream(e.to_string())),
                }
            }
            Err(err) => return Err(WebTransportError::Connect(err)),
        }
    }
}

async fn inspect_peer_uni_stream(
    mut recv: quinn::RecvStream,
    park_tx: mpsc::Sender<quinn::RecvStream>,
    ctrl_tx: mpsc::Sender<Result<(Settings, quinn::RecvStream), WebTransportError>>,
) {
    let Ok((stream_type, raw, len)) = read_varint_with_raw(&mut recv).await else {
        let _ = park_tx.send(recv).await;
        return;
    };
    if StreamUni(stream_type) != StreamUni::CONTROL {
        // Keep QPACK encoder/decoder and GREASE uni streams open without resetting them.
        let _ = park_tx.send(recv).await;
        return;
    }
    match read_h3_settings(&mut recv, &raw[..len]).await {
        Ok(settings) => {
            let _ = ctrl_tx.send(Ok((settings, recv))).await;
        }
        Err(err) => {
            let _ = ctrl_tx.send(Err(err)).await;
        }
    }
}

fn spawn_peer_uni_handler(
    conn: quinn::Connection,
    settings_tx: oneshot::Sender<Result<Settings, WebTransportError>>,
) -> AbortOnDrop {
    let handle = tokio::spawn(async move {
        let mut settings_tx = Some(settings_tx);
        let mut parked: Vec<quinn::RecvStream> = Vec::new();
        let mut pending_readers = JoinSet::new();
        let (park_tx, mut park_rx) = mpsc::channel::<quinn::RecvStream>(MAX_PARKED_UNI_STREAMS);
        let (ctrl_tx, mut ctrl_rx) =
            mpsc::channel::<Result<(Settings, quinn::RecvStream), WebTransportError>>(4);
        let mut settings_received = false;

        loop {
            tokio::select! {
                maybe_stream = conn.accept_uni() => {
                    let Ok(recv) = maybe_stream else {
                        break;
                    };
                    if settings_received || pending_readers.len() >= MAX_PENDING_UNI_READERS {
                        if parked.len() < MAX_PARKED_UNI_STREAMS {
                            parked.push(recv);
                        }
                        continue;
                    }
                    let park_tx = park_tx.clone();
                    let ctrl_tx = ctrl_tx.clone();
                    pending_readers.spawn(async move {
                        inspect_peer_uni_stream(recv, park_tx, ctrl_tx).await;
                    });
                }
                Some(stream) = park_rx.recv() => {
                    if parked.len() < MAX_PARKED_UNI_STREAMS {
                        parked.push(stream);
                    }
                }
                Some(ctrl_res) = ctrl_rx.recv() => {
                    match ctrl_res {
                        Ok((settings, ctrl_recv)) => {
                            settings_received = true;
                            if parked.len() < MAX_PARKED_UNI_STREAMS {
                                parked.push(ctrl_recv);
                            }
                            if let Some(tx) = settings_tx.take() {
                                let _ = tx.send(Ok(settings));
                            }
                        }
                        Err(err) => {
                            if let Some(tx) = settings_tx.take() {
                                let _ = tx.send(Err(err));
                            }
                        }
                    }
                }
                Some(_) = pending_readers.join_next(), if !pending_readers.is_empty() => {}
            }
        }
        pending_readers.abort_all();
    });
    AbortOnDrop(handle)
}

fn is_allowed_wt_path(path: &str) -> bool {
    path == WEBTRANSPORT_PATH || path.starts_with("/t3-wt/")
}

fn is_allowed_http_method(method: &str) -> bool {
    matches!(
        method,
        "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS"
    )
}

/// Handle a browser WebTransport (`h3` ALPN) connection over QUIC.
pub async fn handle_webtransport_connection(
    conn: quinn::Connection,
    upstream_connector: UpstreamConnector,
) {
    let (settings_tx, settings_rx) = oneshot::channel();
    let _uni_guard = spawn_peer_uni_handler(conn.clone(), settings_tx);

    let handshake = tokio::time::timeout(WT_HANDSHAKE_TIMEOUT, async {
        let mut server_control_send = conn
            .open_uni()
            .await
            .map_err(|e| WebTransportError::Stream(e.to_string()))?;
        let mut server_settings = Settings::default();
        server_settings.enable_webtransport(1);
        let mut encoded_settings = Vec::with_capacity(64);
        server_settings.encode(&mut encoded_settings);
        server_control_send
            .write_all(&encoded_settings)
            .await
            .map_err(|e| WebTransportError::Stream(e.to_string()))?;

        let (client_settings, (connect_send, connect_recv, connect_req)) = tokio::try_join!(
            async {
                settings_rx
                    .await
                    .map_err(|_| WebTransportError::UnexpectedEof)?
            },
            async {
                let (send, mut recv) = conn
                    .accept_bi()
                    .await
                    .map_err(|e| WebTransportError::Stream(e.to_string()))?;
                let req = read_connect_request(&mut recv).await?;
                Ok::<_, WebTransportError>((send, recv, req))
            }
        )?;

        if client_settings.supports_webtransport() == 0 {
            return Err(WebTransportError::WebTransportNotEnabled);
        }

        Ok::<_, WebTransportError>((server_control_send, connect_send, connect_recv, connect_req))
    })
    .await;

    let Ok(Ok((_server_control_send, mut connect_send, mut connect_recv, connect_req))) = handshake
    else {
        return;
    };

    if !is_allowed_wt_path(connect_req.url.path()) {
        let mut resp_buf = Vec::with_capacity(64);
        ConnectResponse {
            status: http::StatusCode::NOT_FOUND,
        }
        .encode(&mut resp_buf);
        let _ = connect_send.write_all(&resp_buf).await;
        let _ = connect_send.finish();
        let _ = tokio::time::timeout(WT_REJECT_FLUSH_TIMEOUT, connect_send.stopped()).await;
        return;
    }

    let mut resp_buf = Vec::with_capacity(64);
    ConnectResponse {
        status: http::StatusCode::OK,
    }
    .encode(&mut resp_buf);
    if connect_send.write_all(&resp_buf).await.is_err() {
        return;
    }

    let Ok(session_id) = VarInt::try_from(quinn::VarInt::from(connect_send.id()).into_inner())
    else {
        return;
    };
    let channel_table = Arc::new(ConnectionChannelTable::new());

    let mut connect_sink = [0u8; 256];
    loop {
        tokio::select! {
            res = connect_recv.read(&mut connect_sink) => {
                match res {
                    Ok(Some(_)) => {}
                    Ok(None) | Err(_) => {
                        let _ = connect_send.finish();
                        break;
                    }
                }
            }
            bi = conn.accept_bi() => {
                let Ok((send, recv)) = bi else {
                    break;
                };
                let stream_conn = conn.clone();
                let connector = upstream_connector.clone();
                let conn_table = Arc::clone(&channel_table);
                tokio::spawn(async move {
                    handle_wt_bidi_stream(
                        stream_conn,
                        send,
                        recv,
                        session_id,
                        conn_table,
                        connector,
                    )
                    .await;
                });
            }
        }
    }
}

async fn handle_wt_bidi_stream(
    conn: quinn::Connection,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    expected_session_id: VarInt,
    channel_table: Arc<ConnectionChannelTable>,
    upstream_connector: UpstreamConnector,
) {
    let Ok(frame_val) = read_varint(&mut recv).await else {
        let _ = send.reset(1u32.into());
        return;
    };
    let Ok(stream_session_id) = read_varint(&mut recv).await else {
        let _ = send.reset(1u32.into());
        return;
    };
    if Frame(frame_val) != Frame::WEBTRANSPORT || stream_session_id != expected_session_id {
        let _ = send.reset(1u32.into());
        return;
    }

    let Ok(kind) = read_u8(&mut recv).await else {
        let _ = send.finish();
        return;
    };
    let peer_ip = conn.remote_address().ip();
    match kind {
        STREAM_KIND_RPC_STREAM => {
            handle_server_rpc_stream(send, recv, upstream_connector, peer_ip).await;
        }
        STREAM_KIND_CHANNEL_POOL => {
            handle_server_channel_pool_stream(
                send,
                recv,
                channel_table,
                upstream_connector,
                peer_ip,
            )
            .await;
        }
        STREAM_KIND_WT_HTTP => {
            handle_server_wt_http_stream(send, recv, upstream_connector, peer_ip).await;
        }
        STREAM_KIND_WT_PING => {
            handle_server_wt_ping_stream(&conn, send, recv).await;
        }
        _ => {
            let _ = send.reset(1u32.into());
        }
    }
}

async fn handle_server_wt_http_stream(
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    upstream_connector: UpstreamConnector,
    peer_ip: std::net::IpAddr,
) {
    let Ok(class_byte) = read_u8(&mut recv).await else {
        let _ = send.finish();
        return;
    };
    let class = TransportClass::from_wire_byte(class_byte);
    let _ = send.set_priority(class.quic_stream_priority());

    let Ok(meta_len) = read_u32(&mut recv).await else {
        let _ = send.finish();
        return;
    };
    let meta_len = meta_len as usize;
    if meta_len == 0 || meta_len > MAX_WT_HTTP_META_BYTES {
        let _ = send.reset(1u32.into());
        return;
    }
    let mut meta_buf = vec![0u8; meta_len];
    if recv.read_exact(&mut meta_buf).await.is_err() {
        let _ = send.finish();
        return;
    }
    let Ok(meta) = serde_json::from_slice::<WtHttpWireMeta>(&meta_buf) else {
        let _ = send.reset(1u32.into());
        return;
    };

    let method = meta.method.trim().to_ascii_uppercase();
    if !is_allowed_http_method(&method) {
        let _ = send.reset(1u32.into());
        return;
    }
    let clean_path = sanitize_http_header_value(&meta.path);
    if !clean_path.starts_with('/')
        || clean_path.bytes().any(|b| b.is_ascii_whitespace())
        || is_blocked_internal_proxy_path(&clean_path)
    {
        let _ = send.reset(1u32.into());
        return;
    }

    let Ok(body_len) = read_u32(&mut recv).await else {
        let _ = send.finish();
        return;
    };
    let body_len = body_len as usize;
    if body_len > MAX_WT_HTTP_BODY_BYTES {
        let _ = send.reset(1u32.into());
        return;
    }
    let mut body = vec![0u8; body_len];
    if body_len > 0 && recv.read_exact(&mut body).await.is_err() {
        let _ = send.finish();
        return;
    }

    let (mut tcp, upstream_addr) = tokio::select! {
        biased;
        _ = send.stopped() => return,
        res = upstream_connector.connect() => match res {
            Ok(pair) => pair,
            Err(_) => {
                let _ = send.reset(2u32.into());
                return;
            }
        }
    };
    let _ = tcp.set_nodelay(true);

    let mut has_host = false;
    let mut head = format!("{method} {clean_path} HTTP/1.1\r\n");
    for (k, v) in &meta.headers {
        let key_clean = sanitize_http_header_value(k);
        let key_trimmed = key_clean.trim();
        let lower = key_trimmed.to_ascii_lowercase();
        if lower.is_empty()
            || key_trimmed.contains(':')
            || key_trimmed.bytes().any(|b| b.is_ascii_whitespace())
            || matches!(
                lower.as_str(),
                "content-length"
                    | "transfer-encoding"
                    | "connection"
                    | "accept-encoding"
                    | "keep-alive"
                    | "upgrade"
            )
            || is_stripped_internal_proxy_header(&lower)
        {
            continue;
        }
        if lower == "host" {
            has_host = true;
        }
        let val_clean = sanitize_http_header_value(v);
        head.push_str(&format!("{key_trimmed}: {val_clean}\r\n"));
    }
    if !has_host {
        head.push_str(&format!("Host: {upstream_addr}\r\n"));
    }
    head.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\nAccept-Encoding: identity\r\nX-T3-Quic-Proxy: 1\r\nX-Forwarded-For: {peer_ip}\r\n\r\n",
        body.len()
    ));

    let write_res = tokio::select! {
        biased;
        _ = send.stopped() => return,
        res = async {
            tcp.write_all(head.as_bytes()).await?;
            if !body.is_empty() {
                tcp.write_all(&body).await?;
            }
            tcp.flush().await
        } => res,
    };
    if write_res.is_err() {
        let _ = send.reset(2u32.into());
        return;
    }

    let mut reader = BufReader::with_capacity(IO_CHUNK_BYTES, tcp);
    let raw_resp_head = tokio::select! {
        biased;
        _ = send.stopped() => return,
        res = read_http_head(&mut reader) => match res {
            Ok(Some(h)) => h,
            _ => {
                let _ = send.reset(2u32.into());
                return;
            }
        }
    };
    let Some(parsed_resp) = parse_http_head(raw_resp_head.clone(), false) else {
        let _ = send.reset(2u32.into());
        return;
    };
    let status = parsed_resp.status_code.unwrap_or(502);
    let resp_headers = parse_http_response_headers(&raw_resp_head);
    let resp_headers_bytes = serde_json::to_vec(&resp_headers).unwrap_or_else(|_| b"{}".to_vec());

    let mut resp_prefix = Vec::with_capacity(7 + resp_headers_bytes.len());
    resp_prefix.extend_from_slice(&status.to_be_bytes());
    resp_prefix.push(WT_HTTP_RESPONSE_MODE_RAW);
    resp_prefix.extend_from_slice(&(resp_headers_bytes.len() as u32).to_be_bytes());
    resp_prefix.extend_from_slice(&resp_headers_bytes);
    if send.write_all(&resp_prefix).await.is_err() {
        return;
    }

    forward_http_response_body_chunks(&mut send, &mut reader, &parsed_resp, &method).await;
    drain_recv_fin(&mut recv).await;
}

async fn handle_server_wt_ping_stream(
    conn: &quinn::Connection,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
) {
    let _ = send.set_priority(TransportClass::Control.quic_stream_priority());
    let Ok(client_ts_ms) = read_u64(&mut recv).await else {
        let _ = send.finish();
        return;
    };
    let rtt_us = conn.rtt().as_micros().min(u32::MAX as u128) as u32;
    let stats = conn.stats();
    let mut reply = [0u8; 28];
    reply[..8].copy_from_slice(&client_ts_ms.to_be_bytes());
    reply[8..12].copy_from_slice(&rtt_us.to_be_bytes());
    reply[12..20].copy_from_slice(&stats.path.lost_packets.to_be_bytes());
    reply[20..28].copy_from_slice(&stats.path.sent_packets.to_be_bytes());
    let _ = send.write_all(&reply).await;
    let _ = send.finish();
    drain_recv_fin(&mut recv).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use url::Url;

    use crate::http_proxy::{client_read_rpc_stream_chunk, client_read_rpc_stream_head};
    use crate::redundancy::RedundancyMode;
    use crate::semantic::RpcLane;
    use crate::server::start_quic_server;
    use crate::tls::{PinnedFingerprintVerifier, decode_fingerprint_hex};
    use crate::transport::{
        DEFAULT_ALPN, WEBTRANSPORT_ALPN, build_interactive_client_config,
        build_interactive_client_tls, default_crypto_provider,
    };

    async fn dial_pinned_alpn(
        server_addr: SocketAddr,
        fingerprint_hex: &str,
        alpn: &str,
    ) -> (quinn::Endpoint, quinn::Connection) {
        let fp = decode_fingerprint_hex(fingerprint_hex).unwrap();
        let provider = default_crypto_provider();
        let verifier = Arc::new(PinnedFingerprintVerifier::new(fp, Arc::clone(&provider)));
        let mut tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_no_client_auth();
        tls.alpn_protocols = vec![alpn.as_bytes().to_vec()];
        let cfg = build_interactive_client_config(Arc::new(tls)).unwrap();
        let mut ep = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        ep.set_default_client_config(cfg);
        let conn = ep.connect(server_addr, "localhost").unwrap().await.unwrap();
        (ep, conn)
    }

    async fn read_connect_response_result(
        recv: &mut quinn::RecvStream,
    ) -> Result<ConnectResponse, ConnectError> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            let mut cursor = buf.as_slice();
            match ConnectResponse::decode(&mut cursor) {
                Ok(resp) => return Ok(resp),
                Err(ConnectError::UnexpectedEnd) => match recv.read(&mut tmp).await.unwrap() {
                    Some(n) => buf.extend_from_slice(&tmp[..n]),
                    None => return Err(ConnectError::UnexpectedEnd),
                },
                Err(err) => return Err(err),
            }
        }
    }

    async fn write_wt_bidi_prefix(send: &mut quinn::SendStream, session_id: VarInt, kind: u8) {
        let mut prefix = Vec::with_capacity(16);
        Frame::WEBTRANSPORT.encode(&mut prefix);
        session_id.encode(&mut prefix);
        prefix.push(kind);
        send.write_all(&prefix).await.unwrap();
    }

    async fn read_wt_http_response(
        recv: &mut quinn::RecvStream,
    ) -> (u16, u8, HashMap<String, String>, Vec<u8>) {
        let mut status_buf = [0u8; 2];
        recv.read_exact(&mut status_buf).await.unwrap();
        let status = u16::from_be_bytes(status_buf);
        let mode = read_u8(recv).await.unwrap();
        let headers_len = read_u32(recv).await.unwrap() as usize;
        let mut headers_buf = vec![0u8; headers_len];
        recv.read_exact(&mut headers_buf).await.unwrap();
        let headers: HashMap<String, String> = serde_json::from_slice(&headers_buf).unwrap();
        let mut body = Vec::new();
        loop {
            let chunk_len = read_u32(recv).await.unwrap() as usize;
            if chunk_len == 0 {
                break;
            }
            let mut chunk = vec![0u8; chunk_len];
            recv.read_exact(&mut chunk).await.unwrap();
            body.extend_from_slice(&chunk);
        }
        (status, mode, headers, body)
    }

    async fn spawn_mock_http_upstream() -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut sock);
                    let Ok(Some(raw_head)) = read_http_head(&mut reader).await else {
                        return;
                    };
                    let head_text = String::from_utf8_lossy(&raw_head).into_owned();
                    let first_line = head_text.lines().next().unwrap_or("");
                    let mut parts = first_line.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("");
                    let parsed = parse_http_head(raw_head, true).unwrap();
                    let body_len = parsed.content_length.unwrap_or(0) as usize;
                    let mut body = vec![0u8; body_len];
                    if body_len > 0 {
                        let _ = reader.read_exact(&mut body).await;
                    }

                    let resp: Vec<u8> = match (method, path) {
                        ("POST", "/api/rpc/quic") => {
                            let has_ticket = head_text
                                .to_ascii_lowercase()
                                .contains("x-t3-rpc-ticket: test-rpc-ticket");
                            let has_lane = head_text
                                .to_ascii_lowercase()
                                .contains("x-t3-rpc-lane: rpc-actions");
                            if has_ticket && has_lane {
                                b"HTTP/1.1 200 OK\r\nContent-Type: application/ndjson\r\nTransfer-Encoding: chunked\r\n\r\n9\r\n{\"ok\":1}\n\r\n9\r\n{\"ok\":2}\n\r\n0\r\n\r\n".to_vec()
                            } else {
                                b"HTTP/1.1 403 Forbidden\r\nContent-Length: 4\r\n\r\ndeny".to_vec()
                            }
                        }
                        ("GET", "/api/chunked?x=1") => {
                            b"HTTP/1.1 200 OK\r\nX-Custom: ok\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n".to_vec()
                        }
                        ("POST", "/api/echo") => {
                            let mut out = format!(
                                "HTTP/1.1 201 Created\r\nContent-Length: {}\r\n\r\n",
                                body.len()
                            )
                            .into_bytes();
                            out.extend_from_slice(&body);
                            out
                        }
                        ("HEAD", "/api/head") => {
                            b"HTTP/1.1 200 OK\r\nContent-Length: 999\r\nX-Head: yes\r\n\r\n".to_vec()
                        }
                        ("GET", "/api/close-delimited") => {
                            b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nclose-body".to_vec()
                        }
                        _ => b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_vec(),
                    };
                    let _ = sock.write_all(&resp).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (addr, task)
    }

    #[tokio::test]
    async fn webtransport_handshake_handles_reordered_qpack_and_serves_rpc_http_and_ping() {
        let dir = tempfile::tempdir().unwrap();
        let (upstream_addr, upstream_task) = spawn_mock_http_upstream().await;
        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            dir.path(),
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Off,
        )
        .unwrap();
        let server_addr: SocketAddr = server.ready.listen_addr.parse().unwrap();
        assert_ne!(
            server.ready.fingerprint_sha256,
            server.ready.web_transport_fingerprint_sha256
        );

        // Native t3-quic/2 client still authenticates with the Ed25519 certificate on the same port.
        let native_fp = decode_fingerprint_hex(&server.ready.fingerprint_sha256).unwrap();
        let native_tls = build_interactive_client_tls(native_fp, DEFAULT_ALPN).unwrap();
        let native_cfg = build_interactive_client_config(native_tls).unwrap();
        let mut native_ep = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        native_ep.set_default_client_config(native_cfg);
        let native_conn = native_ep
            .connect(server_addr, "t3-quic.local")
            .unwrap()
            .await
            .unwrap();
        native_conn.close(0u32.into(), b"done");

        // Browser WebTransport client connects with ALPN h3 and pins the ECDSA P-256 certificate.
        let (_wt_ep, wt_conn) = dial_pinned_alpn(
            server_addr,
            &server.ready.web_transport_fingerprint_sha256,
            WEBTRANSPORT_ALPN,
        )
        .await;

        // Open QPACK encoder & decoder uni streams BEFORE CONTROL (simulates flaky-link reordering).
        let mut qpack_enc = wt_conn.open_uni().await.unwrap();
        let mut enc_buf = Vec::new();
        StreamUni::QPACK_ENCODER.encode(&mut enc_buf);
        qpack_enc.write_all(&enc_buf).await.unwrap();

        let mut qpack_dec = wt_conn.open_uni().await.unwrap();
        let mut dec_buf = Vec::new();
        StreamUni::QPACK_DECODER.encode(&mut dec_buf);
        qpack_dec.write_all(&dec_buf).await.unwrap();

        let mut client_ctrl = wt_conn.open_uni().await.unwrap();
        let mut client_settings = Settings::default();
        client_settings.enable_webtransport(1);
        let mut settings_bytes = Vec::new();
        client_settings.encode(&mut settings_bytes);
        client_ctrl.write_all(&settings_bytes).await.unwrap();

        // Read server H3 SETTINGS and verify WebTransport is enabled.
        let mut server_ctrl_recv = wt_conn.accept_uni().await.unwrap();
        let (srv_type, raw, len) = read_varint_with_raw(&mut server_ctrl_recv).await.unwrap();
        assert_eq!(StreamUni(srv_type), StreamUni::CONTROL);
        let srv_settings = read_h3_settings(&mut server_ctrl_recv, &raw[..len])
            .await
            .unwrap();
        assert!(srv_settings.supports_webtransport() >= 1);

        // Extended CONNECT to /t3-wt?client=browser.
        let (mut connect_send, mut connect_recv) = wt_conn.open_bi().await.unwrap();
        let session_id =
            VarInt::try_from(quinn::VarInt::from(connect_send.id()).into_inner()).unwrap();
        let mut req_buf = Vec::new();
        ConnectRequest {
            url: Url::parse("https://localhost:3773/t3-wt?client=browser").unwrap(),
        }
        .encode(&mut req_buf);
        connect_send.write_all(&req_buf).await.unwrap();
        let connect_resp = read_connect_response_result(&mut connect_recv)
            .await
            .unwrap();
        assert_eq!(connect_resp.status, http::StatusCode::OK);

        // 1. STREAM_KIND_RPC_STREAM (0x07) reuses handle_server_rpc_stream directly.
        {
            let (mut send, mut recv) = wt_conn.open_bi().await.unwrap();
            write_wt_bidi_prefix(&mut send, session_id, STREAM_KIND_RPC_STREAM).await;
            let meta = serde_json::json!({
                "path": "/api/rpc/quic",
                "headers": { "x-t3-rpc-ticket": "test-rpc-ticket" }
            })
            .to_string();
            let body = b"{\"method\":\"server.probe\"}\n";
            send.write_all(&[RpcLane::RpcActions.to_wire_byte()])
                .await
                .unwrap();
            send.write_all(&(meta.len() as u32).to_be_bytes())
                .await
                .unwrap();
            send.write_all(meta.as_bytes()).await.unwrap();
            send.write_all(&(body.len() as u32).to_be_bytes())
                .await
                .unwrap();
            send.write_all(body).await.unwrap();
            send.finish().unwrap();

            let (head, _) = client_read_rpc_stream_head(&mut recv).await.unwrap();
            assert_eq!(head.status, 200);
            let mut chunks = Vec::new();
            while let Some(chunk) = client_read_rpc_stream_chunk(&mut recv).await.unwrap() {
                chunks.extend_from_slice(&chunk);
            }
            assert_eq!(chunks, b"{\"ok\":1}\n{\"ok\":2}\n");
        }

        // 2. STREAM_KIND_WT_HTTP (0x08): chunked GET, fixed POST echo, HEAD no-body, close-delimited GET.
        for (method, path, body, expected_status, expected_body) in [
            (
                "GET",
                "/api/chunked?x=1",
                b"".as_slice(),
                200u16,
                b"hello world".as_slice(),
            ),
            (
                "POST",
                "/api/echo",
                b"echo-payload-123".as_slice(),
                201u16,
                b"echo-payload-123".as_slice(),
            ),
            ("HEAD", "/api/head", b"".as_slice(), 200u16, b"".as_slice()),
            (
                "GET",
                "/api/close-delimited",
                b"".as_slice(),
                200u16,
                b"close-body".as_slice(),
            ),
        ] {
            let (mut send, mut recv) = wt_conn.open_bi().await.unwrap();
            write_wt_bidi_prefix(&mut send, session_id, STREAM_KIND_WT_HTTP).await;
            let meta = serde_json::json!({
                "method": method,
                "path": path,
                "headers": { "x-t3-rpc-ticket": "t", "connection": "keep-alive" }
            })
            .to_string();
            send.write_all(&[TransportClass::BulkSnapshot.to_wire_byte()])
                .await
                .unwrap();
            send.write_all(&(meta.len() as u32).to_be_bytes())
                .await
                .unwrap();
            send.write_all(meta.as_bytes()).await.unwrap();
            send.write_all(&(body.len() as u32).to_be_bytes())
                .await
                .unwrap();
            if !body.is_empty() {
                send.write_all(body).await.unwrap();
            }
            send.finish().unwrap();

            let (status, mode, _headers, resp_body) = read_wt_http_response(&mut recv).await;
            assert_eq!(status, expected_status, "method={method} path={path}");
            assert_eq!(mode, WT_HTTP_RESPONSE_MODE_RAW);
            assert_eq!(resp_body, expected_body, "method={method} path={path}");
        }

        // 3. STREAM_KIND_WT_PING (0x09).
        {
            let (mut send, mut recv) = wt_conn.open_bi().await.unwrap();
            write_wt_bidi_prefix(&mut send, session_id, STREAM_KIND_WT_PING).await;
            let ts: u64 = 1_766_000_123_456;
            send.write_all(&ts.to_be_bytes()).await.unwrap();
            send.finish().unwrap();

            let mut reply = [0u8; 28];
            recv.read_exact(&mut reply).await.unwrap();
            assert_eq!(u64::from_be_bytes(reply[..8].try_into().unwrap()), ts);
            let sent_packets = u64::from_be_bytes(reply[20..28].try_into().unwrap());
            assert!(sent_packets > 0);
        }

        // 4. STREAM_KIND_CHANNEL_POOL (0x0A): claim + hot reuse on the same WT bidi stream.
        {
            use crate::channel_pool::{
                CHANNEL_POOL_VERSION, ChannelAffiliation, ChannelReqMeta, ChatChannelPurpose,
                RESP_CHUNK, RESP_END, RESP_HEAD, decode_resp_head_payload, encode_req_frame,
            };
            let (mut send, mut recv) = wt_conn.open_bi().await.unwrap();
            write_wt_bidi_prefix(&mut send, session_id, STREAM_KIND_CHANNEL_POOL).await;
            let mut pool_headers = HashMap::new();
            pool_headers.insert("x-t3-rpc-ticket".to_string(), "test-rpc-ticket".to_string());
            let meta = ChannelReqMeta {
                method: Some("POST".to_string()),
                path: "/api/rpc/quic".to_string(),
                headers: pool_headers,
            };
            let first = encode_req_frame(
                1,
                Some(&ChannelAffiliation::Chat {
                    purpose: ChatChannelPurpose::Control,
                    thread_id: "wt-thread-1".to_string(),
                }),
                &meta,
                b"{\"method\":\"orchestration.dispatchCommand\"}\n",
            )
            .unwrap();
            let mut coalesced = Vec::with_capacity(3 + first.len());
            coalesced.push(CHANNEL_POOL_VERSION);
            coalesced.extend_from_slice(&32u16.to_be_bytes());
            coalesced.extend_from_slice(&first);
            send.write_all(&coalesced).await.unwrap();

            for expected_msg_id in [1u32, 2u32] {
                if expected_msg_id == 2 {
                    let second = encode_req_frame(2, None, &meta, b"{}\n").unwrap();
                    send.write_all(&second).await.unwrap();
                }
                let mut chunks = Vec::new();
                loop {
                    let mut hdr = [0u8; 10];
                    recv.read_exact(&mut hdr).await.unwrap();
                    let ft = hdr[0];
                    let mid = u32::from_be_bytes(hdr[2..6].try_into().unwrap());
                    let plen = u32::from_be_bytes(hdr[6..10].try_into().unwrap()) as usize;
                    let mut payload = vec![0u8; plen];
                    if plen > 0 {
                        recv.read_exact(&mut payload).await.unwrap();
                    }
                    assert_eq!(mid, expected_msg_id);
                    match ft {
                        RESP_HEAD => {
                            let (status, _) = decode_resp_head_payload(&payload).unwrap();
                            assert_eq!(status, 200);
                        }
                        RESP_CHUNK => chunks.extend_from_slice(&payload),
                        RESP_END => break,
                        other => panic!("unexpected WT channel pool frame 0x{other:02x}"),
                    }
                }
                assert_eq!(chunks, b"{\"ok\":1}\n{\"ok\":2}\n");
            }
            send.finish().unwrap();
        }
        drop((
            qpack_enc,
            qpack_dec,
            client_ctrl,
            connect_send,
            connect_recv,
        ));
        wt_conn.close(0u32.into(), b"done");
        server.shutdown();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn webtransport_rejects_unknown_connect_path_with_404() {
        let dir = tempfile::tempdir().unwrap();
        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:1".parse().unwrap(),
            dir.path(),
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Off,
        )
        .unwrap();
        let server_addr: SocketAddr = server.ready.listen_addr.parse().unwrap();

        let (_wt_ep, wt_conn) = dial_pinned_alpn(
            server_addr,
            &server.ready.web_transport_fingerprint_sha256,
            WEBTRANSPORT_ALPN,
        )
        .await;

        let mut client_ctrl = wt_conn.open_uni().await.unwrap();
        let mut client_settings = Settings::default();
        client_settings.enable_webtransport(1);
        let mut settings_bytes = Vec::new();
        client_settings.encode(&mut settings_bytes);
        client_ctrl.write_all(&settings_bytes).await.unwrap();

        let (mut connect_send, mut connect_recv) = wt_conn.open_bi().await.unwrap();
        let mut req_buf = Vec::new();
        ConnectRequest {
            url: Url::parse("https://localhost:3773/wrong-path").unwrap(),
        }
        .encode(&mut req_buf);
        connect_send.write_all(&req_buf).await.unwrap();

        let err = read_connect_response_result(&mut connect_recv)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                ConnectError::WrongStatus(Some(http::StatusCode::NOT_FOUND))
            ),
            "expected 404 Not Found, got {err:?}"
        );

        drop((client_ctrl, connect_send, connect_recv));
        wt_conn.close(0u32.into(), b"done");
        server.shutdown();
    }

    #[tokio::test]
    async fn webtransport_http_stream_blocks_internal_profile_path_strips_headers_and_injects_proxy_markers()
    {
        use std::sync::Arc;
        use tokio::sync::Mutex;

        let captured_heads: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let captured_clone = Arc::clone(&captured_heads);
        let upstream_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let captured_clone = Arc::clone(&captured_clone);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut sock);
                    if let Ok(Some(raw_head)) = read_http_head(&mut reader).await {
                        captured_clone
                            .lock()
                            .await
                            .push(String::from_utf8_lossy(&raw_head).to_string());
                    }
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                        )
                        .await;
                    let _ = sock.shutdown().await;
                });
            }
        });

        let dir = tempfile::tempdir().unwrap();
        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            dir.path(),
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Off,
        )
        .unwrap();
        let server_addr: SocketAddr = server.ready.listen_addr.parse().unwrap();

        let (_wt_ep, wt_conn) = dial_pinned_alpn(
            server_addr,
            &server.ready.web_transport_fingerprint_sha256,
            WEBTRANSPORT_ALPN,
        )
        .await;

        let mut client_ctrl = wt_conn.open_uni().await.unwrap();
        let mut client_settings = Settings::default();
        client_settings.enable_webtransport(1);
        let mut settings_bytes = Vec::new();
        client_settings.encode(&mut settings_bytes);
        client_ctrl.write_all(&settings_bytes).await.unwrap();

        let (mut connect_send, mut connect_recv) = wt_conn.open_bi().await.unwrap();
        let session_id =
            VarInt::try_from(quinn::VarInt::from(connect_send.id()).into_inner()).unwrap();
        let mut req_buf = Vec::new();
        ConnectRequest {
            url: Url::parse("https://localhost:3773/t3-wt").unwrap(),
        }
        .encode(&mut req_buf);
        connect_send.write_all(&req_buf).await.unwrap();
        let connect_resp = read_connect_response_result(&mut connect_recv)
            .await
            .unwrap();
        assert_eq!(connect_resp.status, http::StatusCode::OK);

        // 1. Blocked internal profile paths must reset the WT HTTP stream before contacting upstream.
        for blocked_path in [
            "/api/mobile/android/update-profile/server",
            "/api/mobile/android/update-profile/server/?foo=1",
        ] {
            let (mut send, mut recv) = wt_conn.open_bi().await.unwrap();
            write_wt_bidi_prefix(&mut send, session_id, STREAM_KIND_WT_HTTP).await;
            let meta = serde_json::json!({
                "method": "POST",
                "path": blocked_path,
                "headers": {}
            })
            .to_string();
            send.write_all(&[TransportClass::Control.to_wire_byte()])
                .await
                .unwrap();
            send.write_all(&(meta.len() as u32).to_be_bytes())
                .await
                .unwrap();
            send.write_all(meta.as_bytes()).await.unwrap();
            send.write_all(&0u32.to_be_bytes()).await.unwrap();
            send.finish().unwrap();

            let mut status_buf = [0u8; 2];
            assert!(
                recv.read_exact(&mut status_buf).await.is_err(),
                "expected blocked WT HTTP path {blocked_path} to reset stream"
            );
        }
        assert!(
            captured_heads.lock().await.is_empty(),
            "blocked WT HTTP paths must never reach loopback upstream"
        );

        // 2. Valid WT HTTP request strips spoofed internal headers and injects proxy markers.
        let (mut send, mut recv) = wt_conn.open_bi().await.unwrap();
        write_wt_bidi_prefix(&mut send, session_id, STREAM_KIND_WT_HTTP).await;
        let meta = serde_json::json!({
            "method": "GET",
            "path": "/api/check",
            "headers": {
                "X-T3-Quic-Server-Profile": "1",
                "X-T3-Quic-Server-Profile-Token": "forged",
                "X-T3-Quic-Proxy": "0",
                "X-Forwarded-For": "198.51.100.99",
                "X-Custom-Header": "ok"
            }
        })
        .to_string();
        send.write_all(&[TransportClass::Control.to_wire_byte()])
            .await
            .unwrap();
        send.write_all(&(meta.len() as u32).to_be_bytes())
            .await
            .unwrap();
        send.write_all(meta.as_bytes()).await.unwrap();
        send.write_all(&0u32.to_be_bytes()).await.unwrap();
        send.finish().unwrap();

        let (status, mode, _headers, resp_body) = read_wt_http_response(&mut recv).await;
        assert_eq!(status, 200);
        assert_eq!(mode, WT_HTTP_RESPONSE_MODE_RAW);
        assert_eq!(resp_body, b"ok");

        let heads = captured_heads.lock().await;
        assert_eq!(heads.len(), 1);
        let head = &heads[0];
        let lower = head.to_ascii_lowercase();
        assert!(!lower.contains("x-t3-quic-server-profile"));
        assert!(!lower.contains("198.51.100.99"));
        assert!(head.contains("X-T3-Quic-Proxy: 1\r\n"));
        assert!(head.contains("X-Forwarded-For: 127.0.0.1\r\n"));
        assert!(head.contains("X-Custom-Header: ok\r\n"));

        drop((client_ctrl, connect_send, connect_recv));
        wt_conn.close(0u32.into(), b"done");
        server.shutdown();
        upstream_task.abort();
    }
}
