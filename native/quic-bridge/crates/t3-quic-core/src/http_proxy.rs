//! Semantic HTTP/1.1 and direct-to-disk file download protocol
//! over `t3-quic/2` (`quinn-flaky`) + `t3-quic-bulk/1` (`quinn-bulk` + `oxbulk-core`).
//!
//! Stream kinds on `t3-quic/2`:
//! - `STREAM_KIND_RAW_TCP (0x00)`: Followed by 1-byte `TransportClass` wire ID. Both client
//!   and server set exact Quinn stream priority (`Control=100`, `Terminal=85`,
//!   `RealtimeAudio=80`, `RealtimeMedia=30`, `PreviewTunnel=25`). Used for `/ws`,
//!   `/api/terminals/ws`, `/api/voice/stream`, `/api/preview-stream/ws`, `/api/preview/tunnel`.
//! - `STREAM_KIND_CONTROL (0x01)`: Bulk sidecar session binding.
//! - `STREAM_KIND_HTTP_BULK (0x02)`: Semantic HTTP/1.1 keep-alive plane reading explicit
//!   `X-T3-Transport-Class` and `X-T3-Bulk-Priority` headers, injecting `X-T3-Quic-Bulk: 1`
//!   so T3 server skips redundant JS compression, and routing `bulk-snapshot`/`bulk-file`
//!   transfers immediately onto priority lanes of `quinn-bulk`.
//! - `STREAM_KIND_DIRECT_FILE (0x04)`: Direct-to-disk `FileBulkReceiver` download (zero
//!   intermediate loopback HTTP copies).

use std::collections::HashMap;
use std::future::Future;
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use quinn_bulk::TransferStats;
use quinn_flaky::AdaptiveRedundancySocket;
use serde::{Deserialize, Serialize};
use tempfile::SpooledTempFile;
use tokio::io::{
    AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, ReadBuf,
};
use tokio::net::TcpStream;

use crate::server::UpstreamConnector;

use crate::bulk::{
    BULK_SPOOL_RAM_THRESHOLD, BulkPlane, BulkTransferOptions, DEFAULT_BULK_THRESHOLD_BYTES,
    EXPLICIT_SEMANTIC_BULK_THRESHOLD_BYTES, MAX_BULK_OBJECT_BYTES,
};
use crate::preview_video::{
    PreviewVideoMetricsAtomic, PreviewVideoRouter, client_handle_preview_video_ws,
};
use crate::semantic::{
    BulkCompressionHint, BulkPriority, DisabledClassesAtomic, HEADER_BULK_COMPRESSION,
    HEADER_BULK_PRIORITY, HEADER_QUIC_BULK_ACTIVE, HEADER_QUIC_PROXY, HEADER_QUIC_SERVER_PROFILE,
    HEADER_RPC_LANE, HEADER_TRANSPORT_CLASS, HEADER_UPDATE_TRANSFER_ID, RpcLane,
    SemanticMetricsAtomic, TransportClass,
    is_android_apk_update_path,
};
use crate::update_profile::{
    ActiveTransferProfiler, ProfilerHandle, STALL_THRESHOLD_MS, StartProfileParams, TransferPhase,
    TransferProfile, TransferProfileStore, TransferRole, TransferStatus, WaitKind,
    ensure_transfer_id_header_in_raw_http, extract_header_from_raw_http,
    extract_transfer_id_from_map, generate_transfer_id, is_server_profile_upload_path,
    sanitize_transfer_id, spawn_post_server_profile, strip_internal_profile_header,
};

pub const STREAM_KIND_RAW_TCP: u8 = 0x00;
pub const STREAM_KIND_CONTROL: u8 = 0x01;
pub const STREAM_KIND_HTTP_BULK: u8 = 0x02;
pub const STREAM_KIND_DIRECT_FILE: u8 = 0x04;
pub const STREAM_KIND_PREVIEW_VIDEO: u8 = 0x05;
/// Safe read-only 0-RTT reconnect prefetch + idempotent bulk session registration.
pub const STREAM_KIND_RECONNECT_PREFETCH: u8 = 0x06;
/// Dedicated logical multi-stream QUIC RPC (`POST /api/rpc/quic`, NDJSON) with per-lane priority.
pub const STREAM_KIND_RPC_STREAM: u8 = 0x07;

const MAX_RPC_META_BYTES: usize = 64 * 1024;
const MAX_RPC_BODY_BYTES: usize = 16 * 1024 * 1024;

const RECONNECT_PREFETCH_FLAG_BULK: u8 = 0x01;
const MAX_RECONNECT_PREFETCH_PATHS: usize = 4;
const MAX_RECONNECT_PREFETCH_PATH_BYTES: usize = 256;
const MAX_RECONNECT_PREFETCH_BODY_BYTES: usize = 256 * 1024;
const RECONNECT_PREFETCH_TTL: Duration = Duration::from_secs(4);

const DIRECT_FILE_MODE_DOWNLOAD: u8 = 0x01;

const FRAME_END: u8 = 0x00;
const FRAME_INLINE_FIXED: u8 = 0x01;
const FRAME_INLINE_CHUNKED: u8 = 0x02;
const FRAME_BULK_BODY: u8 = 0x03;
const FRAME_INLINE_CLOSE_DELIMITED: u8 = 0x04;
const FRAME_ERROR_CLOSE: u8 = 0x05;

const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_JSON_META_BYTES: usize = 512 * 1024;
const CHUNK_PROMOTE_READ_TIMEOUT: Duration = Duration::from_millis(40);
pub(crate) const IO_CHUNK_BYTES: usize = 64 * 1024;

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
        let _ = tcp_w.shutdown().await;
        res
    };
    let _ = tokio::join!(up, down);
}

/// Meter class value: bytes are held until the class of the connection is known.
const METER_CLASS_PENDING: u8 = 0xFE;
/// Meter class value: bytes are not carried over QUIC (direct HTTPS fallback) and not counted.
const METER_CLASS_OFF: u8 = 0xFF;

/// Attributes application bytes crossing one loopback connection to the traffic class that is
/// currently using it. Bytes read before the first request head is classified are held and
/// credited to the first class set; bytes after `stop()` (direct fallback) are dropped.
#[derive(Clone)]
pub struct ByteMeter {
    metrics: Arc<SemanticMetricsAtomic>,
    class: Arc<AtomicU8>,
    pending_up: Arc<AtomicU64>,
}

impl ByteMeter {
    pub fn new(metrics: Arc<SemanticMetricsAtomic>) -> Self {
        Self {
            metrics,
            class: Arc::new(AtomicU8::new(METER_CLASS_PENDING)),
            pending_up: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn set_class(&self, class: TransportClass) {
        let prev = self.class.swap(class.to_wire_byte(), Ordering::Relaxed);
        if prev == METER_CLASS_PENDING {
            let held = self.pending_up.swap(0, Ordering::Relaxed);
            self.metrics.record_bytes(class, held, 0);
        }
    }

    pub fn stop(&self) {
        self.class.store(METER_CLASS_OFF, Ordering::Relaxed);
        self.pending_up.store(0, Ordering::Relaxed);
    }

    fn record(&self, up: u64, down: u64) {
        match self.class.load(Ordering::Relaxed) {
            METER_CLASS_OFF => {}
            METER_CLASS_PENDING => {
                self.pending_up.fetch_add(up, Ordering::Relaxed);
            }
            wire => self
                .metrics
                .record_bytes(TransportClass::from_wire_byte(wire), up, down),
        }
    }
}

/// Loopback socket half that reports bytes to a [`ByteMeter`]: reads count as upload (app to
/// server), writes as download.
pub struct Metered<T> {
    inner: T,
    meter: ByteMeter,
}

impl<T> Metered<T> {
    pub fn new(inner: T, meter: ByteMeter) -> Self {
        Self { inner, meter }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for Metered<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let res = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &res {
            let n = buf.filled().len() - before;
            if n > 0 {
                self.meter.record(n as u64, 0);
            }
        }
        res
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Metered<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let res = Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = &res
            && *n > 0
        {
            self.meter.record(0, *n as u64);
        }
        res
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

type MeteredRead = Metered<tokio::net::tcp::OwnedReadHalf>;
type MeteredWrite = Metered<tokio::net::tcp::OwnedWriteHalf>;

/// Client-side raw splice of a loopback connection onto a `t3-quic/1` (legacy) stream, with
/// the bytes accounted to `class`.
pub async fn bridge_quic_and_tcp_metered(
    send: quinn::SendStream,
    recv: quinn::RecvStream,
    tcp: TcpStream,
    metrics: Arc<SemanticMetricsAtomic>,
    class: TransportClass,
) {
    let _ = tcp.set_nodelay(true);
    let meter = ByteMeter::new(metrics);
    meter.set_class(class);
    let (tcp_r, tcp_w) = tcp.into_split();
    let reader = BufReader::with_capacity(IO_CHUNK_BYTES, Metered::new(tcp_r, meter.clone()));
    bridge_buffered_and_quic(reader, Metered::new(tcp_w, meter), send, recv).await;
}

#[derive(Debug, Clone)]
pub(crate) struct ParsedHttpHead {
    raw: Vec<u8>,
    method: Option<String>,
    path: Option<String>,
    pub(crate) status_code: Option<u16>,
    pub(crate) content_length: Option<u64>,
    pub(crate) is_chunked: bool,
    is_upgrade: bool,
    is_sse: bool,
    expect_continue: bool,
    connection_close: bool,
    no_bulk: bool,
    transport_class: Option<TransportClass>,
    bulk_priority: Option<BulkPriority>,
    #[allow(dead_code)]
    bulk_compression: BulkCompressionHint,
}

impl ParsedHttpHead {
    fn effective_request_class(&self) -> TransportClass {
        if let Some(explicit) = self.transport_class {
            return explicit;
        }
        if let Some(path) = self.path.as_deref() {
            return TransportClass::classify_path(path);
        }
        TransportClass::Control
    }

    fn effective_bulk_priority(&self, fallback_class: TransportClass) -> BulkPriority {
        self.bulk_priority.unwrap_or_else(|| {
            self.transport_class
                .unwrap_or(fallback_class)
                .default_bulk_priority()
        })
    }
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|pos| pos + 4)
}

fn is_http_request_prefix(buf: &[u8]) -> bool {
    const METHODS: &[&[u8]] = &[
        b"GET ",
        b"POST ",
        b"PUT ",
        b"DELETE ",
        b"PATCH ",
        b"HEAD ",
        b"OPTIONS ",
    ];
    METHODS.iter().any(|m| buf.starts_with(m))
}

pub(crate) fn parse_http_head(raw: Vec<u8>, is_request: bool) -> Option<ParsedHttpHead> {
    let text = std::str::from_utf8(&raw).ok()?;
    let mut lines = text.split("\r\n");
    let first_line = lines.next()?;

    let (method, path, status_code, is_http10) = if is_request {
        let mut parts = first_line.split_whitespace();
        let method = parts.next()?.to_ascii_uppercase();
        let path = parts.next()?.to_string();
        let version = parts.next()?;
        if !version.starts_with("HTTP/1.") {
            return None;
        }
        (Some(method), Some(path), None, version == "HTTP/1.0")
    } else {
        let mut parts = first_line.split_whitespace();
        let version = parts.next()?;
        if !version.starts_with("HTTP/1.") {
            return None;
        }
        let code: u16 = parts.next()?.parse().ok()?;
        (None, None, Some(code), version == "HTTP/1.0")
    };

    let mut content_length = None;
    let mut is_chunked = false;
    let mut is_upgrade = false;
    let mut is_sse = false;
    let mut expect_continue = false;
    let mut connection_close = is_http10;
    let mut has_keep_alive = false;
    let mut no_bulk = false;
    let mut transport_class = None;
    let mut bulk_priority = None;
    let mut bulk_compression = BulkCompressionHint::Auto;

    for line in lines {
        if line.is_empty() {
            break;
        }
        let Some((name, val)) = line.split_once(':') else {
            continue;
        };
        let name_lower = name.trim().to_ascii_lowercase();
        let val_trimmed = val.trim();
        let val_lower = val_trimmed.to_ascii_lowercase();

        match name_lower.as_str() {
            "content-length" => {
                if let Ok(len) = val_trimmed.parse::<u64>() {
                    content_length = Some(len);
                }
            }
            "transfer-encoding" => {
                if val_lower.contains("chunked") {
                    is_chunked = true;
                }
            }
            "upgrade" => {
                if !val_trimmed.is_empty() {
                    is_upgrade = true;
                }
            }
            "connection" => {
                if val_lower.contains("upgrade") {
                    is_upgrade = true;
                }
                if val_lower.contains("close") {
                    connection_close = true;
                }
                if val_lower.contains("keep-alive") {
                    has_keep_alive = true;
                }
            }
            "accept" | "content-type" => {
                if val_lower.contains("text/event-stream") {
                    is_sse = true;
                }
            }
            "expect" => {
                if val_lower.contains("100-continue") {
                    expect_continue = true;
                }
            }
            "x-t3-no-bulk" => {
                if val_trimmed == "1" || val_lower == "true" {
                    no_bulk = true;
                }
            }
            HEADER_TRANSPORT_CLASS => {
                transport_class = TransportClass::from_header_value(val_trimmed);
            }
            HEADER_BULK_PRIORITY => {
                bulk_priority = BulkPriority::parse(val_trimmed);
            }
            HEADER_BULK_COMPRESSION => {
                if let Some(hint) = BulkCompressionHint::parse(val_trimmed) {
                    bulk_compression = hint;
                }
            }
            _ => {}
        }
    }

    if is_http10 && has_keep_alive {
        connection_close = false;
    }

    Some(ParsedHttpHead {
        raw,
        method,
        path,
        status_code,
        content_length,
        is_chunked,
        is_upgrade,
        is_sse,
        expect_continue,
        connection_close,
        no_bulk,
        transport_class,
        bulk_priority,
        bulk_compression,
    })
}

/// Validate a raw HTTP/1.x request head received on `STREAM_KIND_HTTP_BULK`:
/// must end at its exact `\r\n\r\n` boundary (no LF-only head, no smuggled trailing bytes,
/// no bare CR/LF or NUL bytes), parse cleanly as an HTTP/1.x request, and not target the
/// internal server-profile upload route.
fn validate_server_http_bulk_request_head(headers: &[u8]) -> Option<ParsedHttpHead> {
    if find_header_end(headers) != Some(headers.len()) {
        return None;
    }
    for (i, &b) in headers.iter().enumerate() {
        if b == 0
            || (b == b'\n' && (i == 0 || headers[i - 1] != b'\r'))
            || (b == b'\r' && headers.get(i + 1) != Some(&b'\n'))
        {
            return None;
        }
    }
    let parsed = parse_http_head(headers.to_vec(), true)?;
    if parsed
        .path
        .as_deref()
        .is_some_and(is_server_profile_upload_path)
    {
        return None;
    }
    Some(parsed)
}

/// Sanitize client-supplied forwarding/internal headers and inject trusted QUIC proxy markers
/// (`X-T3-Quic-Proxy: 1`, optional `X-Forwarded-For`, and optional `X-T3-Quic-Bulk: 1`) before
/// forwarding an HTTP/1.1 request head to T3's loopback Node.js server.
fn prepare_proxied_http_head(
    raw_head: &[u8],
    peer_ip: Option<IpAddr>,
    bulk_active: bool,
) -> Vec<u8> {
    let Some(end) = raw_head.len().checked_sub(4) else {
        return raw_head.to_vec();
    };
    if &raw_head[end..] != b"\r\n\r\n" {
        return raw_head.to_vec();
    }
    let body = &raw_head[..end];
    let mut out = Vec::with_capacity(raw_head.len() + 96);
    let mut first_line = true;
    let mut start = 0;
    while start <= body.len() {
        let next_crlf = body[start..]
            .windows(2)
            .position(|w| w == b"\r\n")
            .map(|pos| start + pos);
        let line_end = next_crlf.unwrap_or(body.len());
        let line = &body[start..line_end];
        if first_line {
            out.extend_from_slice(line);
            out.extend_from_slice(b"\r\n");
            first_line = false;
        } else if !line.is_empty() {
            let strip = line
                .iter()
                .position(|&b| b == b':')
                .and_then(|colon| std::str::from_utf8(&line[..colon]).ok())
                .is_some_and(|name| {
                    let lower = name.trim().to_ascii_lowercase();
                    lower.starts_with(HEADER_QUIC_SERVER_PROFILE)
                        || lower == HEADER_QUIC_PROXY
                        || lower == HEADER_QUIC_BULK_ACTIVE
                        || lower == "x-forwarded-for"
                });
            if !strip {
                out.extend_from_slice(line);
                out.extend_from_slice(b"\r\n");
            }
        }
        match next_crlf {
            Some(pos) => start = pos + 2,
            None => break,
        }
    }
    out.extend_from_slice(b"X-T3-Quic-Proxy: 1\r\n");
    if let Some(ip) = peer_ip {
        out.extend_from_slice(format!("X-Forwarded-For: {ip}\r\n").as_bytes());
    }
    if bulk_active {
        out.extend_from_slice(b"X-T3-Quic-Bulk: 1\r\n");
    }
    out.extend_from_slice(b"\r\n");
    out
}

#[cfg(test)]
fn inject_quic_bulk_request_header(raw_head: &[u8]) -> Vec<u8> {
    prepare_proxied_http_head(raw_head, None, true)
}

pub(crate) async fn read_http_head<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
) -> io::Result<Option<Vec<u8>>> {
    let mut head = Vec::with_capacity(1024);
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if head.is_empty() {
                return Ok(None);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "EOF before HTTP header end",
            ));
        }

        let search_start = head.len().saturating_sub(3);
        let max_take = (MAX_HEADER_BYTES - head.len()).min(available.len());
        head.extend_from_slice(&available[..max_take]);

        if let Some(rel_end) = find_header_end(&head[search_start..]) {
            let total_end = search_start + rel_end;
            let consumed = total_end - (head.len() - max_take);
            head.truncate(total_end);
            reader.consume(consumed);
            return Ok(Some(head));
        }

        reader.consume(max_take);
        if head.len() >= MAX_HEADER_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "HTTP header exceeds maximum length",
            ));
        }
    }
}

fn rewrite_chunked_headers_to_fixed(raw_head: &[u8], content_length: u64) -> Vec<u8> {
    let Ok(text) = std::str::from_utf8(raw_head) else {
        return raw_head.to_vec();
    };
    let mut out = String::with_capacity(raw_head.len() + 32);
    let mut lines = text.split("\r\n");
    if let Some(status_line) = lines.next() {
        out.push_str(status_line);
        out.push_str("\r\n");
    }
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((name, _)) = line.split_once(':') {
            let lower = name.trim().to_ascii_lowercase();
            if lower == "transfer-encoding" || lower == "content-length" {
                continue;
            }
        }
        out.push_str(line);
        out.push_str("\r\n");
    }
    out.push_str(&format!("Content-Length: {content_length}\r\n\r\n"));
    out.into_bytes()
}

pub(crate) fn response_has_no_body(req_method: Option<&str>, status_code: Option<u16>) -> bool {
    if req_method == Some("HEAD") {
        return true;
    }
    matches!(status_code, Some(100..=199 | 204 | 304))
}

async fn read_line_crlf<R: AsyncRead + Unpin>(reader: &mut BufReader<R>) -> io::Result<Vec<u8>> {
    let mut line = Vec::with_capacity(64);
    let n = reader.read_until(b'\n', &mut line).await?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "unexpected EOF in chunked stream",
        ));
    }
    Ok(line)
}

fn parse_chunk_size_line(line: &[u8]) -> io::Result<usize> {
    let text = std::str::from_utf8(line)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid utf8 chunk size"))?;
    let trimmed = text.trim();
    let hex_part = trimmed.split(';').next().unwrap_or("").trim();
    usize::from_str_radix(hex_part, 16)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid hex chunk size"))
}

pub(crate) async fn read_next_http_chunk<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
) -> io::Result<Option<Vec<u8>>> {
    let size_line = read_line_crlf(reader).await?;
    let size = parse_chunk_size_line(&size_line)?;
    if size == 0 {
        loop {
            let trailer = read_line_crlf(reader).await?;
            if trailer == b"\r\n" || trailer == b"\n" {
                break;
            }
        }
        return Ok(None);
    }
    if size > 64 * 1024 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "single HTTP chunk exceeds 64 MiB limit",
        ));
    }
    let mut data = vec![0u8; size];
    reader.read_exact(&mut data).await?;
    let mut crlf = [0u8; 2];
    reader.read_exact(&mut crlf).await?;
    Ok(Some(data))
}

async fn write_exact_from_async_to_spool<R: AsyncRead + Unpin>(
    reader: &mut R,
    total_len: u64,
    profiler: Option<&ProfilerHandle>,
) -> io::Result<SpooledTempFile> {
    let mut file = tempfile::spooled_tempfile(BULK_SPOOL_RAM_THRESHOLD);
    let mut buf = vec![0u8; IO_CHUNK_BYTES];
    let mut remaining = total_len;
    let mut read_total = 0u64;
    let mut first_chunk_seen = false;
    while remaining > 0 {
        let to_read = (remaining as usize).min(buf.len());
        if let Some(p) = profiler {
            p.set_phase(TransferPhase::UpstreamRead);
        }
        let read_start = Instant::now();
        let read_start_ms = profiler.map(ProfilerHandle::elapsed_ms);
        let n = reader.read(&mut buf[..to_read]).await?;
        let read_elapsed = read_start.elapsed();
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "EOF while spooling HTTP body",
            ));
        }
        if let Some(p) = profiler {
            p.add_wait(WaitKind::UpstreamRead, read_elapsed);
            if !first_chunk_seen {
                first_chunk_seen = true;
                let now_ms = p.elapsed_ms();
                p.update_milestones(|m| {
                    if m.first_upstream_chunk_ms.is_none() {
                        m.first_upstream_chunk_ms = Some(now_ms);
                    }
                });
            }
            if read_elapsed.as_millis() as u64 >= STALL_THRESHOLD_MS
                && let Some(s_ms) = read_start_ms
            {
                p.record_blocking_stall(
                    TransferPhase::UpstreamRead,
                    s_ms,
                    p.elapsed_ms(),
                    read_total,
                    read_total + n as u64,
                    Some("upstream HTTP body read stall".to_string()),
                );
            }
            p.set_phase(TransferPhase::DiskWrite);
        }
        let write_start = Instant::now();
        let write_start_ms = profiler.map(ProfilerHandle::elapsed_ms);
        file.write_all(&buf[..n])?;
        let write_elapsed = write_start.elapsed();
        read_total = read_total.saturating_add(n as u64);
        if let Some(p) = profiler {
            p.add_wait(WaitKind::SpoolWrite, write_elapsed);
            p.add_upstream_bytes(n as u64);
            if write_elapsed.as_millis() as u64 >= STALL_THRESHOLD_MS
                && let Some(s_ms) = write_start_ms
            {
                p.record_blocking_stall(
                    TransferPhase::DiskWrite,
                    s_ms,
                    p.elapsed_ms(),
                    read_total.saturating_sub(n as u64),
                    read_total,
                    Some("upstream spool write stall".to_string()),
                );
            }
        }
        remaining -= n as u64;
    }
    file.flush()?;
    file.seek(SeekFrom::Start(0))?;
    if let Some(p) = profiler {
        let now_ms = p.elapsed_ms();
        p.update_milestones(|m| {
            m.upstream_done_ms = Some(now_ms);
        });
    }
    Ok(file)
}

async fn write_spool_to_async<W: AsyncWrite + Unpin>(
    file: &mut SpooledTempFile,
    writer: &mut W,
) -> io::Result<()> {
    file.seek(SeekFrom::Start(0))?;
    let mut buf = vec![0u8; IO_CHUNK_BYTES];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        writer.write_all(&buf[..n]).await?;
    }
    Ok(())
}

async fn copy_exact_bytes<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    reader: &mut R,
    writer: &mut W,
    mut remaining: u64,
    profiler: Option<&ProfilerHandle>,
    is_server_to_quic: bool,
) -> io::Result<()> {
    let mut buf = vec![0u8; IO_CHUNK_BYTES];
    let mut copied = 0u64;
    let mut first_seen = false;
    while remaining > 0 {
        let to_read = (remaining as usize).min(buf.len());
        if let Some(p) = profiler {
            p.set_phase(if is_server_to_quic {
                TransferPhase::UpstreamRead
            } else {
                TransferPhase::QuicRead
            });
        }
        let r_start = Instant::now();
        let n = reader.read(&mut buf[..to_read]).await?;
        let r_elapsed = r_start.elapsed();
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "EOF during fixed-length body copy",
            ));
        }
        if let Some(p) = profiler {
            p.add_wait(
                if is_server_to_quic {
                    WaitKind::UpstreamRead
                } else {
                    WaitKind::QuicRead
                },
                r_elapsed,
            );
            if !first_seen {
                first_seen = true;
                let now_ms = p.elapsed_ms();
                if is_server_to_quic {
                    p.update_milestones(|m| {
                        if m.first_upstream_chunk_ms.is_none() {
                            m.first_upstream_chunk_ms = Some(now_ms);
                        }
                        if m.first_quic_write_ms.is_none() {
                            m.first_quic_write_ms = Some(now_ms);
                        }
                    });
                }
            }
            p.set_phase(if is_server_to_quic {
                TransferPhase::QuicWrite
            } else {
                TransferPhase::DiskWrite
            });
        }
        let w_start = Instant::now();
        writer.write_all(&buf[..n]).await?;
        let w_elapsed = w_start.elapsed();
        copied = copied.saturating_add(n as u64);
        if let Some(p) = profiler {
            p.add_wait(
                if is_server_to_quic {
                    WaitKind::QuicWrite
                } else {
                    WaitKind::DiskWrite
                },
                w_elapsed,
            );
            p.add_bytes(n as u64);
            if is_server_to_quic {
                p.add_upstream_bytes(n as u64);
            }
            if w_elapsed.as_millis() as u64 >= STALL_THRESHOLD_MS {
                let end_ms = p.elapsed_ms();
                p.record_blocking_stall(
                    if is_server_to_quic {
                        TransferPhase::QuicWrite
                    } else {
                        TransferPhase::DiskWrite
                    },
                    end_ms.saturating_sub(w_elapsed.as_millis() as u64),
                    end_ms,
                    copied.saturating_sub(n as u64),
                    copied,
                    None,
                );
            }
        }
        remaining -= n as u64;
    }
    Ok(())
}

async fn write_framed_chunk_wire(
    send: &mut quinn::SendStream,
    raw_http_chunk_bytes: &[u8],
) -> io::Result<()> {
    if raw_http_chunk_bytes.is_empty() {
        return Ok(());
    }
    let len = u32::try_from(raw_http_chunk_bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "chunk frame too large"))?;
    send.write_all(&len.to_be_bytes()).await?;
    send.write_all(raw_http_chunk_bytes).await?;
    Ok(())
}

async fn write_http_chunk_as_framed_wire(
    send: &mut quinn::SendStream,
    decoded_payload: &[u8],
) -> io::Result<()> {
    if decoded_payload.is_empty() {
        return Ok(());
    }
    let prefix = format!("{:x}\r\n", decoded_payload.len());
    let total = prefix.len() + decoded_payload.len() + 2;
    let len = u32::try_from(total)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "chunk too large"))?;
    send.write_all(&len.to_be_bytes()).await?;
    send.write_all(prefix.as_bytes()).await?;
    send.write_all(decoded_payload).await?;
    send.write_all(b"\r\n").await?;
    Ok(())
}

async fn forward_framed_chunks_to_async<W: AsyncWrite + Unpin>(
    recv: &mut quinn::RecvStream,
    writer: &mut W,
) -> io::Result<()> {
    let mut len_buf = [0u8; 4];
    loop {
        recv.read_exact(&mut len_buf)
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
        let len = u32::from_be_bytes(len_buf) as usize;
        if len == 0 {
            return Ok(());
        }
        if len > 64 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "framed chunk exceeds limit",
            ));
        }
        let mut buf = vec![0u8; len];
        recv.read_exact(&mut buf)
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
        writer.write_all(&buf).await?;
    }
}

pub(crate) async fn read_u8(recv: &mut quinn::RecvStream) -> io::Result<u8> {
    let mut b = [0u8; 1];
    recv.read_exact(&mut b)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
    Ok(b[0])
}

pub(crate) async fn read_u32(recv: &mut quinn::RecvStream) -> io::Result<u32> {
    let mut b = [0u8; 4];
    recv.read_exact(&mut b)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
    Ok(u32::from_be_bytes(b))
}

pub(crate) async fn read_u64(recv: &mut quinn::RecvStream) -> io::Result<u64> {
    let mut b = [0u8; 8];
    recv.read_exact(&mut b)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
    Ok(u64::from_be_bytes(b))
}

async fn read_header_bytes(recv: &mut quinn::RecvStream) -> io::Result<Vec<u8>> {
    let len = read_u32(recv).await? as usize;
    if len == 0 || len > MAX_HEADER_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid HTTP header frame size",
        ));
    }
    let mut buf = vec![0u8; len];
    recv.read_exact(&mut buf)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
    Ok(buf)
}

async fn write_json_frame<T: Serialize>(send: &mut quinn::SendStream, value: &T) -> io::Result<()> {
    let bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
    if bytes.len() > MAX_JSON_META_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "JSON metadata frame exceeds limit",
        ));
    }
    send.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
    send.write_all(&bytes).await?;
    Ok(())
}

async fn read_json_frame<T: for<'de> Deserialize<'de>>(
    recv: &mut quinn::RecvStream,
) -> io::Result<T> {
    let len = read_u32(recv).await? as usize;
    if len == 0 || len > MAX_JSON_META_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid JSON metadata frame size",
        ));
    }
    let mut buf = vec![0u8; len];
    recv.read_exact(&mut buf)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
    serde_json::from_slice(&buf).map_err(io::Error::other)
}

/// Splice a fresh loopback TCP connection onto the direct HTTPS/TCP origin forwarder untouched.
/// Used when the QUIC session is down so the app keeps working over plain HTTPS while the
/// tunnel reconnects in the background.
pub async fn bridge_tcp_to_direct(fallback_addr: SocketAddr, tcp: TcpStream) {
    let _ = tcp.set_nodelay(true);
    let (tcp_r, tcp_w) = tcp.into_split();
    let reader = BufReader::with_capacity(IO_CHUNK_BYTES, tcp_r);
    bridge_buffered_and_direct_tcp(fallback_addr, &[], reader, tcp_w).await;
}

async fn bridge_buffered_and_direct_tcp<R, W>(
    fallback_addr: SocketAddr,
    first_raw: &[u8],
    mut reader: BufReader<R>,
    mut tcp_w: W,
) where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let Ok(mut upstream) = TcpStream::connect(fallback_addr).await else {
        return;
    };
    let _ = upstream.set_nodelay(true);
    if upstream.write_all(first_raw).await.is_err() {
        return;
    }
    let buffered = reader.buffer().to_vec();
    if !buffered.is_empty() {
        reader.consume(buffered.len());
        if upstream.write_all(&buffered).await.is_err() {
            return;
        }
    }
    let mut tcp_r = reader.into_inner();
    let (mut up_r, mut up_w) = upstream.into_split();
    let c2s = async {
        let _ = tokio::io::copy(&mut tcp_r, &mut up_w).await;
        let _ = up_w.shutdown().await;
    };
    let s2c = async {
        let _ = tokio::io::copy(&mut up_r, &mut tcp_w).await;
        let _ = tcp_w.shutdown().await;
    };
    let _ = tokio::join!(c2s, s2c);
}

/// Hand a metered loopback connection to the direct HTTPS fallback; its bytes are not QUIC
/// traffic and are not counted.
async fn bridge_metered_to_direct(
    fallback_addr: SocketAddr,
    first_raw: &[u8],
    reader: BufReader<MeteredRead>,
    tcp_w: MeteredWrite,
    meter: &ByteMeter,
) {
    meter.stop();
    bridge_buffered_and_direct_tcp(fallback_addr, first_raw, reader, tcp_w).await;
}

/// Server-enforced allowlist of strictly read-only paths that may be prefetched inside a 0-RTT
/// flight during reconnect. Never permits mutating or side-effecting endpoints.
pub fn is_reconnect_prefetch_path_allowed(path: &str) -> bool {
    if path.is_empty()
        || path.len() > MAX_RECONNECT_PREFETCH_PATH_BYTES
        || path.contains(['\r', '\n', ' '])
    {
        return false;
    }
    let path_only = path.split('?').next().unwrap_or(path);
    matches!(
        path_only,
        "/.well-known/t3/environment" | "/api/mobile/android/update"
    )
}

#[derive(Debug, Clone)]
pub struct ReconnectPrefetchRequest {
    pub paths: Vec<String>,
    pub bulk_session_id: Option<[u8; 16]>,
    pub bulk_requested_depth: u8,
}

#[derive(Debug, Clone)]
pub struct ReconnectPrefetchItem {
    pub path: String,
    pub status: u16,
    pub raw_headers: Vec<u8>,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone, Default)]
pub struct ReconnectPrefetchResponse {
    pub bulk_max_depth: Option<u8>,
    pub items: Vec<ReconnectPrefetchItem>,
}

struct CachedPrefetchEntry {
    item: ReconnectPrefetchItem,
    stored_at: std::time::Instant,
}

/// Short-lived client cache populated from 0-RTT reconnect prefetch replies so the first
/// `GET /.well-known/t3/environment` (or similar read-only reconnect check) completes in <1 ms.
#[derive(Default)]
pub struct ReconnectPrefetchCache {
    entries: std::sync::Mutex<HashMap<String, CachedPrefetchEntry>>,
    hits: AtomicU64,
}

impl ReconnectPrefetchCache {
    pub fn store_items(&self, items: Vec<ReconnectPrefetchItem>) {
        if items.is_empty() {
            return;
        }
        let now = std::time::Instant::now();
        if let Ok(mut guard) = self.entries.lock() {
            guard.retain(|_, v| now.duration_since(v.stored_at) < RECONNECT_PREFETCH_TTL);
            for item in items {
                guard.insert(
                    item.path.clone(),
                    CachedPrefetchEntry {
                        item,
                        stored_at: now,
                    },
                );
            }
        }
    }

    pub fn take_fresh(&self, path: &str) -> Option<ReconnectPrefetchItem> {
        let now = std::time::Instant::now();
        let mut guard = self.entries.lock().ok()?;
        let entry = guard.remove(path)?;
        if now.duration_since(entry.stored_at) < RECONNECT_PREFETCH_TTL {
            self.hits.fetch_add(1, Ordering::Relaxed);
            Some(entry.item)
        } else {
            None
        }
    }

    pub fn clear(&self) {
        if let Ok(mut guard) = self.entries.lock() {
            guard.clear();
        }
    }

    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }
}

async fn read_u16(recv: &mut quinn::RecvStream) -> io::Result<u16> {
    let mut b = [0u8; 2];
    recv.read_exact(&mut b)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
    Ok(u16::from_be_bytes(b))
}

fn rewrite_prefetch_headers(raw_head: &[u8], body_len: usize) -> Vec<u8> {
    let Ok(text) = std::str::from_utf8(raw_head) else {
        return raw_head.to_vec();
    };
    let mut out = String::with_capacity(raw_head.len() + 64);
    let mut lines = text.split("\r\n");
    if let Some(status_line) = lines.next() {
        out.push_str(status_line);
        out.push_str("\r\n");
    }
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((name, _)) = line.split_once(':') {
            let lower = name.trim().to_ascii_lowercase();
            if lower == "transfer-encoding" || lower == "content-length" || lower == "connection" {
                continue;
            }
        }
        out.push_str(line);
        out.push_str("\r\n");
    }
    out.push_str(&format!(
        "Content-Length: {body_len}\r\nX-T3-Quic-0RTT-Prefetch: 1\r\n\r\n"
    ));
    out.into_bytes()
}

async fn fetch_local_upstream_for_prefetch(
    upstream: &UpstreamConnector,
    path: &str,
) -> Option<ReconnectPrefetchItem> {
    let (mut tcp, upstream_addr) = upstream.connect_for_prefetch().await.ok()?;
    let _ = tcp.set_nodelay(true);
    let req_head = format!(
        "GET {path} HTTP/1.1\r\nHost: {upstream_addr}\r\nConnection: close\r\nAccept-Encoding: identity\r\n\r\n"
    );
    tcp.write_all(req_head.as_bytes()).await.ok()?;
    tcp.flush().await.ok()?;

    let (r, _w) = tcp.into_split();
    let mut reader = BufReader::with_capacity(16 * 1024, r);
    let raw_head = tokio::time::timeout(Duration::from_millis(750), read_http_head(&mut reader))
        .await
        .ok()?
        .ok()??;
    let parsed = parse_http_head(raw_head.clone(), false)?;
    let status = parsed.status_code?;
    if !(200..=299).contains(&status) {
        return None;
    }

    let body = if response_has_no_body(Some("GET"), Some(status)) {
        Vec::new()
    } else if let Some(len) = parsed.content_length {
        if len as usize > MAX_RECONNECT_PREFETCH_BODY_BYTES {
            return None;
        }
        let mut buf = vec![0u8; len as usize];
        reader.read_exact(&mut buf).await.ok()?;
        buf
    } else if parsed.is_chunked {
        let mut out = Vec::new();
        while let Some(chunk) = read_next_http_chunk(&mut reader).await.ok()? {
            if out.len().saturating_add(chunk.len()) > MAX_RECONNECT_PREFETCH_BODY_BYTES {
                return None;
            }
            out.extend_from_slice(&chunk);
        }
        out
    } else {
        let mut out = Vec::new();
        let mut tmp = [0u8; 8192];
        loop {
            let n = reader.read(&mut tmp).await.ok()?;
            if n == 0 {
                break;
            }
            if out.len().saturating_add(n) > MAX_RECONNECT_PREFETCH_BODY_BYTES {
                return None;
            }
            out.extend_from_slice(&tmp[..n]);
        }
        out
    };

    let clean_headers = rewrite_prefetch_headers(&raw_head, body.len());
    Some(ReconnectPrefetchItem {
        path: path.to_string(),
        status,
        raw_headers: clean_headers,
        body,
    })
}

/// Client helper: write `STREAM_KIND_RECONNECT_PREFETCH` immediately (including inside 0-RTT).
pub async fn client_write_reconnect_prefetch(
    conn: &quinn::Connection,
    req: &ReconnectPrefetchRequest,
) -> io::Result<quinn::RecvStream> {
    let (mut send, recv) = conn
        .open_bi()
        .await
        .map_err(|e| io::Error::other(format!("open reconnect prefetch stream failed: {e}")))?;
    let _ = send.set_priority(TransportClass::Control.quic_stream_priority());

    let paths: Vec<&str> = req
        .paths
        .iter()
        .map(String::as_str)
        .filter(|p| is_reconnect_prefetch_path_allowed(p))
        .take(MAX_RECONNECT_PREFETCH_PATHS)
        .collect();

    let mut frame = Vec::with_capacity(64 + paths.len() * 40);
    frame.push(STREAM_KIND_RECONNECT_PREFETCH);
    let flags = if req.bulk_session_id.is_some() {
        RECONNECT_PREFETCH_FLAG_BULK
    } else {
        0
    };
    frame.push(flags);
    if let Some(sid) = req.bulk_session_id {
        frame.extend_from_slice(&sid);
        frame.push(req.bulk_requested_depth);
    }
    frame.push(paths.len() as u8);
    for p in paths {
        let bytes = p.as_bytes();
        frame.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
        frame.extend_from_slice(bytes);
    }

    send.write_all(&frame).await?;
    send.finish()
        .map_err(|e| io::Error::other(format!("finish reconnect prefetch stream failed: {e}")))?;
    Ok(recv)
}

/// Client helper: read the server's `STREAM_KIND_RECONNECT_PREFETCH` reply.
/// Returns an empty default response if the server is older and closed the unknown stream cleanly.
pub async fn client_read_reconnect_prefetch(
    mut recv: quinn::RecvStream,
) -> io::Result<ReconnectPrefetchResponse> {
    let mut bulk_byte = [0u8; 1];
    match recv.read_exact(&mut bulk_byte).await {
        Ok(()) => {}
        Err(quinn::ReadExactError::FinishedEarly(0)) => {
            // Older server that ignored STREAM_KIND_RECONNECT_PREFETCH and called send.finish().
            return Ok(ReconnectPrefetchResponse::default());
        }
        Err(e) => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string())),
    }
    let bulk_max_depth = if bulk_byte[0] > 0 {
        Some(bulk_byte[0])
    } else {
        None
    };
    let count = usize::from(read_u8(&mut recv).await?).min(MAX_RECONNECT_PREFETCH_PATHS);
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        let path_len = usize::from(read_u16(&mut recv).await?);
        if path_len == 0 || path_len > MAX_RECONNECT_PREFETCH_PATH_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid prefetch path length",
            ));
        }
        let mut path_buf = vec![0u8; path_len];
        recv.read_exact(&mut path_buf)
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
        let path = String::from_utf8(path_buf).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "invalid utf8 prefetch path")
        })?;
        let status = read_u16(&mut recv).await?;
        let raw_headers = read_header_bytes(&mut recv).await?;
        let body_len = read_u32(&mut recv).await? as usize;
        if body_len > MAX_RECONNECT_PREFETCH_BODY_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "prefetch body exceeds limit",
            ));
        }
        let mut body = vec![0u8; body_len];
        if body_len > 0 {
            recv.read_exact(&mut body)
                .await
                .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
        }
        items.push(ReconnectPrefetchItem {
            path,
            status,
            raw_headers,
            body,
        });
    }
    Ok(ReconnectPrefetchResponse {
        bulk_max_depth,
        items,
    })
}

/// Server helper: parse the incoming `STREAM_KIND_RECONNECT_PREFETCH` payload.
pub async fn server_read_reconnect_prefetch_req(
    recv: &mut quinn::RecvStream,
) -> io::Result<ReconnectPrefetchRequest> {
    let flags = read_u8(recv).await?;
    let (bulk_session_id, bulk_requested_depth) = if (flags & RECONNECT_PREFETCH_FLAG_BULK) != 0 {
        let mut sid = [0u8; 16];
        recv.read_exact(&mut sid)
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
        let depth = read_u8(recv).await?;
        (Some(sid), depth)
    } else {
        (None, 0)
    };
    let count = usize::from(read_u8(recv).await?).min(MAX_RECONNECT_PREFETCH_PATHS);
    let mut paths = Vec::with_capacity(count);
    for _ in 0..count {
        let path_len = usize::from(read_u16(recv).await?);
        if path_len == 0 || path_len > MAX_RECONNECT_PREFETCH_PATH_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid prefetch path length",
            ));
        }
        let mut path_buf = vec![0u8; path_len];
        recv.read_exact(&mut path_buf)
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
        if let Ok(path) = String::from_utf8(path_buf)
            && is_reconnect_prefetch_path_allowed(&path)
        {
            paths.push(path);
        }
    }
    Ok(ReconnectPrefetchRequest {
        paths,
        bulk_session_id,
        bulk_requested_depth,
    })
}

/// Server helper: fetch allowlisted read-only paths concurrently from loopback upstream and
/// stream back the compact [`ReconnectPrefetchResponse`].
pub async fn server_write_reconnect_prefetch_resp(
    mut send: quinn::SendStream,
    upstream: UpstreamConnector,
    paths: Vec<String>,
    bulk_max_depth: Option<u8>,
) {
    let _ = send.set_priority(TransportClass::Control.quic_stream_priority());
    let mut fetches = tokio::task::JoinSet::new();
    for path in paths.into_iter().take(MAX_RECONNECT_PREFETCH_PATHS) {
        if !is_reconnect_prefetch_path_allowed(&path) {
            continue;
        }
        let upstream_clone = upstream.clone();
        fetches
            .spawn(async move { fetch_local_upstream_for_prefetch(&upstream_clone, &path).await });
    }
    let mut items = Vec::new();
    while let Some(joined) = fetches.join_next().await {
        if let Ok(Some(item)) = joined {
            items.push(item);
        }
    }

    let mut out = Vec::with_capacity(128);
    out.push(bulk_max_depth.unwrap_or(0));
    out.push(items.len() as u8);
    for item in items {
        let path_bytes = item.path.as_bytes();
        out.extend_from_slice(&(path_bytes.len() as u16).to_be_bytes());
        out.extend_from_slice(path_bytes);
        out.extend_from_slice(&item.status.to_be_bytes());
        out.extend_from_slice(&(item.raw_headers.len() as u32).to_be_bytes());
        out.extend_from_slice(&item.raw_headers);
        out.extend_from_slice(&(item.body.len() as u32).to_be_bytes());
        out.extend_from_slice(&item.body);
    }
    let _ = send.write_all(&out).await;
    let _ = send.finish();
}

/// Active client QUIC session handed to `handle_client_tcp_v2` (and returned on stale-session refresh).
pub struct QuicClientSession {
    pub conn: quinn::Connection,
    pub is_v2: bool,
    pub bulk: Option<Arc<BulkPlane>>,
    pub video_router: Option<Arc<PreviewVideoRouter>>,
    pub socket: Option<Arc<AdaptiveRedundancySocket>>,
}

/// One-shot callback used when `conn.open_bi()` fails on a freshly accepted loopback socket
/// (e.g. `current_conn` closed just after `GetSession` returned it) so we re-dial QUIC over UDP
/// before ever considering the direct TCP fallback.
pub type SessionRefreshFn = Box<
    dyn FnOnce(usize) -> Pin<Box<dyn Future<Output = Option<QuicClientSession>> + Send>> + Send,
>;

async fn open_bi_or_refresh(
    conn: &mut quinn::Connection,
    bulk_plane: &mut Option<Arc<BulkPlane>>,
    video_router: &mut Option<Arc<PreviewVideoRouter>>,
    socket: &mut Option<Arc<AdaptiveRedundancySocket>>,
    refresh: &mut Option<SessionRefreshFn>,
) -> Option<(quinn::SendStream, quinn::RecvStream, bool)> {
    if let Ok((send, recv)) = conn.open_bi().await {
        return Some((send, recv, true));
    }
    let stale_id = conn.stable_id();
    let refreshed = refresh.take()?(stale_id).await?;
    *conn = refreshed.conn;
    *bulk_plane = refreshed.bulk;
    *video_router = refreshed.video_router;
    *socket = refreshed.socket;
    let (send, recv) = conn.open_bi().await.ok()?;
    Some((send, recv, refreshed.is_v2))
}

/// Handle an incoming local loopback TCP connection on the **client** side with semantic routing.
#[allow(clippy::too_many_arguments)]
pub async fn handle_client_tcp_v2(
    mut conn: quinn::Connection,
    mut bulk_plane: Option<Arc<BulkPlane>>,
    semantic_metrics: Arc<SemanticMetricsAtomic>,
    mut video_router: Option<Arc<PreviewVideoRouter>>,
    video_metrics: Arc<PreviewVideoMetricsAtomic>,
    disabled_classes: Arc<DisabledClassesAtomic>,
    direct_fallback_addr: Option<SocketAddr>,
    prefetch_cache: Option<Arc<ReconnectPrefetchCache>>,
    mut refresh_session: Option<SessionRefreshFn>,
    mut socket: Option<Arc<AdaptiveRedundancySocket>>,
    profile_store: Option<Arc<TransferProfileStore>>,
    tcp: TcpStream,
) {
    let _ = tcp.set_nodelay(true);
    let meter = ByteMeter::new(Arc::clone(&semantic_metrics));
    let (tcp_r, tcp_w) = tcp.into_split();
    let mut tcp_w = Metered::new(tcp_w, meter.clone());
    let mut reader = BufReader::with_capacity(IO_CHUNK_BYTES, Metered::new(tcp_r, meter.clone()));

    let first_chunk = match reader.fill_buf().await {
        Ok(b) if !b.is_empty() => b.to_vec(),
        _ => return,
    };

    if !is_http_request_prefix(&first_chunk) {
        if let Some((mut send, recv, is_v2)) = open_bi_or_refresh(
            &mut conn,
            &mut bulk_plane,
            &mut video_router,
            &mut socket,
            &mut refresh_session,
        )
        .await
        {
            let class = TransportClass::Control;
            semantic_metrics.record_stream(class);
            meter.set_class(class);
            let _ = send.set_priority(class.quic_stream_priority());
            if is_v2
                && send
                    .write_all(&[STREAM_KIND_RAW_TCP, class.to_wire_byte()])
                    .await
                    .is_err()
            {
                return;
            }
            bridge_buffered_and_quic(reader, tcp_w, send, recv).await;
        } else if let Some(fallback_addr) = direct_fallback_addr {
            semantic_metrics.record_direct_fallback();
            bridge_metered_to_direct(fallback_addr, &[], reader, tcp_w, &meter).await;
        }
        return;
    }

    let first_raw = match read_http_head(&mut reader).await {
        Ok(Some(h)) => h,
        _ => return,
    };

    let Some(first_parsed) = parse_http_head(first_raw.clone(), true) else {
        if let Some((mut send, recv, is_v2)) = open_bi_or_refresh(
            &mut conn,
            &mut bulk_plane,
            &mut video_router,
            &mut socket,
            &mut refresh_session,
        )
        .await
        {
            let class = TransportClass::Control;
            semantic_metrics.record_stream(class);
            meter.set_class(class);
            let _ = send.set_priority(class.quic_stream_priority());
            if is_v2
                && send
                    .write_all(&[STREAM_KIND_RAW_TCP, class.to_wire_byte()])
                    .await
                    .is_err()
            {
                return;
            }
            if send.write_all(&first_raw).await.is_err() {
                return;
            }
            bridge_buffered_and_quic(reader, tcp_w, send, recv).await;
        } else if let Some(fallback_addr) = direct_fallback_addr {
            semantic_metrics.record_direct_fallback();
            bridge_metered_to_direct(fallback_addr, &first_raw, reader, tcp_w, &meter).await;
        }
        return;
    };

    let mut first_parsed = first_parsed;
    loop {
        let req_class = first_parsed.effective_request_class();
        let req_disabled = disabled_classes.is_disabled(req_class);
        if !req_disabled
            && first_parsed.method.as_deref() == Some("GET")
            && !first_parsed.is_upgrade
            && !first_parsed.is_sse
            && !first_parsed.expect_continue
            && !first_parsed.is_chunked
            && first_parsed.content_length.unwrap_or(0) == 0
            && let Some(path) = first_parsed.path.as_deref()
            && let Some(hit) = prefetch_cache.as_deref().and_then(|c| c.take_fresh(path))
        {
            semantic_metrics.record_stream(req_class);
            meter.set_class(req_class);
            if tcp_w.write_all(&hit.raw_headers).await.is_err()
                || tcp_w.write_all(&hit.body).await.is_err()
                || tcp_w.flush().await.is_err()
            {
                return;
            }
            if first_parsed.connection_close {
                let _ = tcp_w.shutdown().await;
                return;
            }
            let next_raw = match read_http_head(&mut reader).await {
                Ok(Some(h)) => h,
                _ => return,
            };
            let Some(next_parsed) = parse_http_head(next_raw, true) else {
                return;
            };
            first_parsed = next_parsed;
            continue;
        }
        break;
    }

    let first_class = first_parsed.effective_request_class();
    let first_disabled = disabled_classes.is_disabled(first_class);
    if first_disabled && let Some(fallback_addr) = direct_fallback_addr {
        bridge_metered_to_direct(fallback_addr, &first_parsed.raw, reader, tcp_w, &meter).await;
        return;
    }
    let is_passthrough = first_parsed.is_upgrade
        || first_parsed.is_sse
        || first_parsed.expect_continue
        || matches!(
            first_class,
            TransportClass::Terminal
                | TransportClass::RealtimeAudio
                | TransportClass::RealtimeMedia
                | TransportClass::PreviewTunnel
        );

    if is_passthrough {
        if !first_disabled
            && first_parsed.is_upgrade
            && first_class == TransportClass::RealtimeMedia
            && conn.max_datagram_size().is_some()
            && conn.close_reason().is_none()
            && let Some(router) = video_router.clone()
        {
            semantic_metrics.record_stream(first_class);
            meter.set_class(first_class);
            let _ = client_handle_preview_video_ws(
                conn,
                router,
                reader,
                tcp_w,
                &first_parsed.raw,
                video_metrics,
            )
            .await;
            return;
        }
        if let Some((mut send, recv, is_v2)) = open_bi_or_refresh(
            &mut conn,
            &mut bulk_plane,
            &mut video_router,
            &mut socket,
            &mut refresh_session,
        )
        .await
        {
            semantic_metrics.record_stream(first_class);
            meter.set_class(first_class);
            let _ = send.set_priority(first_class.quic_stream_priority());
            if is_v2
                && send
                    .write_all(&[STREAM_KIND_RAW_TCP, first_class.to_wire_byte()])
                    .await
                    .is_err()
            {
                return;
            }
            if send.write_all(&first_parsed.raw).await.is_err() {
                return;
            }
            bridge_buffered_and_quic(reader, tcp_w, send, recv).await;
        } else if let Some(fallback_addr) = direct_fallback_addr {
            semantic_metrics.record_direct_fallback();
            bridge_metered_to_direct(fallback_addr, &first_parsed.raw, reader, tcp_w, &meter).await;
        }
        return;
    }

    let Some((mut send, mut recv, is_v2)) = open_bi_or_refresh(
        &mut conn,
        &mut bulk_plane,
        &mut video_router,
        &mut socket,
        &mut refresh_session,
    )
    .await
    else {
        if let Some(fallback_addr) = direct_fallback_addr {
            semantic_metrics.record_direct_fallback();
            bridge_metered_to_direct(fallback_addr, &first_parsed.raw, reader, tcp_w, &meter).await;
        }
        return;
    };
    if !is_v2 {
        semantic_metrics.record_stream(first_class);
        meter.set_class(first_class);
        if send.write_all(&first_parsed.raw).await.is_err() {
            return;
        }
        bridge_buffered_and_quic(reader, tcp_w, send, recv).await;
        return;
    }
    let _ = send.set_priority(first_class.quic_stream_priority());
    if send.write_all(&[STREAM_KIND_HTTP_BULK]).await.is_err() {
        return;
    }

    let mut current_req = Some(first_parsed);
    while let Some(req) = current_req.take() {
        let req_class = req.effective_request_class();
        let req_disabled = disabled_classes.is_disabled(req_class);
        if req_disabled && let Some(fallback_addr) = direct_fallback_addr {
            let _ = send.finish();
            bridge_metered_to_direct(fallback_addr, &req.raw, reader, tcp_w, &meter).await;
            return;
        }
        semantic_metrics.record_stream(req_class);
        meter.set_class(req_class);
        let _ = send.set_priority(req_class.quic_stream_priority());
        let effective_bulk = if req_disabled {
            None
        } else {
            bulk_plane.as_deref()
        };

        let apk_profiler = if req.method.as_deref() == Some("GET")
            && req.path.as_deref().is_some_and(is_android_apk_update_path)
        {
            let transfer_id = extract_header_from_raw_http(&req.raw, HEADER_UPDATE_TRANSFER_ID)
                .and_then(|raw| sanitize_transfer_id(&raw))
                .unwrap_or_else(|| generate_transfer_id("cli"));
            let range_header = extract_header_from_raw_http(&req.raw, "range");
            let compression_hint = extract_header_from_raw_http(&req.raw, HEADER_BULK_COMPRESSION);
            let p = ActiveTransferProfiler::start(StartProfileParams {
                transfer_id,
                role: TransferRole::Client,
                transport: "quic".to_string(),
                path: req.path.clone().unwrap_or_default(),
                range_header,
                offset_bytes: None,
                expected_bytes: None,
                compression_hint,
                primary_conn: Some(conn.clone()),
                bulk_plane: if req_disabled {
                    None
                } else {
                    bulk_plane.clone()
                },
                socket: socket.clone(),
            });
            Some(p)
        } else {
            None
        };
        let profiler_handle = apk_profiler.as_ref().map(ActiveTransferProfiler::handle);

        let req_res = send_client_http_request(&req, &mut reader, &mut send, effective_bulk).await;
        if let Err(err) = req_res {
            if let Some(profiler) = apk_profiler {
                let profile = profiler
                    .finish(TransferStatus::Failed, Some(err.to_string()), None)
                    .await;
                if let Some(store) = profile_store.as_ref() {
                    store.store(profile);
                }
            }
            break;
        }
        if let Some(ref handle) = profiler_handle {
            let now_ms = handle.elapsed_ms();
            handle.update_milestones(|m| {
                m.request_sent_ms = Some(now_ms);
            });
        }

        let resp_outcome = receive_client_http_response(
            &mut recv,
            &mut tcp_w,
            effective_bulk,
            req_class,
            &meter,
            profiler_handle.as_ref(),
        )
        .await;
        let keep_alive = match resp_outcome {
            Ok((ka, transfer_stats)) => {
                if let Some(profiler) = apk_profiler {
                    let h = profiler.handle();
                    let done_ms = h.elapsed_ms();
                    h.update_milestones(|m| {
                        m.download_done_ms = Some(done_ms);
                    });
                    let profile = profiler
                        .finish(TransferStatus::Completed, None, transfer_stats.as_ref())
                        .await;
                    if let Some(store) = profile_store.as_ref() {
                        store.store(profile);
                    }
                }
                ka && !req.connection_close
            }
            Err(err) => {
                if let Some(profiler) = apk_profiler {
                    let profile = profiler
                        .finish(TransferStatus::Failed, Some(err.to_string()), None)
                        .await;
                    if let Some(store) = profile_store.as_ref() {
                        store.store(profile);
                    }
                }
                false
            }
        };
        let _ = tcp_w.flush().await;
        if !keep_alive {
            break;
        }

        let next_raw = match read_http_head(&mut reader).await {
            Ok(Some(h)) => h,
            _ => break,
        };
        let Some(next_parsed) = parse_http_head(next_raw, true) else {
            break;
        };
        let next_class = next_parsed.effective_request_class();
        if next_parsed.is_upgrade
            || next_parsed.is_sse
            || next_parsed.expect_continue
            || matches!(
                next_class,
                TransportClass::Terminal
                    | TransportClass::RealtimeAudio
                    | TransportClass::RealtimeMedia
                    | TransportClass::PreviewTunnel
            )
        {
            let _ = send.write_all(&[FRAME_END]).await;
            let _ = send.finish();
            if let Ok((mut raw_send, raw_recv)) = conn.open_bi().await {
                semantic_metrics.record_stream(next_class);
                meter.set_class(next_class);
                let _ = raw_send.set_priority(next_class.quic_stream_priority());
                if raw_send
                    .write_all(&[STREAM_KIND_RAW_TCP, next_class.to_wire_byte()])
                    .await
                    .is_err()
                {
                    return;
                }
                if raw_send.write_all(&next_parsed.raw).await.is_err() {
                    return;
                }
                bridge_buffered_and_quic(reader, tcp_w, raw_send, raw_recv).await;
            }
            return;
        }
        current_req = Some(next_parsed);
    }

    let _ = send.write_all(&[FRAME_END]).await;
    let _ = send.finish();
    let _ = tcp_w.shutdown().await;
}

async fn bridge_buffered_and_quic<R, W>(
    mut reader: BufReader<R>,
    mut tcp_w: W,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
) where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let buffered = reader.buffer().to_vec();
    if !buffered.is_empty() {
        if send.write_all(&buffered).await.is_err() {
            return;
        }
        reader.consume(buffered.len());
    }
    let mut tcp_r = reader.into_inner();
    let up = async {
        let res = tokio::io::copy(&mut tcp_r, &mut send).await;
        let _ = send.finish();
        res
    };
    let down = async {
        let res = tokio::io::copy(&mut recv, &mut tcp_w).await;
        let _ = tcp_w.shutdown().await;
        res
    };
    let _ = tokio::join!(up, down);
}

async fn send_client_http_request<R: AsyncRead + Unpin>(
    req: &ParsedHttpHead,
    reader: &mut BufReader<R>,
    send: &mut quinn::SendStream,
    bulk_plane: Option<&BulkPlane>,
) -> io::Result<()> {
    let header_len = u32::try_from(req.raw.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "request header too large"))?;

    if req.is_chunked {
        send.write_all(&[FRAME_INLINE_CHUNKED]).await?;
        send.write_all(&header_len.to_be_bytes()).await?;
        send.write_all(&req.raw).await?;
        while let Some(chunk) = read_next_http_chunk(reader).await? {
            write_http_chunk_as_framed_wire(send, &chunk).await?;
        }
        write_framed_chunk_wire(send, b"0\r\n\r\n").await?;
        send.write_all(&0u32.to_be_bytes()).await?;
        return Ok(());
    }

    let body_len = req.content_length.unwrap_or(0);
    let req_class = req.effective_request_class();
    let threshold =
        if req.transport_class.is_some_and(TransportClass::is_bulk) || req_class.is_bulk() {
            EXPLICIT_SEMANTIC_BULK_THRESHOLD_BYTES
        } else {
            DEFAULT_BULK_THRESHOLD_BYTES
        };
    let priority = req.effective_bulk_priority(req_class);

    if !req.no_bulk
        && body_len >= threshold
        && body_len <= MAX_BULK_OBJECT_BYTES
        && let Some(bulk) = bulk_plane
        && let Some((transfer_id, _permit)) = bulk.try_reserve_send(priority)
    {
        let spooled = write_exact_from_async_to_spool(reader, body_len, None).await?;
        send.write_all(&[FRAME_BULK_BODY]).await?;
        send.write_all(&header_len.to_be_bytes()).await?;
        send.write_all(&req.raw).await?;
        send.write_all(&transfer_id.to_be_bytes()).await?;
        send.write_all(&body_len.to_be_bytes()).await?;
        bulk.send_spooled(
            transfer_id,
            spooled,
            body_len,
            BulkTransferOptions {
                priority,
                is_file: req_class == TransportClass::BulkFile,
                profiler: None,
            },
        )
        .await
        .map_err(io::Error::other)?;
        return Ok(());
    }

    send.write_all(&[FRAME_INLINE_FIXED]).await?;
    send.write_all(&header_len.to_be_bytes()).await?;
    send.write_all(&req.raw).await?;
    send.write_all(&body_len.to_be_bytes()).await?;
    if body_len > 0 {
        copy_exact_bytes(reader, send, body_len, None, false).await?;
    }
    Ok(())
}

async fn receive_client_http_response<W: AsyncWrite + Unpin>(
    recv: &mut quinn::RecvStream,
    tcp_w: &mut W,
    bulk_plane: Option<&BulkPlane>,
    req_class: TransportClass,
    meter: &ByteMeter,
    profiler: Option<&ProfilerHandle>,
) -> io::Result<(bool, Option<TransferStats>)> {
    let mode = read_u8(recv).await?;
    match mode {
        FRAME_INLINE_FIXED => {
            let headers = read_header_bytes(recv).await?;
            let body_len = read_u64(recv).await?;
            if let Some(p) = profiler {
                let now_ms = p.elapsed_ms();
                p.update_milestones(|m| {
                    m.headers_received_ms = Some(now_ms);
                });
                p.set_expected_bytes(body_len);
                p.record_event("inline_fixed_response", None);
            }
            let parsed = parse_http_head(headers.clone(), false);
            let close = parsed.as_ref().map(|p| p.connection_close).unwrap_or(true);
            let resp_class = parsed
                .as_ref()
                .and_then(|p| p.transport_class)
                .unwrap_or(req_class);
            meter.set_class(resp_class);
            tcp_w.write_all(&headers).await?;
            if body_len > 0 {
                copy_exact_bytes(recv, tcp_w, body_len, profiler, false).await?;
            }
            Ok((!close, None))
        }
        FRAME_INLINE_CHUNKED => {
            let headers = read_header_bytes(recv).await?;
            if let Some(p) = profiler {
                let now_ms = p.elapsed_ms();
                p.update_milestones(|m| {
                    m.headers_received_ms = Some(now_ms);
                });
                p.record_event("inline_chunked_response", None);
            }
            let parsed = parse_http_head(headers.clone(), false);
            let close = parsed.as_ref().map(|p| p.connection_close).unwrap_or(true);
            let resp_class = parsed
                .as_ref()
                .and_then(|p| p.transport_class)
                .unwrap_or(req_class);
            meter.set_class(resp_class);
            tcp_w.write_all(&headers).await?;
            forward_framed_chunks_to_async(recv, tcp_w).await?;
            Ok((!close, None))
        }
        FRAME_BULK_BODY => {
            let headers = read_header_bytes(recv).await?;
            let transfer_id = read_u32(recv).await?;
            let body_len = read_u64(recv).await?;
            if let Some(p) = profiler {
                let now_ms = p.elapsed_ms();
                p.update_milestones(|m| {
                    m.headers_received_ms = Some(now_ms);
                });
                p.set_expected_bytes(body_len);
                p.record_event(
                    "bulk_body_response",
                    Some(format!("bulkTransferId={transfer_id}")),
                );
            }
            let parsed = parse_http_head(headers.clone(), false);
            let close = parsed.as_ref().map(|p| p.connection_close).unwrap_or(true);
            let resp_class = parsed
                .as_ref()
                .and_then(|p| p.transport_class)
                .unwrap_or(req_class);
            let resp_priority = parsed
                .as_ref()
                .map(|p| p.effective_bulk_priority(resp_class))
                .unwrap_or_else(|| resp_class.default_bulk_priority());
            meter.set_class(resp_class);
            let bulk = bulk_plane
                .ok_or_else(|| io::Error::other("bulk response received without bulk sidecar"))?;
            let (mut file, got_len, stats) = bulk
                .receive_spooled(
                    transfer_id,
                    body_len,
                    BulkTransferOptions {
                        priority: resp_priority,
                        is_file: resp_class == TransportClass::BulkFile,
                        profiler: profiler.cloned(),
                    },
                )
                .await
                .map_err(io::Error::other)?;
            if got_len != body_len {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("bulk response size mismatch: expected {body_len}, got {got_len}"),
                ));
            }
            tcp_w.write_all(&headers).await?;
            write_spool_to_async(&mut file, tcp_w).await?;
            Ok((!close, Some(stats)))
        }
        FRAME_INLINE_CLOSE_DELIMITED => {
            let headers = read_header_bytes(recv).await?;
            if let Some(p) = profiler {
                let now_ms = p.elapsed_ms();
                p.update_milestones(|m| {
                    m.headers_received_ms = Some(now_ms);
                });
            }
            let parsed = parse_http_head(headers.clone(), false);
            let resp_class = parsed
                .as_ref()
                .and_then(|p| p.transport_class)
                .unwrap_or(req_class);
            meter.set_class(resp_class);
            tcp_w.write_all(&headers).await?;
            let copied = tokio::io::copy(recv, tcp_w).await?;
            if let Some(p) = profiler {
                p.add_bytes(copied);
            }
            Ok((false, None))
        }
        FRAME_ERROR_CLOSE | FRAME_END => Ok((false, None)),
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown HTTP response frame mode {other}"),
        )),
    }
}

/// Handle a `STREAM_KIND_HTTP_BULK` bi-stream on the **server** side, forwarding requests
/// to local upstream `127.0.0.1:<port>` (injecting `X-T3-Quic-Bulk: 1` when bulk sidecar is
/// active so T3 skips redundant JS compression) and promoting semantic bulk responses onto
/// priority lanes of `quinn-bulk`.
pub async fn handle_server_http_bulk_stream(
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    upstream: UpstreamConnector,
    bulk_plane: Option<Arc<BulkPlane>>,
    primary_conn: Option<quinn::Connection>,
    socket: Option<Arc<AdaptiveRedundancySocket>>,
) {
    let Ok((upstream_tcp, _)) = upstream.connect().await else {
        let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
        let _ = send.finish();
        return;
    };
    let _ = upstream_tcp.set_nodelay(true);
    let (up_r, mut up_w) = upstream_tcp.into_split();
    let mut up_reader = BufReader::with_capacity(IO_CHUNK_BYTES, up_r);
    let bulk_active = bulk_plane.as_ref().is_some_and(|b| b.is_alive());
    let peer_ip = primary_conn.as_ref().map(|c| c.remote_address().ip());

    loop {
        let mode = match read_u8(&mut recv).await {
            Ok(FRAME_END) | Err(_) => break,
            Ok(m) => m,
        };

        let mut apk_profiler: Option<ActiveTransferProfiler> = None;

        let req_head = match mode {
            FRAME_INLINE_FIXED => {
                let Ok(headers) = read_header_bytes(&mut recv).await else {
                    break;
                };
                let Ok(body_len) = read_u64(&mut recv).await else {
                    break;
                };
                let Some(parsed_req) = validate_server_http_bulk_request_head(&headers) else {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                };
                let mut clean_headers = strip_internal_profile_header(&headers);
                if parsed_req.method.as_deref() == Some("GET")
                    && parsed_req
                        .path
                        .as_deref()
                        .is_some_and(is_android_apk_update_path)
                {
                    let transfer_id =
                        extract_header_from_raw_http(&clean_headers, HEADER_UPDATE_TRANSFER_ID)
                            .and_then(|raw| sanitize_transfer_id(&raw))
                            .unwrap_or_else(|| generate_transfer_id("srv"));
                    clean_headers =
                        ensure_transfer_id_header_in_raw_http(&clean_headers, &transfer_id);
                    let range_header = extract_header_from_raw_http(&clean_headers, "range");
                    let compression_hint =
                        extract_header_from_raw_http(&clean_headers, HEADER_BULK_COMPRESSION);
                    let p = ActiveTransferProfiler::start(StartProfileParams {
                        transfer_id,
                        role: TransferRole::ServerQuic,
                        transport: if bulk_active {
                            "quic-bulk".to_string()
                        } else {
                            "quic".to_string()
                        },
                        path: parsed_req.path.clone().unwrap_or_default(),
                        range_header,
                        offset_bytes: None,
                        expected_bytes: None,
                        compression_hint,
                        primary_conn: primary_conn.clone(),
                        bulk_plane: bulk_plane.clone(),
                        socket: socket.clone(),
                    });
                    let h = p.handle();
                    h.update_milestones(|m| {
                        m.stream_accepted_ms = Some(0);
                        if bulk_active {
                            m.bulk_sidecar_ready_ms = Some(0);
                        } else {
                            m.fallback_reason = Some("bulk_sidecar_unavailable".to_string());
                        }
                        m.upstream_request_start_ms = Some(h.elapsed_ms());
                    });
                    if bulk_active {
                        h.record_event("bulk_sidecar_established", None);
                    } else {
                        h.record_event(
                            "bulk_fallback_to_primary",
                            Some("bulk sidecar not active on http_bulk stream".to_string()),
                        );
                    }
                    apk_profiler = Some(p);
                }
                let out_headers = prepare_proxied_http_head(&clean_headers, peer_ip, bulk_active);
                if up_w.write_all(&out_headers).await.is_err() {
                    if let Some(profiler) = apk_profiler.take() {
                        let profile = profiler
                            .finish(
                                TransferStatus::Failed,
                                Some("upstream write failed".to_string()),
                                None,
                            )
                            .await;
                        spawn_post_server_profile(upstream.clone(), profile);
                    }
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                }
                if body_len > 0
                    && copy_exact_bytes(&mut recv, &mut up_w, body_len, None, false)
                        .await
                        .is_err()
                {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                }
                Some(parsed_req)
            }
            FRAME_INLINE_CHUNKED => {
                let Ok(headers) = read_header_bytes(&mut recv).await else {
                    break;
                };
                let Some(parsed_req) = validate_server_http_bulk_request_head(&headers) else {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                };
                let clean_headers = strip_internal_profile_header(&headers);
                let out_headers = prepare_proxied_http_head(&clean_headers, peer_ip, bulk_active);
                if up_w.write_all(&out_headers).await.is_err() {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                }
                if forward_framed_chunks_to_async(&mut recv, &mut up_w)
                    .await
                    .is_err()
                {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                }
                Some(parsed_req)
            }
            FRAME_BULK_BODY => {
                let Ok(headers) = read_header_bytes(&mut recv).await else {
                    break;
                };
                let Ok(transfer_id) = read_u32(&mut recv).await else {
                    break;
                };
                let Ok(body_len) = read_u64(&mut recv).await else {
                    break;
                };
                let Some(parsed_req) = validate_server_http_bulk_request_head(&headers) else {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                };
                let Some(bulk) = bulk_plane.as_deref() else {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                };
                let Ok((mut file, got_len, _stats)) = bulk
                    .receive_spooled(transfer_id, body_len, BulkTransferOptions::default())
                    .await
                else {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                };
                if got_len != body_len {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                }
                let clean_headers = strip_internal_profile_header(&headers);
                let out_headers = prepare_proxied_http_head(&clean_headers, peer_ip, bulk_active);
                if up_w.write_all(&out_headers).await.is_err()
                    || write_spool_to_async(&mut file, &mut up_w).await.is_err()
                {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                }
                Some(parsed_req)
            }
            _ => break,
        };

        if up_w.flush().await.is_err() {
            if let Some(profiler) = apk_profiler.take() {
                let profile = profiler
                    .finish(
                        TransferStatus::Failed,
                        Some("upstream flush failed".to_string()),
                        None,
                    )
                    .await;
                spawn_post_server_profile(upstream.clone(), profile);
            }
            let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
            break;
        }

        let req_method = req_head.as_ref().and_then(|r| r.method.as_deref());
        let req_class = req_head
            .as_ref()
            .map(ParsedHttpHead::effective_request_class)
            .unwrap_or(TransportClass::Control);
        let req_close = req_head
            .as_ref()
            .map(|r| r.connection_close)
            .unwrap_or(true);
        let _ = send.set_priority(req_class.quic_stream_priority());

        let profiler_handle = apk_profiler.as_ref().map(ActiveTransferProfiler::handle);
        let keep_alive = match forward_server_http_response(
            &mut up_reader,
            &mut send,
            req_method,
            req_class,
            bulk_plane.as_deref(),
            profiler_handle.as_ref(),
        )
        .await
        {
            Ok((ka, transfer_stats)) => {
                if let Some(profiler) = apk_profiler.take() {
                    let h = profiler.handle();
                    let done_ms = h.elapsed_ms();
                    h.update_milestones(|m| {
                        m.stream_finish_done_ms = Some(done_ms);
                    });
                    let profile = profiler
                        .finish(TransferStatus::Completed, None, transfer_stats.as_ref())
                        .await;
                    spawn_post_server_profile(upstream.clone(), profile);
                }
                ka && !req_close
            }
            Err(err) => {
                if let Some(profiler) = apk_profiler.take() {
                    let profile = profiler
                        .finish(TransferStatus::Failed, Some(err.to_string()), None)
                        .await;
                    spawn_post_server_profile(upstream.clone(), profile);
                }
                let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                false
            }
        };

        if !keep_alive {
            break;
        }
    }

    let _ = send.finish();
}

async fn forward_server_http_response<R: AsyncRead + Unpin>(
    up_reader: &mut BufReader<R>,
    send: &mut quinn::SendStream,
    req_method: Option<&str>,
    req_class: TransportClass,
    bulk_plane: Option<&BulkPlane>,
    profiler: Option<&ProfilerHandle>,
) -> io::Result<(bool, Option<TransferStats>)> {
    let resp = loop {
        let Some(raw) = read_http_head(up_reader).await? else {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "upstream closed before HTTP response",
            ));
        };
        let parsed = parse_http_head(raw, false)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid HTTP response"))?;
        if matches!(parsed.status_code, Some(100..=199)) && !parsed.is_upgrade {
            continue;
        }
        break parsed;
    };

    if let Some(p) = profiler {
        let now_ms = p.elapsed_ms();
        p.update_milestones(|m| {
            m.upstream_headers_ms = Some(now_ms);
        });
        if let Some(len) = resp.content_length {
            p.set_expected_bytes(len);
        }
    }

    let header_len = u32::try_from(resp.raw.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "response header too large"))?;

    if response_has_no_body(req_method, resp.status_code) {
        send.write_all(&[FRAME_INLINE_FIXED]).await?;
        send.write_all(&header_len.to_be_bytes()).await?;
        send.write_all(&resp.raw).await?;
        send.write_all(&0u64.to_be_bytes()).await?;
        return Ok((!resp.connection_close, None));
    }

    let explicit_bulk = resp.transport_class.is_some_and(TransportClass::is_bulk);
    let semantic_bulk = explicit_bulk || req_class.is_bulk();
    let resp_class = resp.transport_class.unwrap_or(req_class);
    let is_file = resp_class == TransportClass::BulkFile;
    let priority = resp.effective_bulk_priority(req_class);
    let threshold = if semantic_bulk {
        EXPLICIT_SEMANTIC_BULK_THRESHOLD_BYTES
    } else {
        DEFAULT_BULK_THRESHOLD_BYTES
    };

    if let Some(body_len) = resp.content_length {
        if !resp.is_sse
            && !resp.no_bulk
            && body_len >= threshold
            && body_len <= MAX_BULK_OBJECT_BYTES
            && let Some(bulk) = bulk_plane
            && let Some((transfer_id, _permit)) = bulk.try_reserve_send(priority)
        {
            let spooled = write_exact_from_async_to_spool(up_reader, body_len, profiler).await?;
            send.write_all(&[FRAME_BULK_BODY]).await?;
            send.write_all(&header_len.to_be_bytes()).await?;
            send.write_all(&resp.raw).await?;
            send.write_all(&transfer_id.to_be_bytes()).await?;
            send.write_all(&body_len.to_be_bytes()).await?;
            let stats = bulk
                .send_spooled(
                    transfer_id,
                    spooled,
                    body_len,
                    BulkTransferOptions {
                        priority,
                        is_file,
                        profiler: profiler.cloned(),
                    },
                )
                .await
                .map_err(io::Error::other)?;
            return Ok((!resp.connection_close, Some(stats)));
        }

        if let Some(p) = profiler {
            p.record_event(
                "bulk_fallback_to_primary",
                Some("serving HTTP response inline on primary QUIC stream".to_string()),
            );
        }
        send.write_all(&[FRAME_INLINE_FIXED]).await?;
        send.write_all(&header_len.to_be_bytes()).await?;
        send.write_all(&resp.raw).await?;
        send.write_all(&body_len.to_be_bytes()).await?;
        if body_len > 0 {
            copy_exact_bytes(up_reader, send, body_len, profiler, true).await?;
        }
        return Ok((!resp.connection_close, None));
    }

    if resp.is_chunked {
        if !resp.is_sse
            && !resp.no_bulk
            && let Some(bulk) = bulk_plane
            && let Some((transfer_id, _permit)) = bulk.try_reserve_send(priority)
        {
            // When T3 explicitly declares bulk-snapshot or bulk-file on a chunked response,
            // drain immediately without the 40ms heuristic probe delay.
            let mut probe = Vec::with_capacity(threshold as usize + 8192);
            let mut reached_eof = false;
            let mut timed_out = false;

            while (probe.len() as u64) < threshold {
                let next_chunk = if probe.is_empty() || explicit_bulk {
                    read_next_http_chunk(up_reader).await
                } else {
                    match tokio::time::timeout(
                        CHUNK_PROMOTE_READ_TIMEOUT,
                        read_next_http_chunk(up_reader),
                    )
                    .await
                    {
                        Ok(res) => res,
                        Err(_) => {
                            timed_out = true;
                            break;
                        }
                    }
                };
                match next_chunk? {
                    Some(chunk) => probe.extend_from_slice(&chunk),
                    None => {
                        reached_eof = true;
                        break;
                    }
                }
            }

            if reached_eof {
                let fixed_headers = rewrite_chunked_headers_to_fixed(&resp.raw, probe.len() as u64);
                let fixed_hlen = u32::try_from(fixed_headers.len()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "rewritten header too large")
                })?;
                send.write_all(&[FRAME_INLINE_FIXED]).await?;
                send.write_all(&fixed_hlen.to_be_bytes()).await?;
                send.write_all(&fixed_headers).await?;
                send.write_all(&(probe.len() as u64).to_be_bytes()).await?;
                if !probe.is_empty() {
                    send.write_all(&probe).await?;
                }
                return Ok((!resp.connection_close, None));
            }

            if !timed_out {
                let mut spooled = tempfile::spooled_tempfile(BULK_SPOOL_RAM_THRESHOLD);
                spooled.write_all(&probe)?;
                let mut total_len = probe.len() as u64;
                drop(probe);
                while let Some(chunk) = read_next_http_chunk(up_reader).await? {
                    total_len = total_len.saturating_add(chunk.len() as u64);
                    if total_len > MAX_BULK_OBJECT_BYTES {
                        return Err(io::Error::other("chunked response exceeds bulk limit"));
                    }
                    spooled.write_all(&chunk)?;
                }
                spooled.flush()?;
                spooled.seek(SeekFrom::Start(0))?;

                let fixed_headers = rewrite_chunked_headers_to_fixed(&resp.raw, total_len);
                let fixed_hlen = u32::try_from(fixed_headers.len()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "rewritten header too large")
                })?;
                send.write_all(&[FRAME_BULK_BODY]).await?;
                send.write_all(&fixed_hlen.to_be_bytes()).await?;
                send.write_all(&fixed_headers).await?;
                send.write_all(&transfer_id.to_be_bytes()).await?;
                send.write_all(&total_len.to_be_bytes()).await?;
                let stats = bulk
                    .send_spooled(
                        transfer_id,
                        spooled,
                        total_len,
                        BulkTransferOptions {
                            priority,
                            is_file,
                            profiler: profiler.cloned(),
                        },
                    )
                    .await
                    .map_err(io::Error::other)?;
                return Ok((!resp.connection_close, Some(stats)));
            }

            drop(_permit);
            send.write_all(&[FRAME_INLINE_CHUNKED]).await?;
            send.write_all(&header_len.to_be_bytes()).await?;
            send.write_all(&resp.raw).await?;
            write_http_chunk_as_framed_wire(send, &probe).await?;
            while let Some(chunk) = read_next_http_chunk(up_reader).await? {
                write_http_chunk_as_framed_wire(send, &chunk).await?;
            }
            write_framed_chunk_wire(send, b"0\r\n\r\n").await?;
            send.write_all(&0u32.to_be_bytes()).await?;
            return Ok((!resp.connection_close, None));
        }

        send.write_all(&[FRAME_INLINE_CHUNKED]).await?;
        send.write_all(&header_len.to_be_bytes()).await?;
        send.write_all(&resp.raw).await?;
        while let Some(chunk) = read_next_http_chunk(up_reader).await? {
            write_http_chunk_as_framed_wire(send, &chunk).await?;
        }
        write_framed_chunk_wire(send, b"0\r\n\r\n").await?;
        send.write_all(&0u32.to_be_bytes()).await?;
        return Ok((!resp.connection_close, None));
    }

    send.write_all(&[FRAME_INLINE_CLOSE_DELIMITED]).await?;
    send.write_all(&header_len.to_be_bytes()).await?;
    send.write_all(&resp.raw).await?;
    let copied = tokio::io::copy(up_reader, send).await?;
    if let Some(p) = profiler {
        p.add_bytes(copied);
    }
    Ok((false, None))
}

// ============================================================================
// STREAM_KIND_DIRECT_FILE (0x04): Direct-to-Disk FileBulkReceiver Download
// ============================================================================

fn build_direct_file_upstream_request_head(
    method: &str,
    path: &str,
    headers: &HashMap<String, String>,
    upstream_addr: SocketAddr,
    peer_ip: Option<IpAddr>,
    inject_quic_bulk: bool,
) -> String {
    let host_header = headers
        .iter()
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("host"))
        .map(|(_, v)| v.trim())
        .filter(|v| !v.is_empty() && !v.contains(['\r', '\n', '\0']))
        .map(str::to_owned)
        .unwrap_or_else(|| upstream_addr.to_string());
    let mut req_head =
        format!("{method} {path} HTTP/1.1\r\nHost: {host_header}\r\nConnection: close\r\n");
    for (k, v) in headers {
        let key_trimmed = k.trim();
        if key_trimmed.is_empty()
            || key_trimmed
                .bytes()
                .any(|b| b == b':' || b.is_ascii_whitespace() || b == 0)
            || v.contains(['\r', '\n', '\0'])
        {
            continue;
        }
        let lower = key_trimmed.to_ascii_lowercase();
        if lower == "host"
            || lower == "connection"
            || lower == "content-length"
            || lower.starts_with(HEADER_QUIC_SERVER_PROFILE)
            || lower == HEADER_QUIC_PROXY
            || lower == HEADER_QUIC_BULK_ACTIVE
            || lower == "x-forwarded-for"
        {
            continue;
        }
        req_head.push_str(&format!("{key_trimmed}: {v}\r\n"));
    }
    req_head.push_str("X-T3-Quic-Proxy: 1\r\n");
    if let Some(ip) = peer_ip {
        req_head.push_str(&format!("X-Forwarded-For: {ip}\r\n"));
    }
    if inject_quic_bulk {
        req_head.push_str("X-T3-Quic-Bulk: 1\r\n");
    }
    req_head.push_str("\r\n");
    req_head
}

/// Fetch a single local upstream HTTP resource into a [`SpooledTempFile`] for direct-file download.
async fn fetch_local_upstream_to_spool(
    upstream: &UpstreamConnector,
    method: &str,
    path: &str,
    headers: &HashMap<String, String>,
    peer_ip: Option<IpAddr>,
    inject_quic_bulk: bool,
    profiler: Option<&ProfilerHandle>,
) -> Result<(u16, Option<String>, SpooledTempFile, u64), String> {
    if let Some(p) = profiler {
        p.set_phase(TransferPhase::UpstreamRead);
        let now_ms = p.elapsed_ms();
        p.update_milestones(|m| {
            m.upstream_request_start_ms = Some(now_ms);
        });
    }
    let (mut tcp, upstream_addr) = upstream
        .connect()
        .await
        .map_err(|e| format!("upstream connect failed: {e}"))?;
    let _ = tcp.set_nodelay(true);

    let req_head = build_direct_file_upstream_request_head(
        method,
        path,
        headers,
        upstream_addr,
        peer_ip,
        inject_quic_bulk,
    );
    tcp.write_all(req_head.as_bytes())
        .await
        .map_err(|e| format!("upstream write failed: {e}"))?;
    tcp.flush()
        .await
        .map_err(|e| format!("upstream flush failed: {e}"))?;

    let (r, _w) = tcp.into_split();
    let mut reader = BufReader::with_capacity(IO_CHUNK_BYTES, r);
    let head_start = Instant::now();
    let raw_head = read_http_head(&mut reader)
        .await
        .map_err(|e| format!("upstream head read failed: {e}"))?
        .ok_or_else(|| "upstream closed before response".to_string())?;
    if let Some(p) = profiler {
        p.add_wait(WaitKind::UpstreamRead, head_start.elapsed());
        let now_ms = p.elapsed_ms();
        p.update_milestones(|m| {
            m.upstream_headers_ms = Some(now_ms);
        });
    }
    let parsed = parse_http_head(raw_head.clone(), false)
        .ok_or_else(|| "invalid upstream HTTP response".to_string())?;
    let status = parsed.status_code.unwrap_or(502);

    let content_type = std::str::from_utf8(&raw_head).ok().and_then(|txt| {
        txt.split("\r\n").skip(1).find_map(|line| {
            let (k, v) = line.split_once(':')?;
            if k.trim().eq_ignore_ascii_case("content-type") {
                Some(v.trim().to_string())
            } else {
                None
            }
        })
    });

    if response_has_no_body(Some(method), Some(status)) {
        let file = tempfile::spooled_tempfile(BULK_SPOOL_RAM_THRESHOLD);
        return Ok((status, content_type, file, 0));
    }

    if let Some(len) = parsed.content_length {
        if len > MAX_BULK_OBJECT_BYTES {
            return Err("upstream response exceeds bulk object limit".to_string());
        }
        if let Some(p) = profiler {
            p.set_expected_bytes(len);
        }
        let file = write_exact_from_async_to_spool(&mut reader, len, profiler)
            .await
            .map_err(|e| format!("upstream body spool failed: {e}"))?;
        return Ok((status, content_type, file, len));
    }

    let mut file = tempfile::spooled_tempfile(BULK_SPOOL_RAM_THRESHOLD);
    let mut total_len = 0u64;
    let mut first_seen = false;
    if parsed.is_chunked {
        while let Some(chunk) = {
            let r_start = Instant::now();
            let c = read_next_http_chunk(&mut reader)
                .await
                .map_err(|e| format!("upstream chunk read failed: {e}"))?;
            if let Some(p) = profiler {
                p.add_wait(WaitKind::UpstreamRead, r_start.elapsed());
            }
            c
        } {
            total_len = total_len.saturating_add(chunk.len() as u64);
            if total_len > MAX_BULK_OBJECT_BYTES {
                return Err("upstream chunked response exceeds bulk object limit".to_string());
            }
            let w_start = Instant::now();
            file.write_all(&chunk)
                .map_err(|e| format!("spool write failed: {e}"))?;
            if let Some(p) = profiler {
                p.add_wait(WaitKind::SpoolWrite, w_start.elapsed());
                p.add_upstream_bytes(chunk.len() as u64);
                if !first_seen {
                    first_seen = true;
                    let now_ms = p.elapsed_ms();
                    p.update_milestones(|m| {
                        m.first_upstream_chunk_ms = Some(now_ms);
                    });
                }
            }
        }
    } else {
        let mut buf = vec![0u8; IO_CHUNK_BYTES];
        loop {
            let r_start = Instant::now();
            let n = reader
                .read(&mut buf)
                .await
                .map_err(|e| format!("upstream read failed: {e}"))?;
            if let Some(p) = profiler {
                p.add_wait(WaitKind::UpstreamRead, r_start.elapsed());
            }
            if n == 0 {
                break;
            }
            total_len = total_len.saturating_add(n as u64);
            if total_len > MAX_BULK_OBJECT_BYTES {
                return Err("upstream close-delimited response exceeds bulk limit".to_string());
            }
            let w_start = Instant::now();
            file.write_all(&buf[..n])
                .map_err(|e| format!("spool write failed: {e}"))?;
            if let Some(p) = profiler {
                p.add_wait(WaitKind::SpoolWrite, w_start.elapsed());
                p.add_upstream_bytes(n as u64);
                if !first_seen {
                    first_seen = true;
                    let now_ms = p.elapsed_ms();
                    p.update_milestones(|m| {
                        m.first_upstream_chunk_ms = Some(now_ms);
                    });
                }
            }
        }
    }
    file.flush()
        .map_err(|e| format!("spool flush failed: {e}"))?;
    file.seek(SeekFrom::Start(0))
        .map_err(|e| format!("spool rewind failed: {e}"))?;
    if let Some(p) = profiler {
        let now_ms = p.elapsed_ms();
        p.update_milestones(|m| {
            m.upstream_done_ms = Some(now_ms);
        });
    }
    Ok((status, content_type, file, total_len))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DirectFileDownloadWireReq {
    path: String,
    #[serde(default)]
    headers: HashMap<String, String>,
    #[serde(default = "default_bg_prio")]
    priority: u8,
}

fn default_bg_prio() -> u8 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DirectFileDownloadWireResp {
    status: u16,
    content_type: Option<String>,
    body_len: u64,
    transfer_id: Option<u32>,
    error: Option<String>,
}

#[derive(Debug, Default)]
pub struct DirectDownloadProgress {
    pub bytes_downloaded: Arc<std::sync::atomic::AtomicU64>,
    pub total_bytes: std::sync::atomic::AtomicU64,
}

impl DirectDownloadProgress {
    pub fn snapshot(&self) -> DirectDownloadProgressSnapshot {
        let total_bytes = self.total_bytes.load(std::sync::atomic::Ordering::Relaxed);
        let raw_downloaded = self
            .bytes_downloaded
            .load(std::sync::atomic::Ordering::Relaxed);
        let bytes_downloaded = if total_bytes > 0 {
            raw_downloaded.min(total_bytes)
        } else {
            raw_downloaded
        };
        DirectDownloadProgressSnapshot {
            bytes_downloaded,
            total_bytes,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectDownloadProgressSnapshot {
    pub bytes_downloaded: u64,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectFileDownloadResult {
    pub status: u16,
    pub bytes_written: u64,
    pub blake3_hex: String,
    pub goodput_mbps: f64,
    pub dest_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transfer_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile: Option<TransferProfile>,
}

/// Optional progress tracking and profiling hooks for [`client_download_file_to_path`].
#[derive(Default)]
pub struct DirectFileDownloadOptions {
    pub progress: Option<Arc<DirectDownloadProgress>>,
    pub socket: Option<Arc<AdaptiveRedundancySocket>>,
    pub profile_store: Option<Arc<TransferProfileStore>>,
}

/// Server handler for `STREAM_KIND_DIRECT_FILE (0x04)`: serves direct-to-disk downloads
/// over `quinn-bulk`.
pub async fn handle_server_direct_file_stream(
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    upstream: UpstreamConnector,
    bulk_plane: Option<Arc<BulkPlane>>,
    primary_conn: Option<quinn::Connection>,
    socket: Option<Arc<AdaptiveRedundancySocket>>,
) {
    let Ok(mode) = read_u8(&mut recv).await else {
        let _ = send.finish();
        return;
    };
    let Some(bulk) = bulk_plane.filter(|b| b.is_alive()) else {
        let _ = send.finish();
        return;
    };

    if mode != DIRECT_FILE_MODE_DOWNLOAD {
        let _ = send.finish();
        return;
    }

    let Ok(mut req) = read_json_frame::<DirectFileDownloadWireReq>(&mut recv).await else {
        let _ = send.finish();
        return;
    };
    if !req.path.starts_with('/')
        || req
            .path
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b == b'\r' || b == b'\n' || b == 0)
    {
        let _ = write_json_frame(
            &mut send,
            &DirectFileDownloadWireResp {
                status: 400,
                content_type: None,
                body_len: 0,
                transfer_id: None,
                error: Some("invalid request path".to_string()),
            },
        )
        .await;
        let _ = send.finish();
        return;
    }
    if is_server_profile_upload_path(&req.path) {
        let _ = write_json_frame(
            &mut send,
            &DirectFileDownloadWireResp {
                status: 403,
                content_type: None,
                body_len: 0,
                transfer_id: None,
                error: Some("forbidden internal path".to_string()),
            },
        )
        .await;
        let _ = send.finish();
        return;
    }
    let peer_ip = primary_conn.as_ref().map(|c| c.remote_address().ip());
    let priority = BulkPriority(req.priority.min(2));
    let is_apk = is_android_apk_update_path(&req.path);
    let apk_profiler = if is_apk {
        let transfer_id = extract_transfer_id_from_map(&req.headers)
            .unwrap_or_else(|| generate_transfer_id("srv"));
        if extract_transfer_id_from_map(&req.headers).is_none() {
            req.headers
                .insert("X-T3-Update-Transfer-Id".to_string(), transfer_id.clone());
        }
        let range_header = req
            .headers
            .iter()
            .find(|(k, _)| k.trim().eq_ignore_ascii_case("range"))
            .map(|(_, v)| v.trim().to_string());
        let compression_hint = req
            .headers
            .iter()
            .find(|(k, _)| k.trim().eq_ignore_ascii_case(HEADER_BULK_COMPRESSION))
            .map(|(_, v)| v.trim().to_string());
        let p = ActiveTransferProfiler::start(StartProfileParams {
            transfer_id,
            role: TransferRole::ServerQuic,
            transport: "quic-bulk".to_string(),
            path: req.path.clone(),
            range_header,
            offset_bytes: None,
            expected_bytes: None,
            compression_hint,
            primary_conn,
            bulk_plane: Some(Arc::clone(&bulk)),
            socket,
        });
        let h = p.handle();
        h.update_milestones(|m| {
            m.stream_accepted_ms = Some(0);
            m.bulk_sidecar_ready_ms = Some(0);
        });
        h.record_event("bulk_sidecar_established", None);
        Some(p)
    } else {
        None
    };
    let profiler_handle = apk_profiler.as_ref().map(ActiveTransferProfiler::handle);

    match fetch_local_upstream_to_spool(
        &upstream,
        "GET",
        &req.path,
        &req.headers,
        peer_ip,
        true,
        profiler_handle.as_ref(),
    )
    .await
    {
        Ok((status, content_type, file, len)) if (200..300).contains(&status) => {
            if let Some(ref h) = profiler_handle {
                h.set_phase(TransferPhase::LaneWait);
            }
            let Ok((transfer_id, _permit)) = bulk.acquire_send(priority).await else {
                if let Some(profiler) = apk_profiler {
                    let profile = profiler
                        .finish(
                            TransferStatus::Failed,
                            Some("bulk acquire_send failed".to_string()),
                            None,
                        )
                        .await;
                    spawn_post_server_profile(upstream, profile);
                }
                let _ = send.finish();
                return;
            };
            let _ = write_json_frame(
                &mut send,
                &DirectFileDownloadWireResp {
                    status,
                    content_type,
                    body_len: len,
                    transfer_id: Some(transfer_id),
                    error: None,
                },
            )
            .await;
            let _ = send.finish();
            let send_res = bulk
                .send_spooled(
                    transfer_id,
                    file,
                    len,
                    BulkTransferOptions {
                        priority,
                        is_file: true,
                        profiler: profiler_handle.clone(),
                    },
                )
                .await;
            if let Some(profiler) = apk_profiler {
                let h = profiler.handle();
                let done_ms = h.elapsed_ms();
                h.update_milestones(|m| {
                    m.stream_finish_done_ms = Some(done_ms);
                });
                let profile = match send_res {
                    Ok(stats) => {
                        profiler
                            .finish(TransferStatus::Completed, None, Some(&stats))
                            .await
                    }
                    Err(err) => {
                        h.record_event("stream_error", Some(err.clone()));
                        profiler
                            .finish(TransferStatus::Failed, Some(err), None)
                            .await
                    }
                };
                spawn_post_server_profile(upstream, profile);
            }
        }
        Ok((status, content_type, _, _)) => {
            let err_msg = format!("upstream returned HTTP {status}");
            let _ = write_json_frame(
                &mut send,
                &DirectFileDownloadWireResp {
                    status,
                    content_type,
                    body_len: 0,
                    transfer_id: None,
                    error: Some(err_msg.clone()),
                },
            )
            .await;
            let _ = send.finish();
            if let Some(profiler) = apk_profiler {
                let profile = profiler
                    .finish(TransferStatus::Failed, Some(err_msg), None)
                    .await;
                spawn_post_server_profile(upstream, profile);
            }
        }
        Err(err) => {
            let _ = write_json_frame(
                &mut send,
                &DirectFileDownloadWireResp {
                    status: 502,
                    content_type: None,
                    body_len: 0,
                    transfer_id: None,
                    error: Some(err.clone()),
                },
            )
            .await;
            let _ = send.finish();
            if let Some(profiler) = apk_profiler {
                let profile = profiler
                    .finish(TransferStatus::Failed, Some(err), None)
                    .await;
                spawn_post_server_profile(upstream, profile);
            }
        }
    }
}

/// Client direct-to-disk download over `quinn_bulk::FileBulkReceiver` with optional live progress
/// and high-resolution transfer profiling for Android APK updates.
pub async fn client_download_file_to_path(
    conn: &quinn::Connection,
    bulk: &Arc<BulkPlane>,
    path: String,
    mut headers: HashMap<String, String>,
    dest_path: &Path,
    priority: BulkPriority,
    opts: DirectFileDownloadOptions,
) -> Result<DirectFileDownloadResult, String> {
    let DirectFileDownloadOptions {
        progress,
        socket,
        profile_store,
    } = opts;
    let explicit_transfer_id = extract_transfer_id_from_map(&headers);
    let should_profile = is_android_apk_update_path(&path) || explicit_transfer_id.is_some();
    let correlation_id = if should_profile {
        let tid = explicit_transfer_id.unwrap_or_else(|| generate_transfer_id("cli"));
        if extract_transfer_id_from_map(&headers).is_none() {
            headers.insert("X-T3-Update-Transfer-Id".to_string(), tid.clone());
        }
        Some(tid)
    } else {
        None
    };

    let profiler = correlation_id.as_ref().map(|tid| {
        let range_header = headers
            .iter()
            .find(|(k, _)| k.trim().eq_ignore_ascii_case("range"))
            .map(|(_, v)| v.trim().to_string());
        let compression_hint = headers
            .iter()
            .find(|(k, _)| k.trim().eq_ignore_ascii_case(HEADER_BULK_COMPRESSION))
            .map(|(_, v)| v.trim().to_string());
        ActiveTransferProfiler::start(StartProfileParams {
            transfer_id: tid.clone(),
            role: TransferRole::Client,
            transport: "quic-bulk".to_string(),
            path: path.clone(),
            range_header,
            offset_bytes: None,
            expected_bytes: None,
            compression_hint,
            primary_conn: Some(conn.clone()),
            bulk_plane: Some(Arc::clone(bulk)),
            socket,
        })
    });
    let profiler_handle = profiler.as_ref().map(ActiveTransferProfiler::handle);

    let outcome: Result<(u16, TransferStats, [u8; 32]), String> = async {
        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|e| format!("open direct file stream failed: {e}"))?;
        let _ = send.set_priority(TransportClass::BulkFile.quic_stream_priority());
        send.write_all(&[STREAM_KIND_DIRECT_FILE, DIRECT_FILE_MODE_DOWNLOAD])
            .await
            .map_err(|e| format!("write direct file header failed: {e}"))?;
        write_json_frame(
            &mut send,
            &DirectFileDownloadWireReq {
                path,
                headers,
                priority: priority.0,
            },
        )
        .await
        .map_err(|e| format!("write direct file req failed: {e}"))?;
        send.finish()
            .map_err(|e| format!("finish direct file req failed: {e}"))?;

        if let Some(ref h) = profiler_handle {
            let now_ms = h.elapsed_ms();
            h.update_milestones(|m| {
                m.request_sent_ms = Some(now_ms);
            });
        }

        let meta = read_json_frame::<DirectFileDownloadWireResp>(&mut recv)
            .await
            .map_err(|e| format!("read direct file meta failed: {e}"))?;
        if let Some(ref h) = profiler_handle {
            let now_ms = h.elapsed_ms();
            h.update_milestones(|m| {
                m.headers_received_ms = Some(now_ms);
            });
            if meta.body_len > 0 {
                h.set_expected_bytes(meta.body_len);
            }
        }
        let Some(transfer_id) = meta.transfer_id else {
            return Err(meta
                .error
                .unwrap_or_else(|| format!("download failed with HTTP {}", meta.status)));
        };
        if let Some(p) = progress.as_ref() {
            p.total_bytes
                .store(meta.body_len, std::sync::atomic::Ordering::Relaxed);
        }

        let (stats, blake3_hash) = bulk
            .receive_file_path(
                transfer_id,
                dest_path,
                priority,
                progress.as_ref().map(|p| Arc::clone(&p.bytes_downloaded)),
                profiler_handle.clone(),
            )
            .await?;
        if let Some(p) = progress.as_ref() {
            p.bytes_downloaded.store(
                stats.bytes_transferred,
                std::sync::atomic::Ordering::Relaxed,
            );
            if meta.body_len == 0 {
                p.total_bytes.store(
                    stats.bytes_transferred,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
        }
        Ok((meta.status, stats, blake3_hash))
    }
    .await;

    match outcome {
        Ok((status, stats, blake3_hash)) => {
            let finished_profile = if let Some(p) = profiler {
                let h = p.handle();
                let done_ms = h.elapsed_ms();
                h.update_milestones(|m| {
                    m.download_done_ms = Some(done_ms);
                });
                let finalized = p
                    .finish(TransferStatus::Completed, None, Some(&stats))
                    .await;
                if let Some(store) = profile_store.as_ref() {
                    store.store(finalized.clone());
                }
                Some(finalized)
            } else {
                None
            };
            Ok(DirectFileDownloadResult {
                status,
                bytes_written: stats.bytes_transferred,
                blake3_hex: hex_32(&blake3_hash),
                goodput_mbps: stats.goodput_bps / 1_000_000.0,
                dest_path: dest_path.display().to_string(),
                transfer_id: correlation_id,
                profile: finished_profile,
            })
        }
        Err(err) => {
            if let Some(p) = profiler {
                let h = p.handle();
                h.record_event("stream_error", Some(err.clone()));
                let finalized = p
                    .finish(TransferStatus::Failed, Some(err.clone()), None)
                    .await;
                if let Some(store) = profile_store.as_ref() {
                    store.store(finalized);
                }
            }
            Err(err)
        }
    }
}

// ============================================================================
// STREAM_KIND_RPC_STREAM (0x07): Logical multi-stream QUIC NDJSON RPC
// ============================================================================

pub(crate) const HEADER_QUIC_PROXY_MARKER: &str = "x-t3-quic-proxy";
pub(crate) const HEADER_QUIC_SERVER_PROFILE_PREFIX: &str = "x-t3-quic-server-profile";
const BLOCKED_SERVER_PROFILE_PATH: &str = "/api/mobile/android/update-profile/server";

fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub(crate) fn is_blocked_internal_proxy_path(path: &str) -> bool {
    let truncated = path.split(['?', '#', ';']).next().unwrap_or(path);
    let bytes = truncated.as_bytes();
    let mut normalized = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (
                decode_hex_nibble(bytes[i + 1]),
                decode_hex_nibble(bytes[i + 2]),
            )
            && ((hi << 4) | lo).is_ascii()
        {
            i += 3;
            (hi << 4) | lo
        } else {
            let raw = bytes[i];
            i += 1;
            raw
        };
        let lower = b.to_ascii_lowercase();
        if lower == b'/' && normalized.last() == Some(&b'/') {
            continue;
        }
        normalized.push(lower);
    }
    while normalized.last() == Some(&b'/') {
        normalized.pop();
    }
    normalized == BLOCKED_SERVER_PROFILE_PATH.as_bytes()
}

pub(crate) fn is_stripped_internal_proxy_header(lower_name: &str) -> bool {
    lower_name == HEADER_QUIC_PROXY_MARKER
        || lower_name == "x-forwarded-for"
        || lower_name.starts_with(HEADER_QUIC_SERVER_PROFILE_PREFIX)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcStreamWireMeta {
    pub path: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcStreamResponseHead {
    pub status: u16,
    #[serde(default)]
    pub headers: HashMap<String, String>,
}

pub(crate) fn sanitize_http_header_value(raw: &str) -> String {
    raw.chars()
        .filter(|c| *c != '\r' && *c != '\n' && *c != '\0')
        .collect()
}

pub(crate) fn parse_http_response_headers(raw_head: &[u8]) -> HashMap<String, String> {
    let mut headers = HashMap::new();
    let Ok(text) = std::str::from_utf8(raw_head) else {
        return headers;
    };
    let mut lines = text.split("\r\n");
    let _ = lines.next();
    for line in lines {
        if line.is_empty() {
            break;
        }
        let Some((name, val)) = line.split_once(':') else {
            continue;
        };
        let key = name.trim().to_ascii_lowercase();
        if !key.is_empty() {
            headers.insert(key, val.trim().to_string());
        }
    }
    headers
}

/// Write a `STREAM_KIND_RPC_STREAM (0x07)` request onto a fresh QUIC bidirectional stream
/// and half-close the send half. Returns total bytes written onto the QUIC stream.
pub async fn client_write_rpc_stream_req(
    send: &mut quinn::SendStream,
    lane: RpcLane,
    path: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
) -> Result<u64, String> {
    let meta = RpcStreamWireMeta {
        path: path.to_string(),
        headers: headers.clone(),
    };
    let meta_bytes =
        serde_json::to_vec(&meta).map_err(|e| format!("serialize RPC stream metadata: {e}"))?;
    if meta_bytes.is_empty() || meta_bytes.len() > MAX_RPC_META_BYTES {
        return Err("RPC stream metadata exceeds 64 KiB limit".to_string());
    }
    if body.len() > MAX_RPC_BODY_BYTES {
        return Err("RPC stream request body exceeds 16 MiB limit".to_string());
    }
    let _ = send.set_priority(lane.quic_stream_priority());
    send.write_all(&[STREAM_KIND_RPC_STREAM, lane.to_wire_byte()])
        .await
        .map_err(|e| format!("write RPC stream header: {e}"))?;
    send.write_all(&(meta_bytes.len() as u32).to_be_bytes())
        .await
        .map_err(|e| format!("write RPC stream meta len: {e}"))?;
    send.write_all(&meta_bytes)
        .await
        .map_err(|e| format!("write RPC stream meta: {e}"))?;
    send.write_all(&(body.len() as u32).to_be_bytes())
        .await
        .map_err(|e| format!("write RPC stream body len: {e}"))?;
    if !body.is_empty() {
        send.write_all(body)
            .await
            .map_err(|e| format!("write RPC stream body: {e}"))?;
    }
    send.finish()
        .map_err(|e| format!("finish RPC stream send: {e}"))?;
    Ok(2 + 4 + meta_bytes.len() as u64 + 4 + body.len() as u64)
}

/// Read the HTTP response status + headers header from a `STREAM_KIND_RPC_STREAM` receive stream.
pub async fn client_read_rpc_stream_head(
    recv: &mut quinn::RecvStream,
) -> io::Result<(RpcStreamResponseHead, u64)> {
    let mut status_buf = [0u8; 2];
    recv.read_exact(&mut status_buf)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
    let status = u16::from_be_bytes(status_buf);
    let headers_len = read_u32(recv).await? as usize;
    if headers_len > MAX_RPC_META_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "RPC response headers exceed limit",
        ));
    }
    let headers = if headers_len == 0 {
        HashMap::new()
    } else {
        let mut buf = vec![0u8; headers_len];
        recv.read_exact(&mut buf)
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
        serde_json::from_slice(&buf).map_err(io::Error::other)?
    };
    Ok((
        RpcStreamResponseHead { status, headers },
        2 + 4 + headers_len as u64,
    ))
}

/// Read one length-prefixed decoded body chunk from a `STREAM_KIND_RPC_STREAM` receive stream.
/// Returns `Ok(None)` on the `0u32` EOF sentinel.
pub async fn client_read_rpc_stream_chunk(
    recv: &mut quinn::RecvStream,
) -> io::Result<Option<Vec<u8>>> {
    let len = read_u32(recv).await? as usize;
    if len == 0 {
        return Ok(None);
    }
    if len > MAX_RPC_BODY_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "RPC response chunk exceeds limit",
        ));
    }
    let mut buf = vec![0u8; len];
    recv.read_exact(&mut buf)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
    Ok(Some(buf))
}

async fn write_rpc_chunk_if_alive(send: &mut quinn::SendStream, data: &[u8]) -> io::Result<()> {
    if data.is_empty() {
        return Ok(());
    }
    let len = u32::try_from(data.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "RPC chunk too large"))?;
    send.write_all(&len.to_be_bytes()).await?;
    send.write_all(data).await?;
    Ok(())
}

const RECV_FIN_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Wait briefly for the peer's half-close FIN before dropping `recv` so Quinn does not emit a
/// `STOP_SENDING` frame that makes browser WebTransport `writer.close()` reject on fast replies.
pub(crate) async fn drain_recv_fin(recv: &mut quinn::RecvStream) {
    let _ = tokio::time::timeout(RECV_FIN_DRAIN_TIMEOUT, async {
        let mut scratch = [0u8; 64];
        while matches!(recv.read(&mut scratch).await, Ok(Some(_))) {}
    })
    .await;
}

/// Server-side handler for `STREAM_KIND_RPC_STREAM (0x07)`.
///
/// Opens one loopback HTTP/1.1 POST to Node's `/api/rpc/quic` endpoint per QUIC bidi stream,
/// forwards decoded response body chunks immediately (handling `Transfer-Encoding: chunked`,
/// fixed `Content-Length`, and close-delimited responses), and drops the loopback TCP socket the
/// instant the client cancels/resets the QUIC stream so Effect interrupts only that RPC fiber.
pub async fn handle_server_rpc_stream(
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    upstream_connector: UpstreamConnector,
    peer_ip: std::net::IpAddr,
) {
    let Ok(lane_byte) = read_u8(&mut recv).await else {
        let _ = send.finish();
        return;
    };
    let lane = RpcLane::from_wire_byte(lane_byte);
    let _ = send.set_priority(lane.quic_stream_priority());

    let Ok(meta_len) = read_u32(&mut recv).await else {
        let _ = send.finish();
        return;
    };
    let meta_len = meta_len as usize;
    if meta_len == 0 || meta_len > MAX_RPC_META_BYTES {
        let _ = send.reset(1u32.into());
        return;
    }
    let mut meta_buf = vec![0u8; meta_len];
    if recv.read_exact(&mut meta_buf).await.is_err() {
        let _ = send.finish();
        return;
    }
    let Ok(meta) = serde_json::from_slice::<RpcStreamWireMeta>(&meta_buf) else {
        let _ = send.reset(1u32.into());
        return;
    };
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
    if body_len > MAX_RPC_BODY_BYTES {
        let _ = send.reset(1u32.into());
        return;
    }
    let mut body = vec![0u8; body_len];
    if body_len > 0 && recv.read_exact(&mut body).await.is_err() {
        let _ = send.finish();
        return;
    }

    // Connect to Node's loopback HTTP server, aborting immediately if client resets the stream.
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
    let mut has_content_type = false;
    let mut head = format!("POST {clean_path} HTTP/1.1\r\n");
    for (k, v) in &meta.headers {
        let key_clean = sanitize_http_header_value(k);
        let key_trimmed = key_clean.trim();
        if key_trimmed.is_empty()
            || key_trimmed
                .bytes()
                .any(|b| b == b':' || b.is_ascii_whitespace())
        {
            continue;
        }
        let lower = key_trimmed.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "content-length"
                | "transfer-encoding"
                | "connection"
                | "accept-encoding"
                | "keep-alive"
                | "upgrade"
        ) || lower == HEADER_RPC_LANE
            || is_stripped_internal_proxy_header(&lower)
        {
            continue;
        }
        if lower == "host" {
            has_host = true;
        } else if lower == "content-type" {
            has_content_type = true;
        }
        let val_clean = sanitize_http_header_value(v);
        head.push_str(&format!("{key_trimmed}: {val_clean}\r\n"));
    }
    if !has_host {
        head.push_str(&format!("Host: {upstream_addr}\r\n"));
    }
    if !has_content_type {
        head.push_str("Content-Type: application/ndjson\r\n");
    }
    head.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\nAccept-Encoding: identity\r\n{}: {}\r\nX-T3-Quic-Proxy: 1\r\nX-Forwarded-For: {peer_ip}\r\n\r\n",
        body.len(),
        HEADER_RPC_LANE,
        lane.as_str()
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

    if send.write_all(&status.to_be_bytes()).await.is_err()
        || send
            .write_all(&(resp_headers_bytes.len() as u32).to_be_bytes())
            .await
            .is_err()
        || send.write_all(&resp_headers_bytes).await.is_err()
    {
        return;
    }

    forward_http_response_body_chunks(&mut send, &mut reader, &parsed_resp, "POST").await;
    drain_recv_fin(&mut recv).await;
}

pub(crate) async fn forward_http_response_body_chunks(
    send: &mut quinn::SendStream,
    reader: &mut BufReader<TcpStream>,
    parsed_resp: &ParsedHttpHead,
    req_method: &str,
) {
    let status = parsed_resp.status_code.unwrap_or(502);
    if !response_has_no_body(Some(req_method), Some(status)) {
        if parsed_resp.is_chunked {
            loop {
                let next_chunk = tokio::select! {
                    biased;
                    _ = send.stopped() => return,
                    res = read_next_http_chunk(reader) => res,
                };
                match next_chunk {
                    Ok(Some(data)) => {
                        if write_rpc_chunk_if_alive(send, &data).await.is_err() {
                            return;
                        }
                    }
                    Ok(None) => break,
                    Err(_) => {
                        let _ = send.reset(2u32.into());
                        return;
                    }
                }
            }
        } else if let Some(mut remaining) = parsed_resp.content_length {
            let mut buf = vec![0u8; IO_CHUNK_BYTES];
            while remaining > 0 {
                let to_read = (remaining as usize).min(buf.len());
                let read_res = tokio::select! {
                    biased;
                    _ = send.stopped() => return,
                    res = reader.read(&mut buf[..to_read]) => res,
                };
                match read_res {
                    Ok(0) => break,
                    Ok(n) => {
                        remaining -= n as u64;
                        if write_rpc_chunk_if_alive(send, &buf[..n]).await.is_err() {
                            return;
                        }
                    }
                    Err(_) => {
                        let _ = send.reset(2u32.into());
                        return;
                    }
                }
            }
        } else {
            let mut buf = vec![0u8; IO_CHUNK_BYTES];
            loop {
                let read_res = tokio::select! {
                    biased;
                    _ = send.stopped() => return,
                    res = reader.read(&mut buf) => res,
                };
                match read_res {
                    Ok(0) => break,
                    Ok(n) => {
                        if write_rpc_chunk_if_alive(send, &buf[..n]).await.is_err() {
                            return;
                        }
                    }
                    Err(_) => {
                        let _ = send.reset(2u32.into());
                        return;
                    }
                }
            }
        }
    }

    let _ = send.write_all(&0u32.to_be_bytes()).await;
    let _ = send.finish();
}

fn hex_32(bytes: &[u8; 32]) -> String {
    let mut out = String::with_capacity(64);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_chunked_headers_cleanly_to_fixed_content_length() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nContent-Encoding: zstd\r\n\r\n";
        let out = rewrite_chunked_headers_to_fixed(raw, 524_288);
        let text = String::from_utf8(out).unwrap();
        assert!(text.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(!text.to_ascii_lowercase().contains("transfer-encoding"));
        assert!(text.contains("Content-Encoding: zstd\r\n"));
        assert!(text.ends_with("Content-Length: 524288\r\n\r\n"));
    }

    #[test]
    fn parses_semantic_headers_and_injects_quic_bulk_flag() {
        let req = b"GET /api/orchestration/shell HTTP/1.1\r\nHost: 127.0.0.1\r\nX-T3-Transport-Class: bulk-snapshot\r\nX-T3-Bulk-Priority: 0\r\n\r\n";
        let parsed = parse_http_head(req.to_vec(), true).unwrap();
        assert_eq!(
            parsed.effective_request_class(),
            TransportClass::BulkSnapshot
        );
        assert_eq!(
            parsed.effective_bulk_priority(TransportClass::BulkSnapshot),
            BulkPriority::CRITICAL
        );

        let injected = String::from_utf8(inject_quic_bulk_request_header(req)).unwrap();
        assert!(injected.contains("X-T3-Quic-Proxy: 1\r\n"));
        assert!(injected.contains("X-T3-Quic-Bulk: 1\r\n\r\n"));
    }

    #[test]
    fn prepare_proxied_http_head_strips_internal_headers_and_injects_proxy_markers() {
        let req = b"GET /api/mobile/android/update-profiles HTTP/1.1\r\n\
            Host: 127.0.0.1\r\n\
            X-T3-Quic-Server-Profile: 1\r\n\
            X-T3-Quic-Server-Profile-Token: forged\r\n\
            X-T3-Quic-Proxy: 0\r\n\
            X-T3-Quic-Bulk: 1\r\n\
            X-Forwarded-For: 127.0.0.1\r\n\
            Authorization: Bearer tok\r\n\r\n";
        let peer_ip: IpAddr = "100.64.0.9".parse().unwrap();

        let prepared = String::from_utf8(prepare_proxied_http_head(req, Some(peer_ip), false))
            .unwrap();
        let lower = prepared.to_ascii_lowercase();
        assert!(!lower.contains("x-t3-quic-server-profile"));
        assert!(!lower.contains("x-t3-quic-bulk"));
        assert!(!lower.contains("x-forwarded-for: 127.0.0.1"));
        assert!(prepared.contains("Authorization: Bearer tok\r\n"));
        assert!(prepared.contains("X-T3-Quic-Proxy: 1\r\n"));
        assert!(prepared.contains("X-Forwarded-For: 100.64.0.9\r\n"));

        let prepared_bulk =
            String::from_utf8(prepare_proxied_http_head(req, Some(peer_ip), true)).unwrap();
        assert!(prepared_bulk.contains("X-T3-Quic-Proxy: 1\r\n"));
        assert!(prepared_bulk.contains("X-Forwarded-For: 100.64.0.9\r\n"));
        assert!(prepared_bulk.contains("X-T3-Quic-Bulk: 1\r\n\r\n"));
    }

    #[test]
    fn direct_file_request_head_rejects_smuggled_header_keys_and_appends_trusted_markers_last() {
        let mut headers = HashMap::new();
        headers.insert("x-forwarded-for: foo".to_string(), "bar".to_string());
        headers.insert("X-Forwarded-For".to_string(), "127.0.0.1".to_string());
        headers.insert("Bad Key".to_string(), "val".to_string());
        headers.insert("Null\0Key".to_string(), "val".to_string());
        headers.insert("NullVal".to_string(), "a\0b".to_string());
        headers.insert("   ".to_string(), "empty".to_string());
        headers.insert("X-T3-Quic-Server-Profile-Token".to_string(), "forged".to_string());
        headers.insert("X-Custom".to_string(), "ok".to_string());

        let head = build_direct_file_upstream_request_head(
            "GET",
            "/api/mobile/android/apk",
            &headers,
            "127.0.0.1:3773".parse().unwrap(),
            Some("100.64.0.9".parse().unwrap()),
            true,
        );
        let lower = head.to_ascii_lowercase();
        assert_eq!(lower.matches("x-forwarded-for:").count(), 1);
        assert!(head.contains("X-Forwarded-For: 100.64.0.9\r\n"));
        assert!(!lower.contains("foo"));
        assert!(!lower.contains("bad key"));
        assert!(!lower.contains("nullval"));
        assert!(!lower.contains("x-t3-quic-server-profile"));
        let custom_pos = head.find("X-Custom: ok\r\n").expect("custom header kept");
        let proxy_pos = head
            .find("X-T3-Quic-Proxy: 1\r\n")
            .expect("trusted proxy header present");
        let xff_pos = head
            .find("X-Forwarded-For: 100.64.0.9\r\n")
            .expect("trusted XFF header present");
        assert!(
            custom_pos < proxy_pos && proxy_pos < xff_pos,
            "trusted proxy headers must be emitted after client headers: {head:?}"
        );
    }

    #[test]
    fn validate_server_http_bulk_request_head_rejects_malformed_and_trailing_bytes() {
        // Valid HTTP/1.1 head succeeds.
        assert!(
            validate_server_http_bulk_request_head(
                b"GET /api/mobile/android/apk HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"
            )
            .is_some()
        );
        // LF-only header frame without CRLF boundary is rejected.
        assert!(
            validate_server_http_bulk_request_head(
                b"GET /api/mobile/android/apk HTTP/1.1\nHost: 127.0.0.1\n\n"
            )
            .is_none()
        );
        // Smuggled trailing bytes after `\r\n\r\n` are rejected.
        assert!(
            validate_server_http_bulk_request_head(
                b"GET /ok HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\nPOST /api/mobile/android/update-profile/server HTTP/1.1\r\n\r\n"
            )
            .is_none()
        );
        // Bare LF inside headers before `\r\n\r\n` is rejected.
        assert!(
            validate_server_http_bulk_request_head(
                b"GET /ok HTTP/1.1\r\nHost: 127.0.0.1\nX-T3-Quic-Server-Profile: 1\r\n\r\n"
            )
            .is_none()
        );
        // Malformed request line is rejected.
        assert!(validate_server_http_bulk_request_head(b"NOT_HTTP\r\n\r\n").is_none());
        // Normalized blocked internal paths are rejected.
        assert!(
            validate_server_http_bulk_request_head(
                b"POST //API/mobile/android/update-profile/%73erver;x=1 HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"
            )
            .is_none()
        );
    }

    #[test]
    fn parses_upgrade_and_sse_flags() {
        let ws = b"GET /api/terminals/ws?threadId=1 HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n";
        let parsed = parse_http_head(ws.to_vec(), true).unwrap();
        assert!(parsed.is_upgrade);
        assert_eq!(parsed.effective_request_class(), TransportClass::Terminal);

        let sse = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\n\r\n";
        let parsed_sse = parse_http_head(sse.to_vec(), false).unwrap();
        assert!(parsed_sse.is_sse);
        assert!(parsed_sse.is_chunked);
    }

    #[test]
    fn blocked_internal_proxy_path_normalizes_variants() {
        for blocked in [
            "/api/mobile/android/update-profile/server",
            "/api/mobile/android/update-profile/server/",
            "/api/mobile/android/update-profile/server?foo=1",
            "//api/mobile/android/update-profile/server",
            "/api///mobile//android/update-profile//server///",
            "/API/mobile/android/update-profile/server",
            "/api/mobile/android/update-profile/%73erver",
            "/api/mobile/android/update-profile/%53erver",
            "/api/mobile/android/update-profile%2f%2fserver/",
            "/api/mobile/android/update-profile/server;x=1",
            "/api/mobile/android/update-profile/server#frag",
        ] {
            assert!(
                is_blocked_internal_proxy_path(blocked),
                "expected path to be blocked: {blocked}"
            );
        }

        for allowed in [
            "/api/mobile/android/update-profiles",
            "/api/mobile/android/update-profile/server/extra",
            "/api/rpc/quic",
            "/api/mobile/android/update-profile/%zzserver",
        ] {
            assert!(
                !is_blocked_internal_proxy_path(allowed),
                "expected path to be allowed: {allowed}"
            );
        }
    }

    async fn make_loopback_quic_pair(
        tag: &str,
    ) -> (
        quinn::Endpoint,
        quinn::Endpoint,
        quinn::Connection,
        quinn::Connection,
        std::path::PathBuf,
    ) {
        let cert_dir = std::env::temp_dir().join(format!(
            "t3-http-proxy-test-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let identity = crate::tls::load_or_create_server_identity(&cert_dir).unwrap();
        let wt_certs = crate::tls::WebTransportCertManager::load_or_create(
            &cert_dir,
            crate::transport::default_crypto_provider(),
        )
        .unwrap();
        let fp = crate::tls::decode_fingerprint_hex(&identity.fingerprint_sha256).unwrap();
        let server_cfg = crate::transport::build_interactive_server_config(
            &identity,
            wt_certs,
            crate::transport::DEFAULT_ALPN,
        )
        .unwrap();
        let client_tls =
            crate::transport::build_interactive_client_tls(fp, crate::transport::DEFAULT_ALPN)
                .unwrap();
        let client_cfg = crate::transport::build_interactive_client_config(client_tls).unwrap();

        let server_ep =
            quinn::Endpoint::server(server_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let server_addr = server_ep.local_addr().unwrap();
        let mut client_ep = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client_ep.set_default_client_config(client_cfg);

        let accept_task = tokio::spawn({
            let ep = server_ep.clone();
            async move { ep.accept().await.unwrap().await.unwrap() }
        });
        let client_conn = client_ep
            .connect(server_addr, "t3-quic.local")
            .unwrap()
            .await
            .unwrap();
        let server_conn = accept_task.await.unwrap();
        (server_ep, client_ep, server_conn, client_conn, cert_dir)
    }

    #[tokio::test]
    async fn rpc_stream_guards_blocked_paths_strips_internal_headers_and_injects_proxy_markers() {
        use std::net::{IpAddr, Ipv4Addr};
        use tokio::net::TcpListener;
        use tokio::sync::{Mutex, watch};

        let (server_ep, client_ep, server_conn, client_conn, cert_dir) =
            make_loopback_quic_pair("rpc-guards").await;

        let captured_heads: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let captured_clone = Arc::clone(&captured_heads);
        let upstream_task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let captured_clone = Arc::clone(&captured_clone);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut stream);
                    if let Ok(Some(raw_head)) = read_http_head(&mut reader).await {
                        captured_clone
                            .lock()
                            .await
                            .push(String::from_utf8_lossy(&raw_head).to_string());
                    }
                    let _ = stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                        .await;
                });
            }
        });

        let (_up_tx, up_rx) = watch::channel(upstream_addr);
        let (_det_tx, det_rx) = watch::channel(false);
        let (_shut_tx, shut_rx) = watch::channel(false);
        let connector = UpstreamConnector::new(up_rx, det_rx, shut_rx);
        let peer_ip = IpAddr::V4(Ipv4Addr::new(100, 64, 1, 2));

        let server_task = tokio::spawn({
            let server_conn = server_conn.clone();
            let connector = connector.clone();
            async move {
                for _ in 0..4 {
                    let (s_send, mut s_recv) = server_conn.accept_bi().await.unwrap();
                    let kind = read_u8(&mut s_recv).await.unwrap();
                    assert_eq!(kind, STREAM_KIND_RPC_STREAM);
                    handle_server_rpc_stream(s_send, s_recv, connector.clone(), peer_ip).await;
                }
            }
        });

        for blocked in [
            "/api/mobile/android/update-profile/server",
            "/api/mobile/android/update-profile/server/",
            "/api/mobile/android/update-profile/server/?x=1",
        ] {
            let (mut c_send, mut c_recv) = client_conn.open_bi().await.unwrap();
            client_write_rpc_stream_req(
                &mut c_send,
                RpcLane::RpcActions,
                blocked,
                &HashMap::new(),
                b"{}",
            )
            .await
            .unwrap();
            assert!(
                client_read_rpc_stream_head(&mut c_recv).await.is_err(),
                "expected blocked RPC path {blocked} to be reset"
            );
        }
        assert!(
            captured_heads.lock().await.is_empty(),
            "blocked paths must never reach loopback upstream"
        );

        let mut spoofed_headers = HashMap::new();
        spoofed_headers.insert("X-T3-Quic-Server-Profile".into(), "1".into());
        spoofed_headers.insert("X-T3-Quic-Server-Profile-Token".into(), "forged".into());
        spoofed_headers.insert("X-T3-Quic-Proxy".into(), "0".into());
        spoofed_headers.insert("X-Forwarded-For".into(), "127.0.0.1".into());
        spoofed_headers.insert("X-Custom-Ok".into(), "yes".into());

        let (mut c_send, mut c_recv) = client_conn.open_bi().await.unwrap();
        client_write_rpc_stream_req(
            &mut c_send,
            RpcLane::RpcActions,
            "/api/rpc/quic",
            &spoofed_headers,
            b"{\"ok\":true}",
        )
        .await
        .unwrap();
        let (resp_head, _) = client_read_rpc_stream_head(&mut c_recv).await.unwrap();
        assert_eq!(resp_head.status, 200);
        let chunk = client_read_rpc_stream_chunk(&mut c_recv)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(chunk, b"ok");
        assert!(client_read_rpc_stream_chunk(&mut c_recv).await.unwrap().is_none());

        server_task.await.unwrap();
        let heads = captured_heads.lock().await;
        assert_eq!(heads.len(), 1);
        let head = &heads[0];
        let lower = head.to_ascii_lowercase();
        assert!(!lower.contains("x-t3-quic-server-profile"));
        assert!(!lower.contains("x-forwarded-for: 127.0.0.1"));
        assert!(head.contains("X-T3-Quic-Proxy: 1\r\n"));
        assert!(head.contains("X-Forwarded-For: 100.64.1.2\r\n"));
        assert!(head.contains("X-Custom-Ok: yes\r\n"));

        upstream_task.abort();
        client_ep.close(0u32.into(), b"done");
        server_ep.close(0u32.into(), b"done");
        let _ = std::fs::remove_dir_all(&cert_dir);
    }

    #[tokio::test]
    async fn forward_server_http_response_sets_is_file_for_bulk_file_responses() {
        use crate::bulk::BulkMetricsAtomic;

        let (ctrl_s_ep, ctrl_c_ep, ctrl_s_conn, ctrl_c_conn, ctrl_dir) =
            make_loopback_quic_pair("bulk-file-ctrl").await;
        let (bulk_s_ep, bulk_c_ep, bulk_s_conn, bulk_c_conn, bulk_dir) =
            make_loopback_quic_pair("bulk-file-plane").await;

        let server_metrics = Arc::new(BulkMetricsAtomic::default());
        let client_metrics = Arc::new(BulkMetricsAtomic::default());
        let server_bulk = Arc::new(BulkPlane::new_server(
            bulk_s_conn,
            None,
            Duration::from_millis(10),
            2,
            Arc::clone(&server_metrics),
        ));
        let client_bulk = Arc::new(BulkPlane::new_client(
            bulk_c_conn,
            None,
            Duration::from_millis(10),
            2,
            Arc::clone(&client_metrics),
        ));

        let payload = vec![0x5Au8; 32 * 1024];
        let fixed_file_resp = [
            format!(
                "HTTP/1.1 200 OK\r\nX-T3-Transport-Class: bulk-file\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                payload.len()
            )
            .into_bytes(),
            payload.clone(),
        ]
        .concat();

        let chunked_file_resp = [
            b"HTTP/1.1 200 OK\r\nX-T3-Transport-Class: bulk-file\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
                .to_vec(),
            format!("{:x}\r\n", payload.len()).into_bytes(),
            payload.clone(),
            b"\r\n0\r\n\r\n".to_vec(),
        ]
        .concat();

        let snapshot_resp = [
            format!(
                "HTTP/1.1 200 OK\r\nX-T3-Transport-Class: bulk-snapshot\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                payload.len()
            )
            .into_bytes(),
            payload.clone(),
        ]
        .concat();

        for (raw_resp, expected_file_transfers) in [
            (fixed_file_resp, 1u64),
            (chunked_file_resp, 2u64),
            (snapshot_resp, 2u64),
        ] {
            let (mut s_send, _s_recv) = ctrl_s_conn.open_bi().await.unwrap();
            let server_bulk_ref = Arc::clone(&server_bulk);
            let send_task = tokio::spawn(async move {
                let mut reader = BufReader::new(std::io::Cursor::new(raw_resp));
                let res = forward_server_http_response(
                    &mut reader,
                    &mut s_send,
                    Some("GET"),
                    TransportClass::Control,
                    Some(server_bulk_ref.as_ref()),
                    None,
                )
                .await
                .unwrap();
                let _ = s_send.finish();
                res
            });

            let (_c_send, mut c_recv) = ctrl_c_conn.accept_bi().await.unwrap();
            let mut out = Vec::new();
            let meter = ByteMeter::new(Arc::new(SemanticMetricsAtomic::default()));
            receive_client_http_response(
                &mut c_recv,
                &mut out,
                Some(client_bulk.as_ref()),
                TransportClass::Control,
                &meter,
                None,
            )
            .await
            .unwrap();
            send_task.await.unwrap();
            assert_eq!(
                server_bulk.metrics().bulk_file_transfers,
                expected_file_transfers
            );
        }

        ctrl_c_ep.close(0u32.into(), b"done");
        ctrl_s_ep.close(0u32.into(), b"done");
        bulk_c_ep.close(0u32.into(), b"done");
        bulk_s_ep.close(0u32.into(), b"done");
        let _ = std::fs::remove_dir_all(&ctrl_dir);
        let _ = std::fs::remove_dir_all(&bulk_dir);
    }
}
