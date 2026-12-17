//! Transparent HTTP/1.1 bulk-accelerated proxy over `t3-quic/2` + `quinn-bulk`.
//!
//! - WebSockets (`Upgrade:`), SSE (`text/event-stream`), `Expect: 100-continue`, and
//!   non-HTTP protocols use `STREAM_KIND_RAW_TCP` (`0x00`) with zero buffering overhead.
//! - Regular HTTP/1.1 requests use `STREAM_KIND_HTTP_BULK` (`0x02`):
//!   - Large uploads (`Content-Length >= 64 KiB`) automatically promote onto `quinn-bulk`'s
//!     pipelined DATAGRAM + GF(2^8) MDS FEC + Zstd sidecar (up to 8 parallel transfers).
//!   - Large downloads (both `Content-Length >= 64 KiB` and chunked responses exceeding
//!     `64 KiB`, such as thread snapshots, shell snapshots, PR diffs, assets, and APKs)
//!     automatically promote onto `quinn-bulk` in parallel without stalling `/ws`.
//!   - If the bulk sidecar is unavailable or all send lanes are temporarily saturated,
//!     transfers seamlessly fall back to streaming inline on the interactive QUIC stream.

use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tempfile::SpooledTempFile;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::bulk::{
    BULK_SPOOL_RAM_THRESHOLD, BulkPlane, DEFAULT_BULK_THRESHOLD_BYTES, MAX_BULK_OBJECT_BYTES,
};

pub const STREAM_KIND_RAW_TCP: u8 = 0x00;
pub const STREAM_KIND_CONTROL: u8 = 0x01;
pub const STREAM_KIND_HTTP_BULK: u8 = 0x02;

const FRAME_END: u8 = 0x00;
const FRAME_INLINE_FIXED: u8 = 0x01;
const FRAME_INLINE_CHUNKED: u8 = 0x02;
const FRAME_BULK_BODY: u8 = 0x03;
const FRAME_INLINE_CLOSE_DELIMITED: u8 = 0x04;
const FRAME_ERROR_CLOSE: u8 = 0x05;

const MAX_HEADER_BYTES: usize = 64 * 1024;
const CHUNK_PROMOTE_READ_TIMEOUT: Duration = Duration::from_millis(40);
const IO_CHUNK_BYTES: usize = 64 * 1024;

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

#[derive(Debug, Clone)]
struct ParsedHttpHead {
    raw: Vec<u8>,
    method: Option<String>,
    status_code: Option<u16>,
    content_length: Option<u64>,
    is_chunked: bool,
    is_upgrade: bool,
    is_sse: bool,
    expect_continue: bool,
    connection_close: bool,
    no_bulk: bool,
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

fn parse_http_head(raw: Vec<u8>, is_request: bool) -> Option<ParsedHttpHead> {
    let text = std::str::from_utf8(&raw).ok()?;
    let mut lines = text.split("\r\n");
    let first_line = lines.next()?;

    let (method, status_code, is_http10) = if is_request {
        let mut parts = first_line.split_whitespace();
        let method = parts.next()?.to_ascii_uppercase();
        let _path = parts.next()?;
        let version = parts.next()?;
        if !version.starts_with("HTTP/1.") {
            return None;
        }
        (Some(method), None, version == "HTTP/1.0")
    } else {
        let mut parts = first_line.split_whitespace();
        let version = parts.next()?;
        if !version.starts_with("HTTP/1.") {
            return None;
        }
        let code: u16 = parts.next()?.parse().ok()?;
        (None, Some(code), version == "HTTP/1.0")
    };

    let mut content_length = None;
    let mut is_chunked = false;
    let mut is_upgrade = false;
    let mut is_sse = false;
    let mut expect_continue = false;
    let mut connection_close = is_http10;
    let mut has_keep_alive = false;
    let mut no_bulk = false;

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
            _ => {}
        }
    }

    if is_http10 && has_keep_alive {
        connection_close = false;
    }

    Some(ParsedHttpHead {
        raw,
        method,
        status_code,
        content_length,
        is_chunked,
        is_upgrade,
        is_sse,
        expect_continue,
        connection_close,
        no_bulk,
    })
}

/// Read an HTTP/1.1 header block (`...\r\n\r\n`) from a buffered async reader.
/// Returns `Ok(None)` on clean EOF before any bytes are read.
async fn read_http_head<R: AsyncRead + Unpin>(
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

/// Rewrite response headers when promoting a chunked response into a fixed-length response:
/// strips `Transfer-Encoding` and any existing `Content-Length`, and inserts exact `Content-Length`.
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

fn response_has_no_body(req_method: Option<&str>, status_code: Option<u16>) -> bool {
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

/// Read one decoded HTTP/1.1 chunk payload (returns `Ok(None)` after consuming the `0\r\n`
/// terminal chunk and any optional trailer lines).
async fn read_next_http_chunk<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
) -> io::Result<Option<Vec<u8>>> {
    let size_line = read_line_crlf(reader).await?;
    let size = parse_chunk_size_line(&size_line)?;
    if size == 0 {
        // Consume optional trailers up to terminating empty line.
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
    // Trailing CRLF after chunk payload.
    let mut crlf = [0u8; 2];
    reader.read_exact(&mut crlf).await?;
    Ok(Some(data))
}

async fn write_exact_from_async_to_spool<R: AsyncRead + Unpin>(
    reader: &mut R,
    total_len: u64,
) -> io::Result<SpooledTempFile> {
    let mut file = tempfile::spooled_tempfile(BULK_SPOOL_RAM_THRESHOLD);
    let mut buf = vec![0u8; IO_CHUNK_BYTES];
    let mut remaining = total_len;
    while remaining > 0 {
        let to_read = (remaining as usize).min(buf.len());
        let n = reader.read(&mut buf[..to_read]).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "EOF while spooling HTTP body",
            ));
        }
        file.write_all(&buf[..n])?;
        remaining -= n as u64;
    }
    file.flush()?;
    file.seek(SeekFrom::Start(0))?;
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
) -> io::Result<()> {
    let mut buf = vec![0u8; IO_CHUNK_BYTES];
    while remaining > 0 {
        let to_read = (remaining as usize).min(buf.len());
        let n = reader.read(&mut buf[..to_read]).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "EOF during fixed-length body copy",
            ));
        }
        writer.write_all(&buf[..n]).await?;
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

async fn read_u8(recv: &mut quinn::RecvStream) -> io::Result<u8> {
    let mut b = [0u8; 1];
    recv.read_exact(&mut b)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
    Ok(b[0])
}

async fn read_u32(recv: &mut quinn::RecvStream) -> io::Result<u32> {
    let mut b = [0u8; 4];
    recv.read_exact(&mut b)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e.to_string()))?;
    Ok(u32::from_be_bytes(b))
}

async fn read_u64(recv: &mut quinn::RecvStream) -> io::Result<u64> {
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

/// Handle an incoming local loopback TCP connection on the **client** side.
///
/// Inspects the first request head:
/// - WebSocket upgrades, SSE, `Expect: 100-continue`, or non-HTTP traffic pass directly
///   through `STREAM_KIND_RAW_TCP` on the interactive QUIC connection.
/// - Standard HTTP/1.1 requests run over `STREAM_KIND_HTTP_BULK` with automatic parallel
///   `quinn-bulk` offload for large uploads and downloads.
pub async fn handle_client_tcp_v2(
    conn: quinn::Connection,
    bulk_plane: Option<Arc<BulkPlane>>,
    tcp: TcpStream,
) {
    let _ = tcp.set_nodelay(true);
    let (tcp_r, mut tcp_w) = tcp.into_split();
    let mut reader = BufReader::with_capacity(IO_CHUNK_BYTES, tcp_r);

    // Peek the first few bytes to distinguish HTTP/1.1 from non-HTTP protocols without consuming.
    let first_chunk = match reader.fill_buf().await {
        Ok(b) if !b.is_empty() => b.to_vec(),
        _ => return,
    };

    if !is_http_request_prefix(&first_chunk) {
        if let Ok((mut send, recv)) = conn.open_bi().await {
            if send.write_all(&[STREAM_KIND_RAW_TCP]).await.is_err() {
                return;
            }
            bridge_buffered_and_quic(reader, tcp_w, send, recv).await;
        }
        return;
    }

    let first_raw = match read_http_head(&mut reader).await {
        Ok(Some(h)) => h,
        _ => return,
    };

    let Some(first_parsed) = parse_http_head(first_raw.clone(), true) else {
        // Fallback to raw TCP passthrough.
        if let Ok((mut send, recv)) = conn.open_bi().await {
            if send.write_all(&[STREAM_KIND_RAW_TCP]).await.is_err() {
                return;
            }
            if send.write_all(&first_raw).await.is_err() {
                return;
            }
            bridge_buffered_and_quic(reader, tcp_w, send, recv).await;
        }
        return;
    };

    if first_parsed.is_upgrade || first_parsed.is_sse || first_parsed.expect_continue {
        if let Ok((mut send, recv)) = conn.open_bi().await {
            if send.write_all(&[STREAM_KIND_RAW_TCP]).await.is_err() {
                return;
            }
            if send.write_all(&first_parsed.raw).await.is_err() {
                return;
            }
            bridge_buffered_and_quic(reader, tcp_w, send, recv).await;
        }
        return;
    }

    let Ok((mut send, mut recv)) = conn.open_bi().await else {
        return;
    };
    if send.write_all(&[STREAM_KIND_HTTP_BULK]).await.is_err() {
        return;
    }

    let mut current_req = Some(first_parsed);
    while let Some(req) = current_req.take() {
        // 1. Send request head + body (promoting large fixed uploads to quinn-bulk).
        let req_ok = send_client_http_request(&req, &mut reader, &mut send, bulk_plane.as_deref())
            .await
            .is_ok();
        if !req_ok {
            break;
        }

        // 2. Receive response head + body (receiving bulk downloads over quinn-bulk).
        let keep_alive =
            match receive_client_http_response(&mut recv, &mut tcp_w, bulk_plane.as_deref()).await {
                Ok(ka) => ka && !req.connection_close,
                Err(_) => false,
            };
        let _ = tcp_w.flush().await;
        if !keep_alive {
            break;
        }

        // 3. Read next keep-alive request from the same loopback TCP socket.
        let next_raw = match read_http_head(&mut reader).await {
            Ok(Some(h)) => h,
            _ => break,
        };
        let Some(next_parsed) = parse_http_head(next_raw, true) else {
            break;
        };
        if next_parsed.is_upgrade || next_parsed.is_sse || next_parsed.expect_continue {
            // Gracefully close the HTTP bulk stream and open a dedicated raw stream for the upgrade.
            let _ = send.write_all(&[FRAME_END]).await;
            let _ = send.finish();
            if let Ok((mut raw_send, raw_recv)) = conn.open_bi().await {
                if raw_send.write_all(&[STREAM_KIND_RAW_TCP]).await.is_err() {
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

async fn bridge_buffered_and_quic(
    mut reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    mut tcp_w: tokio::net::tcp::OwnedWriteHalf,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
) {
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
    if !req.no_bulk
        && body_len >= DEFAULT_BULK_THRESHOLD_BYTES
        && body_len <= MAX_BULK_OBJECT_BYTES
        && let Some(bulk) = bulk_plane
        && let Some((transfer_id, _permit)) = bulk.try_reserve_send()
    {
        let spooled = write_exact_from_async_to_spool(reader, body_len).await?;
        send.write_all(&[FRAME_BULK_BODY]).await?;
        send.write_all(&header_len.to_be_bytes()).await?;
        send.write_all(&req.raw).await?;
        send.write_all(&transfer_id.to_be_bytes()).await?;
        send.write_all(&body_len.to_be_bytes()).await?;
        bulk.send_spooled(transfer_id, spooled, body_len)
            .await
            .map_err(io::Error::other)?;
        return Ok(());
    }

    send.write_all(&[FRAME_INLINE_FIXED]).await?;
    send.write_all(&header_len.to_be_bytes()).await?;
    send.write_all(&req.raw).await?;
    send.write_all(&body_len.to_be_bytes()).await?;
    if body_len > 0 {
        copy_exact_bytes(reader, send, body_len).await?;
    }
    Ok(())
}

async fn receive_client_http_response<W: AsyncWrite + Unpin>(
    recv: &mut quinn::RecvStream,
    tcp_w: &mut W,
    bulk_plane: Option<&BulkPlane>,
) -> io::Result<bool> {
    let mode = read_u8(recv).await?;
    match mode {
        FRAME_INLINE_FIXED => {
            let headers = read_header_bytes(recv).await?;
            let body_len = read_u64(recv).await?;
            let close = parse_http_head(headers.clone(), false)
                .map(|p| p.connection_close)
                .unwrap_or(true);
            tcp_w.write_all(&headers).await?;
            if body_len > 0 {
                copy_exact_bytes(recv, tcp_w, body_len).await?;
            }
            Ok(!close)
        }
        FRAME_INLINE_CHUNKED => {
            let headers = read_header_bytes(recv).await?;
            let close = parse_http_head(headers.clone(), false)
                .map(|p| p.connection_close)
                .unwrap_or(true);
            tcp_w.write_all(&headers).await?;
            forward_framed_chunks_to_async(recv, tcp_w).await?;
            Ok(!close)
        }
        FRAME_BULK_BODY => {
            let headers = read_header_bytes(recv).await?;
            let transfer_id = read_u32(recv).await?;
            let body_len = read_u64(recv).await?;
            let close = parse_http_head(headers.clone(), false)
                .map(|p| p.connection_close)
                .unwrap_or(true);
            let bulk = bulk_plane
                .ok_or_else(|| io::Error::other("bulk response received without bulk sidecar"))?;
            let (mut file, got_len, _stats) = bulk
                .receive_spooled(transfer_id, body_len)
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
            Ok(!close)
        }
        FRAME_INLINE_CLOSE_DELIMITED => {
            let headers = read_header_bytes(recv).await?;
            tcp_w.write_all(&headers).await?;
            tokio::io::copy(recv, tcp_w).await?;
            Ok(false)
        }
        FRAME_ERROR_CLOSE | FRAME_END => Ok(false),
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown HTTP response frame mode {other}"),
        )),
    }
}

/// Handle a `STREAM_KIND_HTTP_BULK` bi-stream on the **server** side, forwarding requests
/// to local upstream `127.0.0.1:<port>` and promoting large responses onto `quinn-bulk`.
pub async fn handle_server_http_bulk_stream(
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    upstream_addr: SocketAddr,
    bulk_plane: Option<Arc<BulkPlane>>,
) {
    let Ok(upstream) = TcpStream::connect(upstream_addr).await else {
        let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
        let _ = send.finish();
        return;
    };
    let _ = upstream.set_nodelay(true);
    let (up_r, mut up_w) = upstream.into_split();
    let mut up_reader = BufReader::with_capacity(IO_CHUNK_BYTES, up_r);

    loop {
        let mode = match read_u8(&mut recv).await {
            Ok(FRAME_END) | Err(_) => break,
            Ok(m) => m,
        };

        // 1. Receive request from client (inline or via quinn-bulk) and write to local upstream.
        let req_head = match mode {
            FRAME_INLINE_FIXED => {
                let Ok(headers) = read_header_bytes(&mut recv).await else {
                    break;
                };
                let Ok(body_len) = read_u64(&mut recv).await else {
                    break;
                };
                if up_w.write_all(&headers).await.is_err() {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                }
                if body_len > 0 && copy_exact_bytes(&mut recv, &mut up_w, body_len).await.is_err() {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                }
                parse_http_head(headers, true)
            }
            FRAME_INLINE_CHUNKED => {
                let Ok(headers) = read_header_bytes(&mut recv).await else {
                    break;
                };
                if up_w.write_all(&headers).await.is_err() {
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
                parse_http_head(headers, true)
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
                let Some(bulk) = bulk_plane.as_deref() else {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                };
                let Ok((mut file, got_len, _stats)) =
                    bulk.receive_spooled(transfer_id, body_len).await
                else {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                };
                if got_len != body_len {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                }
                if up_w.write_all(&headers).await.is_err()
                    || write_spool_to_async(&mut file, &mut up_w).await.is_err()
                {
                    let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
                    break;
                }
                parse_http_head(headers, true)
            }
            _ => break,
        };

        if up_w.flush().await.is_err() {
            let _ = send.write_all(&[FRAME_ERROR_CLOSE]).await;
            break;
        }

        let req_method = req_head.as_ref().and_then(|r| r.method.as_deref());
        let req_close = req_head
            .as_ref()
            .map(|r| r.connection_close)
            .unwrap_or(true);

        // 2. Read upstream HTTP response and forward (promoting large fixed/chunked responses to quinn-bulk).
        let keep_alive = match forward_server_http_response(
            &mut up_reader,
            &mut send,
            req_method,
            bulk_plane.as_deref(),
        )
        .await
        {
            Ok(ka) => ka && !req_close,
            Err(_) => {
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
    bulk_plane: Option<&BulkPlane>,
) -> io::Result<bool> {
    // Skip any 1xx interim responses (rare on local Node upstream, except 100/103).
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

    let header_len = u32::try_from(resp.raw.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "response header too large"))?;

    if response_has_no_body(req_method, resp.status_code) {
        send.write_all(&[FRAME_INLINE_FIXED]).await?;
        send.write_all(&header_len.to_be_bytes()).await?;
        send.write_all(&resp.raw).await?;
        send.write_all(&0u64.to_be_bytes()).await?;
        return Ok(!resp.connection_close);
    }

    if let Some(body_len) = resp.content_length {
        if !resp.is_sse
            && !resp.no_bulk
            && body_len >= DEFAULT_BULK_THRESHOLD_BYTES
            && body_len <= MAX_BULK_OBJECT_BYTES
            && let Some(bulk) = bulk_plane
            && let Some((transfer_id, _permit)) = bulk.try_reserve_send()
        {
            let spooled = write_exact_from_async_to_spool(up_reader, body_len).await?;
            send.write_all(&[FRAME_BULK_BODY]).await?;
            send.write_all(&header_len.to_be_bytes()).await?;
            send.write_all(&resp.raw).await?;
            send.write_all(&transfer_id.to_be_bytes()).await?;
            send.write_all(&body_len.to_be_bytes()).await?;
            bulk.send_spooled(transfer_id, spooled, body_len)
                .await
                .map_err(io::Error::other)?;
            return Ok(!resp.connection_close);
        }

        send.write_all(&[FRAME_INLINE_FIXED]).await?;
        send.write_all(&header_len.to_be_bytes()).await?;
        send.write_all(&resp.raw).await?;
        send.write_all(&body_len.to_be_bytes()).await?;
        if body_len > 0 {
            copy_exact_bytes(up_reader, send, body_len).await?;
        }
        return Ok(!resp.connection_close);
    }

    if resp.is_chunked {
        // Attempt bulk promotion for non-SSE chunked responses (such as zstd-compressed thread
        // snapshots, shell snapshots, and PR diffs!).
        if !resp.is_sse
            && !resp.no_bulk
            && let Some(bulk) = bulk_plane
            && let Some((transfer_id, _permit)) = bulk.try_reserve_send()
        {
            let mut probe = Vec::with_capacity(DEFAULT_BULK_THRESHOLD_BYTES as usize + 8192);
            let mut reached_eof = false;
            let mut timed_out = false;

            while (probe.len() as u64) < DEFAULT_BULK_THRESHOLD_BYTES {
                let next_chunk = if probe.is_empty() {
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
                // Entire chunked response fit under 64 KiB: rewrite to fixed Content-Length inline!
                let fixed_headers =
                    rewrite_chunked_headers_to_fixed(&resp.raw, probe.len() as u64);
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
                return Ok(!resp.connection_close);
            }

            if !timed_out {
                // Crossed 64 KiB quickly: drain remaining chunks from local loopback upstream into
                // a SpooledTempFile and blast it over quinn-bulk!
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
                bulk.send_spooled(transfer_id, spooled, total_len)
                    .await
                    .map_err(io::Error::other)?;
                return Ok(!resp.connection_close);
            }

            // Slow streaming chunked response: drop permit and stream inline immediately!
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
            return Ok(!resp.connection_close);
        }

        // Standard inline chunked streaming (SSE or bulk busy/unavailable).
        send.write_all(&[FRAME_INLINE_CHUNKED]).await?;
        send.write_all(&header_len.to_be_bytes()).await?;
        send.write_all(&resp.raw).await?;
        while let Some(chunk) = read_next_http_chunk(up_reader).await? {
            write_http_chunk_as_framed_wire(send, &chunk).await?;
        }
        write_framed_chunk_wire(send, b"0\r\n\r\n").await?;
        send.write_all(&0u32.to_be_bytes()).await?;
        return Ok(!resp.connection_close);
    }

    // Close-delimited HTTP/1.0 response.
    send.write_all(&[FRAME_INLINE_CLOSE_DELIMITED]).await?;
    send.write_all(&header_len.to_be_bytes()).await?;
    send.write_all(&resp.raw).await?;
    tokio::io::copy(up_reader, send).await?;
    Ok(false)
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
    fn parses_upgrade_and_sse_flags() {
        let ws = b"GET /ws HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n";
        let parsed = parse_http_head(ws.to_vec(), true).unwrap();
        assert!(parsed.is_upgrade);
        assert_eq!(parsed.method.as_deref(), Some("GET"));

        let sse = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\n\r\n";
        let parsed_sse = parse_http_head(sse.to_vec(), false).unwrap();
        assert!(parsed_sse.is_sse);
        assert!(parsed_sse.is_chunked);
    }
}
