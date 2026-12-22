//! Unreliable QUIC DATAGRAM live video delivery with stripe XOR FEC and stale-frame dropping
//! for T3's headless browser preview (`/api/preview-stream/ws`).
//!
//! Instead of tunneling live Chromium JPEG screencast frames over an ordered TCP/QUIC stream
//! (where a single lost packet freezes the entire preview while retransmitting stale frames),
//! `STREAM_KIND_PREVIEW_VIDEO (0x05)` splits the WebSocket semantically:
//! - Reliable ordered control stream (Quinn priority 85): HTTP `101` upgrade, JSON control/input
//!   events, `ack`s, Ping/Pong/Close, 0-byte `LATENCY_PROBE`s, and 9-byte frame announcements.
//! - Unreliable QUIC DATAGRAMs (`TV` magic + 25% stripe XOR FEC): JPEG frame payloads. Lost
//!   packets recover at 0-RTT via XOR parity; unrecoverable or superseded frames are dropped
//!   immediately while emitting a synthetic `{"type":"ack"}` so `ServerBrowserStream.ts` never
//!   stalls Chromium's capture window.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde::Serialize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

use crate::semantic::TransportClass;

pub const VIDEO_DATAGRAM_MAGIC: [u8; 2] = *b"TV";
pub const VIDEO_DATAGRAM_HEADER_LEN: usize = 19;
const DEFAULT_XOR_GROUP_SIZE: usize = 4;
const MAX_VIDEO_CHUNK_PAYLOAD: usize = 1120;
const MIN_VIDEO_CHUNK_PAYLOAD: usize = 256;
const MAX_VIDEO_FRAME_BYTES: usize = 2 * 1024 * 1024;
const MAX_WS_CONTROL_FRAME_BYTES: usize = 4 * 1024 * 1024;
const VIDEO_FRAME_DEADLINE: Duration = Duration::from_millis(180);
const MAX_REASSEMBLY_SLOTS: usize = 16;

const CTRL_TAG_WS_FRAME: u8 = 0x01;
const CTRL_TAG_VIDEO_ANNOUNCE: u8 = 0x02;

const WS_OP_CONTINUATION: u8 = 0x0;
const WS_OP_TEXT: u8 = 0x1;
const WS_OP_BINARY: u8 = 0x2;
const WS_OP_CLOSE: u8 = 0x8;

const SYNTHETIC_ACK_JSON: &[u8] = br#"{"type":"ack"}"#;

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewVideoMetricsSnapshot {
    pub video_frames_sent: u64,
    pub video_frames_delivered: u64,
    pub video_frames_dropped: u64,
    pub video_fec_recovered: u64,
    pub video_bytes_sent: u64,
    pub video_bytes_received: u64,
}

#[derive(Default)]
pub struct PreviewVideoMetricsAtomic {
    frames_sent: AtomicU64,
    frames_delivered: AtomicU64,
    frames_dropped: AtomicU64,
    fec_recovered: AtomicU64,
    bytes_sent: AtomicU64,
    bytes_received: AtomicU64,
}

impl PreviewVideoMetricsAtomic {
    pub fn record_sent(&self, bytes: usize) {
        self.frames_sent.fetch_add(1, Ordering::Relaxed);
        self.bytes_sent.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub fn record_delivered(&self, bytes: usize, used_fec: bool) {
        self.frames_delivered.fetch_add(1, Ordering::Relaxed);
        self.bytes_received
            .fetch_add(bytes as u64, Ordering::Relaxed);
        if used_fec {
            self.fec_recovered.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_dropped(&self) {
        self.frames_dropped.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> PreviewVideoMetricsSnapshot {
        PreviewVideoMetricsSnapshot {
            video_frames_sent: self.frames_sent.load(Ordering::Relaxed),
            video_frames_delivered: self.frames_delivered.load(Ordering::Relaxed),
            video_frames_dropped: self.frames_dropped.load(Ordering::Relaxed),
            video_fec_recovered: self.fec_recovered.load(Ordering::Relaxed),
            video_bytes_sent: self.bytes_sent.load(Ordering::Relaxed),
            video_bytes_received: self.bytes_received.load(Ordering::Relaxed),
        }
    }
}

/// Per-connection demultiplexer routing incoming `TV`-prefixed QUIC DATAGRAMs to active
/// preview video sessions by `session_id: u16`.
pub struct PreviewVideoRouter {
    next_session_id: AtomicU16,
    sessions: Arc<Mutex<HashMap<u16, mpsc::UnboundedSender<Bytes>>>>,
}

impl PreviewVideoRouter {
    pub fn spawn(conn: quinn::Connection) -> Arc<Self> {
        let sessions: Arc<Mutex<HashMap<u16, mpsc::UnboundedSender<Bytes>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let sessions_bg = Arc::clone(&sessions);
        tokio::spawn(async move {
            while let Ok(dgram) = conn.read_datagram().await {
                if dgram.len() < VIDEO_DATAGRAM_HEADER_LEN || dgram[0..2] != VIDEO_DATAGRAM_MAGIC {
                    continue;
                }
                let session_id = u16::from_be_bytes([dgram[2], dgram[3]]);
                let tx = sessions_bg
                    .lock()
                    .ok()
                    .and_then(|map| map.get(&session_id).cloned());
                if let Some(tx) = tx {
                    let _ = tx.send(dgram);
                }
            }
        });
        Arc::new(Self {
            next_session_id: AtomicU16::new(1),
            sessions,
        })
    }

    pub fn register(&self) -> (u16, mpsc::UnboundedReceiver<Bytes>, VideoSessionGuard) {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        let id = loop {
            let candidate = self.next_session_id.fetch_add(1, Ordering::Relaxed);
            if candidate != 0 && !guard.contains_key(&candidate) {
                break candidate;
            }
        };
        guard.insert(id, tx);
        (
            id,
            rx,
            VideoSessionGuard {
                session_id: id,
                sessions: Arc::clone(&self.sessions),
            },
        )
    }
}

pub struct VideoSessionGuard {
    session_id: u16,
    sessions: Arc<Mutex<HashMap<u16, mpsc::UnboundedSender<Bytes>>>>,
}

impl Drop for VideoSessionGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.sessions.lock() {
            guard.remove(&self.session_id);
        }
    }
}

/// Complete WebSocket message (already unmasked and defragmented).
#[derive(Debug, Clone)]
pub struct WsMessage {
    pub opcode: u8,
    pub payload: Vec<u8>,
}

async fn read_raw_ws_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_len: usize,
) -> std::io::Result<(bool, u8, Vec<u8>)> {
    let mut head = [0u8; 2];
    reader.read_exact(&mut head).await?;
    let fin = (head[0] & 0x80) != 0;
    let opcode = head[0] & 0x0F;
    let masked = (head[1] & 0x80) != 0;
    let len7 = (head[1] & 0x7F) as u64;
    let payload_len = match len7 {
        0..=125 => len7 as usize,
        126 => {
            let mut ext = [0u8; 2];
            reader.read_exact(&mut ext).await?;
            u16::from_be_bytes(ext) as usize
        }
        127 => {
            let mut ext = [0u8; 8];
            reader.read_exact(&mut ext).await?;
            let len64 = u64::from_be_bytes(ext);
            if len64 > max_len as u64 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "websocket frame exceeds maximum size",
                ));
            }
            len64 as usize
        }
        _ => unreachable!(),
    };
    if payload_len > max_len {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "websocket frame exceeds maximum size",
        ));
    }
    let mask_key = if masked {
        let mut key = [0u8; 4];
        reader.read_exact(&mut key).await?;
        Some(key)
    } else {
        None
    };
    let mut payload = vec![0u8; payload_len];
    if payload_len > 0 {
        reader.read_exact(&mut payload).await?;
    }
    if let Some(key) = mask_key {
        for (i, byte) in payload.iter_mut().enumerate() {
            *byte ^= key[i & 3];
        }
    }
    Ok((fin, opcode, payload))
}

/// Read the next complete WebSocket message (handling RFC 6455 fragmentation and interleaved
/// control frames).
pub async fn read_ws_message<R: AsyncRead + Unpin>(
    reader: &mut R,
    pending_fragment: &mut Option<(u8, Vec<u8>)>,
) -> std::io::Result<WsMessage> {
    loop {
        let (fin, opcode, payload) = read_raw_ws_frame(reader, MAX_WS_CONTROL_FRAME_BYTES).await?;
        // Control frames (Close/Ping/Pong) can interleave inside fragmented data messages.
        if opcode >= 0x08 {
            return Ok(WsMessage { opcode, payload });
        }
        if opcode == WS_OP_CONTINUATION {
            let Some((orig_op, mut buf)) = pending_fragment.take() else {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "unexpected websocket continuation frame",
                ));
            };
            if buf.len().saturating_add(payload.len()) > MAX_WS_CONTROL_FRAME_BYTES {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "fragmented websocket message exceeds maximum size",
                ));
            }
            buf.extend_from_slice(&payload);
            if fin {
                return Ok(WsMessage {
                    opcode: orig_op,
                    payload: buf,
                });
            }
            *pending_fragment = Some((orig_op, buf));
        } else if fin {
            return Ok(WsMessage { opcode, payload });
        } else {
            *pending_fragment = Some((opcode, payload));
        }
    }
}

/// Write a single RFC 6455 WebSocket frame (masked when sending client->server, unmasked when
/// sending server->client).
pub async fn write_ws_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    opcode: u8,
    payload: &[u8],
    masked: bool,
) -> std::io::Result<()> {
    let mut header = Vec::with_capacity(14);
    header.push(0x80 | (opcode & 0x0F));
    let mask_bit = if masked { 0x80 } else { 0x00 };
    let len = payload.len();
    if len <= 125 {
        header.push(mask_bit | (len as u8));
    } else if len <= u16::MAX as usize {
        header.push(mask_bit | 126);
        header.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        header.push(mask_bit | 127);
        header.extend_from_slice(&(len as u64).to_be_bytes());
    }
    if masked {
        let mask_key: [u8; 4] = rand::random();
        header.extend_from_slice(&mask_key);
        writer.write_all(&header).await?;
        if !payload.is_empty() {
            let mut masked_buf = payload.to_vec();
            for (i, byte) in masked_buf.iter_mut().enumerate() {
                *byte ^= mask_key[i & 3];
            }
            writer.write_all(&masked_buf).await?;
        }
    } else {
        writer.write_all(&header).await?;
        if !payload.is_empty() {
            writer.write_all(payload).await?;
        }
    }
    Ok(())
}

/// Encode a JPEG video frame into MTU-safe QUIC DATAGRAMs + stripe XOR FEC parity datagrams.
pub fn encode_video_frame_datagrams(
    session_id: u16,
    frame_id: u32,
    frame_bytes: &[u8],
    max_datagram_size: usize,
) -> Vec<Bytes> {
    if frame_bytes.is_empty() || frame_bytes.len() > MAX_VIDEO_FRAME_BYTES {
        return Vec::new();
    }
    let chunk_size = max_datagram_size
        .saturating_sub(VIDEO_DATAGRAM_HEADER_LEN)
        .clamp(MIN_VIDEO_CHUNK_PAYLOAD, MAX_VIDEO_CHUNK_PAYLOAD);
    let data_chunks = frame_bytes.len().div_ceil(chunk_size);
    if data_chunks > u16::MAX as usize / 2 {
        return Vec::new();
    }
    let group_size = DEFAULT_XOR_GROUP_SIZE;
    let parity_chunks = data_chunks.div_ceil(group_size);
    let data_chunks_u16 = data_chunks as u16;
    let parity_chunks_u16 = parity_chunks as u16;
    let frame_len_u32 = frame_bytes.len() as u32;

    let mut out = Vec::with_capacity(data_chunks + parity_chunks);

    // Emit each stripe's data chunks immediately followed by its XOR parity chunk so burst
    // loss spreads cleanly across stripes.
    for group_idx in 0..parity_chunks {
        let start = group_idx * group_size;
        let end = (start + group_size).min(data_chunks);
        let mut parity = vec![0u8; chunk_size];

        for idx in start..end {
            let byte_start = idx * chunk_size;
            let byte_end = (byte_start + chunk_size).min(frame_bytes.len());
            let slice = &frame_bytes[byte_start..byte_end];
            for (p, b) in parity.iter_mut().zip(slice.iter()) {
                *p ^= *b;
            }
            out.push(build_video_datagram(
                session_id,
                frame_id,
                idx as u16,
                data_chunks_u16,
                parity_chunks_u16,
                group_size as u8,
                frame_len_u32,
                slice,
            ));
        }
        out.push(build_video_datagram(
            session_id,
            frame_id,
            data_chunks_u16 + group_idx as u16,
            data_chunks_u16,
            parity_chunks_u16,
            group_size as u8,
            frame_len_u32,
            &parity,
        ));
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn build_video_datagram(
    session_id: u16,
    frame_id: u32,
    chunk_idx: u16,
    data_chunks: u16,
    parity_chunks: u16,
    group_size: u8,
    frame_len: u32,
    payload: &[u8],
) -> Bytes {
    let mut buf = Vec::with_capacity(VIDEO_DATAGRAM_HEADER_LEN + payload.len());
    buf.extend_from_slice(&VIDEO_DATAGRAM_MAGIC);
    buf.extend_from_slice(&session_id.to_be_bytes());
    buf.extend_from_slice(&frame_id.to_be_bytes());
    buf.extend_from_slice(&chunk_idx.to_be_bytes());
    buf.extend_from_slice(&data_chunks.to_be_bytes());
    buf.extend_from_slice(&parity_chunks.to_be_bytes());
    buf.push(group_size);
    buf.extend_from_slice(&frame_len.to_be_bytes());
    buf.extend_from_slice(payload);
    Bytes::from(buf)
}

#[derive(Debug)]
struct ParsedVideoDatagram<'a> {
    frame_id: u32,
    chunk_idx: u16,
    data_chunks: u16,
    parity_chunks: u16,
    group_size: u8,
    frame_len: u32,
    payload: &'a [u8],
}

fn parse_video_datagram(raw: &[u8]) -> Option<ParsedVideoDatagram<'_>> {
    if raw.len() < VIDEO_DATAGRAM_HEADER_LEN || raw[0..2] != VIDEO_DATAGRAM_MAGIC {
        return None;
    }
    let frame_id = u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);
    let chunk_idx = u16::from_be_bytes([raw[8], raw[9]]);
    let data_chunks = u16::from_be_bytes([raw[10], raw[11]]);
    let parity_chunks = u16::from_be_bytes([raw[12], raw[13]]);
    let group_size = raw[14];
    let frame_len = u32::from_be_bytes([raw[15], raw[16], raw[17], raw[18]]);
    if data_chunks == 0 || group_size == 0 || frame_len == 0 || frame_len as usize > MAX_VIDEO_FRAME_BYTES {
        return None;
    }
    if chunk_idx >= data_chunks.saturating_add(parity_chunks) {
        return None;
    }
    Some(ParsedVideoDatagram {
        frame_id,
        chunk_idx,
        data_chunks,
        parity_chunks,
        group_size,
        frame_len,
        payload: &raw[VIDEO_DATAGRAM_HEADER_LEN..],
    })
}

/// Reassembles a single JPEG frame from unordered QUIC DATAGRAMs with stripe XOR FEC recovery.
struct FrameReassembler {
    data_chunks: usize,
    parity_chunks: usize,
    group_size: usize,
    frame_len: usize,
    chunk_size: Option<usize>,
    data: Vec<Option<Vec<u8>>>,
    parity: Vec<Option<Vec<u8>>>,
    received_data: usize,
}

impl FrameReassembler {
    fn new(parsed: &ParsedVideoDatagram<'_>) -> Self {
        let data_chunks = parsed.data_chunks as usize;
        let parity_chunks = parsed.parity_chunks as usize;
        Self {
            data_chunks,
            parity_chunks,
            group_size: parsed.group_size as usize,
            frame_len: parsed.frame_len as usize,
            chunk_size: None,
            data: vec![None; data_chunks],
            parity: vec![None; parity_chunks],
            received_data: 0,
        }
    }

    /// Insert a datagram; returns `Some((frame_bytes, used_fec))` once the entire frame is ready.
    fn insert(&mut self, parsed: &ParsedVideoDatagram<'_>) -> Option<(Vec<u8>, bool)> {
        if parsed.data_chunks as usize != self.data_chunks
            || parsed.frame_len as usize != self.frame_len
        {
            return None;
        }
        let idx = parsed.chunk_idx as usize;
        if idx < self.data_chunks {
            if idx + 1 < self.data_chunks || self.data_chunks == 1 {
                self.chunk_size.get_or_insert(parsed.payload.len());
            }
            if self.data[idx].is_none() {
                self.data[idx] = Some(parsed.payload.to_vec());
                self.received_data += 1;
            }
        } else {
            let parity_idx = idx - self.data_chunks;
            if parity_idx < self.parity_chunks {
                self.chunk_size.get_or_insert(parsed.payload.len());
                if self.parity[parity_idx].is_none() {
                    self.parity[parity_idx] = Some(parsed.payload.to_vec());
                }
            }
        }

        if self.received_data == self.data_chunks {
            return self.assemble().map(|bytes| (bytes, false));
        }

        // Attempt 0-RTT stripe XOR FEC recovery if every incomplete stripe is missing <= 1 chunk
        // and has its parity datagram.
        let chunk_size = self.chunk_size?;
        let mut recovered_any = false;
        for g in 0..self.parity_chunks {
            let start = g * self.group_size;
            let end = (start + self.group_size).min(self.data_chunks);
            let mut missing_idx: Option<usize> = None;
            let mut missing_count = 0usize;
            for i in start..end {
                if self.data[i].is_none() {
                    missing_idx = Some(i);
                    missing_count += 1;
                }
            }
            if missing_count == 1
                && let (Some(target), Some(parity_bytes)) = (missing_idx, self.parity[g].as_ref())
            {
                if parity_bytes.len() != chunk_size {
                    continue;
                }
                let mut recovered = parity_bytes.clone();
                for i in start..end {
                    if i == target {
                        continue;
                    }
                    if let Some(chunk) = self.data[i].as_ref() {
                        for (r, b) in recovered.iter_mut().zip(chunk.iter()) {
                            *r ^= *b;
                        }
                    }
                }
                // Trim final chunk if it's the last chunk in the frame.
                let expected_len = if target + 1 == self.data_chunks {
                    let prefix = target * chunk_size;
                    self.frame_len.saturating_sub(prefix).min(chunk_size)
                } else {
                    chunk_size
                };
                recovered.truncate(expected_len);
                self.data[target] = Some(recovered);
                self.received_data += 1;
                recovered_any = true;
            }
        }

        if self.received_data == self.data_chunks {
            return self.assemble().map(|bytes| (bytes, recovered_any));
        }
        None
    }

    fn assemble(&self) -> Option<Vec<u8>> {
        let mut out = Vec::with_capacity(self.frame_len);
        for chunk in &self.data {
            out.extend_from_slice(chunk.as_ref()?);
        }
        out.truncate(self.frame_len);
        if out.len() == self.frame_len {
            Some(out)
        } else {
            None
        }
    }
}

async fn write_ctrl_ws_frame(
    send: &mut quinn::SendStream,
    opcode: u8,
    payload: &[u8],
) -> Result<(), String> {
    let mut head = [0u8; 6];
    head[0] = CTRL_TAG_WS_FRAME;
    head[1] = opcode;
    head[2..6].copy_from_slice(&(payload.len() as u32).to_be_bytes());
    send.write_all(&head)
        .await
        .map_err(|e| format!("ctrl ws header write: {e}"))?;
    if !payload.is_empty() {
        send.write_all(payload)
            .await
            .map_err(|e| format!("ctrl ws payload write: {e}"))?;
    }
    Ok(())
}

async fn write_ctrl_video_announce(
    send: &mut quinn::SendStream,
    frame_id: u32,
    frame_len: u32,
) -> Result<(), String> {
    let mut buf = [0u8; 9];
    buf[0] = CTRL_TAG_VIDEO_ANNOUNCE;
    buf[1..5].copy_from_slice(&frame_id.to_be_bytes());
    buf[5..9].copy_from_slice(&frame_len.to_be_bytes());
    send.write_all(&buf)
        .await
        .map_err(|e| format!("ctrl video announce write: {e}"))
}

enum CtrlServerEvent {
    WsFrame(WsMessage),
    VideoAnnounced { frame_id: u32 },
}

async fn read_ctrl_server_event(recv: &mut quinn::RecvStream) -> Result<Option<CtrlServerEvent>, String> {
    let mut tag = [0u8; 1];
    match recv.read_exact(&mut tag).await {
        Ok(()) => {}
        Err(quinn::ReadExactError::FinishedEarly(0)) => return Ok(None),
        Err(e) => return Err(format!("ctrl tag read: {e}")),
    }
    match tag[0] {
        CTRL_TAG_WS_FRAME => {
            let mut meta = [0u8; 5];
            recv.read_exact(&mut meta)
                .await
                .map_err(|e| format!("ctrl ws meta read: {e}"))?;
            let opcode = meta[0];
            let len = u32::from_be_bytes([meta[1], meta[2], meta[3], meta[4]]) as usize;
            if len > MAX_WS_CONTROL_FRAME_BYTES {
                return Err("ctrl ws frame too large".to_string());
            }
            let mut payload = vec![0u8; len];
            if len > 0 {
                recv.read_exact(&mut payload)
                    .await
                    .map_err(|e| format!("ctrl ws payload read: {e}"))?;
            }
            Ok(Some(CtrlServerEvent::WsFrame(WsMessage { opcode, payload })))
        }
        CTRL_TAG_VIDEO_ANNOUNCE => {
            let mut meta = [0u8; 8];
            recv.read_exact(&mut meta)
                .await
                .map_err(|e| format!("ctrl video announce read: {e}"))?;
            let frame_id = u32::from_be_bytes([meta[0], meta[1], meta[2], meta[3]]);
            Ok(Some(CtrlServerEvent::VideoAnnounced { frame_id }))
        }
        other => Err(format!("unknown preview video control tag: 0x{other:02x}")),
    }
}

async fn read_http_head_bytes<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<(Vec<u8>, Vec<u8>), String> {
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 1024];
    loop {
        if let Some(pos) = find_crlf_crlf(&buf) {
            let rest = buf.split_off(pos + 4);
            return Ok((buf, rest));
        }
        if buf.len() >= max_bytes {
            return Err("HTTP upgrade header too large".to_string());
        }
        let n = reader
            .read(&mut tmp)
            .await
            .map_err(|e| format!("HTTP upgrade read error: {e}"))?;
        if n == 0 {
            return Err("EOF during HTTP upgrade".to_string());
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

fn find_crlf_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn is_101_switching_protocols(head: &[u8]) -> bool {
    let first_line = head
        .split(|&b| b == b'\n')
        .next()
        .and_then(|line| std::str::from_utf8(line).ok())
        .unwrap_or("");
    first_line.contains(" 101 ")
}

/// Reader chaining leftover bytes after an HTTP header with an `AsyncRead`.
struct PrefixedReader<R> {
    prefix: Vec<u8>,
    pos: usize,
    inner: R,
}

impl<R: AsyncRead + Unpin> PrefixedReader<R> {
    fn new(prefix: Vec<u8>, inner: R) -> Self {
        Self {
            prefix,
            pos: 0,
            inner,
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for PrefixedReader<R> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if self.pos < self.prefix.len() {
            let avail = &self.prefix[self.pos..];
            let to_copy = avail.len().min(buf.remaining());
            buf.put_slice(&avail[..to_copy]);
            self.pos += to_copy;
            return std::task::Poll::Ready(Ok(()));
        }
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

/// Server-side handler for `STREAM_KIND_PREVIEW_VIDEO (0x05)`:
/// - Upgrades `/api/preview-stream/ws` against the local T3 server.
/// - Forwards WebSocket text/control frames reliably on this QUIC stream (priority 85).
/// - Sends non-empty JPEG binary frames as unreliable QUIC DATAGRAMs with 25% stripe XOR FEC.
pub async fn handle_server_preview_video_stream(
    conn: quinn::Connection,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    upstream_addr: SocketAddr,
    metrics: Arc<PreviewVideoMetricsAtomic>,
) {
    let _ = send.set_priority(TransportClass::Terminal.quic_stream_priority());
    let mut sess_buf = [0u8; 2];
    if recv.read_exact(&mut sess_buf).await.is_err() {
        return;
    }
    let session_id = u16::from_be_bytes(sess_buf);

    let mut req_len_buf = [0u8; 4];
    if recv.read_exact(&mut req_len_buf).await.is_err() {
        return;
    }
    let req_len = u32::from_be_bytes(req_len_buf) as usize;
    if req_len == 0 || req_len > 64 * 1024 {
        return;
    }
    let mut req_head = vec![0u8; req_len];
    if recv.read_exact(&mut req_head).await.is_err() {
        return;
    }

    let Ok(mut upstream) = TcpStream::connect(upstream_addr).await else {
        let _ = send.finish();
        return;
    };
    let _ = upstream.set_nodelay(true);
    if upstream.write_all(&req_head).await.is_err() {
        let _ = send.finish();
        return;
    }

    let Ok((resp_head, resp_rest)) = read_http_head_bytes(&mut upstream, 64 * 1024).await else {
        let _ = send.finish();
        return;
    };
    if send
        .write_all(&(resp_head.len() as u32).to_be_bytes())
        .await
        .is_err()
        || send.write_all(&resp_head).await.is_err()
    {
        return;
    }
    if !is_101_switching_protocols(&resp_head) {
        let _ = send.finish();
        return;
    }

    let (up_read_raw, mut up_write) = upstream.into_split();
    let mut up_read = PrefixedReader::new(resp_rest, up_read_raw);

    // Task 1: Client -> Server control WebSocket frames (input, acks, resize, pause, close).
    let client_to_server = tokio::spawn(async move {
        while let Ok(Some(CtrlServerEvent::WsFrame(msg))) = read_ctrl_server_event(&mut recv).await {
            if write_ws_frame(&mut up_write, msg.opcode, &msg.payload, true)
                .await
                .is_err()
            {
                break;
            }
            if msg.opcode == WS_OP_CLOSE {
                break;
            }
        }
    });

    // Task 2: Server -> Client: Text/Control/0-byte probe on QUIC stream, JPEGs over DATAGRAMs!
    let mut pending_fragment = None;
    let mut next_frame_id: u32 = 0;
    while let Ok(msg) = read_ws_message(&mut up_read, &mut pending_fragment).await {
        let is_video_jpeg = msg.opcode == WS_OP_BINARY
            && !msg.payload.is_empty()
            && msg.payload.len() <= MAX_VIDEO_FRAME_BYTES
            && conn.max_datagram_size().is_some();

        if is_video_jpeg {
            next_frame_id = next_frame_id.wrapping_add(1).max(1);
            let frame_id = next_frame_id;
            let max_dgram = conn.max_datagram_size().unwrap_or(1140);
            let datagrams =
                encode_video_frame_datagrams(session_id, frame_id, &msg.payload, max_dgram);
            if !datagrams.is_empty() {
                if write_ctrl_video_announce(&mut send, frame_id, msg.payload.len() as u32)
                    .await
                    .is_err()
                {
                    break;
                }
                for dgram in datagrams {
                    if conn.send_datagram(dgram).is_err() {
                        break;
                    }
                }
                metrics.record_sent(msg.payload.len());
                continue;
            }
        }

        if write_ctrl_ws_frame(&mut send, msg.opcode, &msg.payload)
            .await
            .is_err()
        {
            break;
        }
        if msg.opcode == WS_OP_CLOSE {
            break;
        }
    }

    let _ = send.finish();
    client_to_server.abort();
}

struct ClientFrameSlot {
    reassembler: Option<FrameReassembler>,
    started_at: Instant,
    settled: bool,
}

/// Client-side handler for `/api/preview-stream/ws` over `STREAM_KIND_PREVIEW_VIDEO (0x05)`:
/// - Upgrades the local browser WebSocket client through the QUIC stream.
/// - Reassembles JPEG frames from unordered QUIC DATAGRAMs + stripe XOR FEC.
/// - Drops stale/expired frames immediately and synthesizes `{"type":"ack"}` so Chromium's
///   server capture window stays fluid on lossy links.
pub async fn client_handle_preview_video_ws<R, W>(
    conn: quinn::Connection,
    router: Arc<PreviewVideoRouter>,
    mut tcp_read: R,
    mut tcp_write: W,
    raw_upgrade_request: &[u8],
    metrics: Arc<PreviewVideoMetricsAtomic>,
) -> Result<(), String>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (session_id, mut dgram_rx, _session_guard) = router.register();
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| format!("preview video open_bi failed: {e}"))?;
    let _ = send.set_priority(TransportClass::Terminal.quic_stream_priority());

    let mut prelude = Vec::with_capacity(7 + raw_upgrade_request.len());
    prelude.push(crate::http_proxy::STREAM_KIND_PREVIEW_VIDEO);
    prelude.extend_from_slice(&session_id.to_be_bytes());
    prelude.extend_from_slice(&(raw_upgrade_request.len() as u32).to_be_bytes());
    prelude.extend_from_slice(raw_upgrade_request);
    send.write_all(&prelude)
        .await
        .map_err(|e| format!("preview video prelude write failed: {e}"))?;

    let mut resp_len_buf = [0u8; 4];
    recv.read_exact(&mut resp_len_buf)
        .await
        .map_err(|e| format!("preview video response length read failed: {e}"))?;
    let resp_len = u32::from_be_bytes(resp_len_buf) as usize;
    if resp_len == 0 || resp_len > 64 * 1024 {
        return Err("invalid preview video HTTP upgrade response".to_string());
    }
    let mut resp_head = vec![0u8; resp_len];
    recv.read_exact(&mut resp_head)
        .await
        .map_err(|e| format!("preview video response read failed: {e}"))?;

    tcp_write
        .write_all(&resp_head)
        .await
        .map_err(|e| format!("local preview video 101 write failed: {e}"))?;
    if !is_101_switching_protocols(&resp_head) {
        return Ok(());
    }

    let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel::<WsMessage>();

    // Forward outbound control frames (browser input + real acks + synthetic drop acks) over QUIC.
    let quic_writer = tokio::spawn(async move {
        while let Some(msg) = ctrl_rx.recv().await {
            if write_ctrl_ws_frame(&mut send, msg.opcode, &msg.payload)
                .await
                .is_err()
            {
                break;
            }
            if msg.opcode == WS_OP_CLOSE {
                break;
            }
        }
        let _ = send.finish();
    });

    // Read local browser WS frames and queue them for the QUIC control stream.
    let ctrl_tx_browser = ctrl_tx.clone();
    let browser_reader = tokio::spawn(async move {
        let mut pending_fragment = None;
        while let Ok(msg) = read_ws_message(&mut tcp_read, &mut pending_fragment).await {
            let is_close = msg.opcode == WS_OP_CLOSE;
            if ctrl_tx_browser.send(msg).is_err() || is_close {
                break;
            }
        }
    });

    // Dedicated reader task so `read_ctrl_server_event` is NEVER cancelled mid-frame by select!.
    let (ctrl_in_tx, mut ctrl_in_rx) = mpsc::unbounded_channel::<CtrlServerEvent>();
    let quic_reader = tokio::spawn(async move {
        while let Ok(Some(ev)) = read_ctrl_server_event(&mut recv).await {
            if ctrl_in_tx.send(ev).is_err() {
                break;
            }
        }
    });

    // Server -> Browser loop: combine cancel-safe control events, video datagrams, and expiry ticks.
    let mut last_delivered_frame_id: u32 = 0;
    let mut slots: BTreeMap<u32, ClientFrameSlot> = BTreeMap::new();
    let mut expiry_tick = tokio::time::interval(Duration::from_millis(40));
    expiry_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let send_synthetic_ack = |tx: &mpsc::UnboundedSender<WsMessage>| {
        let _ = tx.send(WsMessage {
            opcode: WS_OP_TEXT,
            payload: SYNTHETIC_ACK_JSON.to_vec(),
        });
    };

    loop {
        tokio::select! {
            ctrl_event = ctrl_in_rx.recv() => {
                match ctrl_event {
                    Some(CtrlServerEvent::WsFrame(msg)) => {
                        let is_close = msg.opcode == WS_OP_CLOSE;
                        if write_ws_frame(&mut tcp_write, msg.opcode, &msg.payload, false).await.is_err() || is_close {
                            break;
                        }
                    }
                    Some(CtrlServerEvent::VideoAnnounced { frame_id }) => {
                        if let Some(existing) = slots.get(&frame_id)
                            && existing.settled
                        {
                            continue;
                        }
                        if frame_id <= last_delivered_frame_id {
                            // Newer frame already delivered over datagrams before this announce
                            // arrived on the control stream; drop and ack to keep counts exact.
                            slots.insert(
                                frame_id,
                                ClientFrameSlot {
                                    reassembler: None,
                                    started_at: Instant::now(),
                                    settled: true,
                                },
                            );
                            metrics.record_dropped();
                            send_synthetic_ack(&ctrl_tx);
                            continue;
                        }
                        slots.entry(frame_id).or_insert_with(|| ClientFrameSlot {
                            reassembler: None,
                            started_at: Instant::now(),
                            settled: false,
                        });
                    }
                    None => break,
                }
            }
            maybe_dgram = dgram_rx.recv() => {
                let Some(dgram) = maybe_dgram else {
                    break;
                };
                let Some(parsed) = parse_video_datagram(&dgram) else {
                    continue;
                };
                let frame_id = parsed.frame_id;
                if frame_id <= last_delivered_frame_id {
                    continue;
                }
                let slot = slots.entry(frame_id).or_insert_with(|| ClientFrameSlot {
                    reassembler: None,
                    started_at: Instant::now(),
                    settled: false,
                });
                if slot.settled {
                    continue;
                }
                let reassembler = slot
                    .reassembler
                    .get_or_insert_with(|| FrameReassembler::new(&parsed));
                if let Some((jpeg_bytes, used_fec)) = reassembler.insert(&parsed) {
                    slot.settled = true;
                    slot.reassembler = None;
                    last_delivered_frame_id = frame_id;

                    // Drop any older unsettled frames immediately and keep server ack count exact.
                    let older_ids: Vec<u32> = slots
                        .range(..frame_id)
                        .filter_map(|(&id, s)| (!s.settled).then_some(id))
                        .collect();
                    for old_id in older_ids {
                        if let Some(old_slot) = slots.get_mut(&old_id) {
                            old_slot.settled = true;
                            old_slot.reassembler = None;
                            metrics.record_dropped();
                            send_synthetic_ack(&ctrl_tx);
                        }
                    }

                    // Deliver completed JPEG to local browser viewer.
                    if write_ws_frame(&mut tcp_write, WS_OP_BINARY, &jpeg_bytes, false).await.is_err() {
                        break;
                    }
                    metrics.record_delivered(jpeg_bytes.len(), used_fec);

                    // Bound slot map memory.
                    while slots.len() > MAX_REASSEMBLY_SLOTS {
                        if let Some((&oldest, _)) = slots.first_key_value() {
                            if oldest < frame_id {
                                slots.remove(&oldest);
                            } else {
                                break;
                            }
                        }
                    }
                }
            }
            _ = expiry_tick.tick() => {
                let now = Instant::now();
                let expired: Vec<u32> = slots
                    .iter()
                    .filter_map(|(&id, s)| {
                        (!s.settled && now.duration_since(s.started_at) >= VIDEO_FRAME_DEADLINE)
                            .then_some(id)
                    })
                    .collect();
                for id in expired {
                    if let Some(slot) = slots.get_mut(&id) {
                        slot.settled = true;
                        slot.reassembler = None;
                        metrics.record_dropped();
                        send_synthetic_ack(&ctrl_tx);
                    }
                }
            }
        }
    }

    quic_reader.abort();
    browser_reader.abort();
    quic_writer.abort();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xor_fec_recovers_single_lost_datagram_per_stripe() {
        let mut frame = vec![0u8; 9_500];
        for (i, b) in frame.iter_mut().enumerate() {
            *b = ((i * 37) ^ (i >> 3)) as u8;
        }
        let dgrams = encode_video_frame_datagrams(7, 42, &frame, 1140);
        assert!(dgrams.len() > 10);

        // Drop one data chunk from EVERY 4-chunk stripe (25% packet loss!) and shuffle order.
        let mut surviving: Vec<Bytes> = Vec::new();
        for (i, d) in dgrams.into_iter().enumerate() {
            // In each 5-packet stripe (4 data + 1 parity), drop data chunk index 1.
            if i % 5 == 1 {
                continue;
            }
            surviving.push(d);
        }
        surviving.reverse();

        let first = parse_video_datagram(&surviving[0]).unwrap();
        let mut reassembler = FrameReassembler::new(&first);
        let mut recovered = None;
        for d in &surviving {
            let parsed = parse_video_datagram(d).unwrap();
            if let Some(res) = reassembler.insert(&parsed) {
                recovered = Some(res);
                break;
            }
        }
        let (bytes, used_fec) = recovered.expect("XOR FEC should recover all lost chunks");
        assert!(used_fec);
        assert_eq!(bytes, frame);
    }
}
