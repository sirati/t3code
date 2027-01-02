//! Pooled and affiliated QUIC bidirectional stream channels (`STREAM_KIND_CHANNEL_POOL = 0x0A`).
//!
//! Shared identically by native `t3-quic/2` connections (`server.rs` / `client.rs`) and browser
//! WebTransport (`h3`) sessions (`webtransport.rs` / `webTransportQuic.ts`).

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot, watch};

use crate::client::{QuicRpcStreamEvent, SharedRpcEventCallback, drain_valid_utf8, emit_rpc_event};
use crate::http_proxy::{
    IO_CHUNK_BYTES, ParsedHttpHead, is_blocked_internal_proxy_path,
    is_stripped_internal_proxy_header, parse_http_head, parse_http_response_headers,
    read_http_head, read_next_http_chunk, response_has_no_body, sanitize_http_header_value,
};
use crate::semantic::{
    HEADER_CHANNEL_ID, HEADER_CHANNEL_PURPOSE, HEADER_CHANNEL_SCOPE, HEADER_RPC_LANE, RpcLane,
    SemanticMetricsAtomic,
};
use crate::server::UpstreamConnector;

/// Pooled and affiliated bidirectional channel stream kind (`0x0A`).
pub const STREAM_KIND_CHANNEL_POOL: u8 = 0x0A;
pub const CHANNEL_POOL_VERSION: u8 = 1;

pub const FRAME_REQ: u8 = 0x01;
pub const FRAME_CANCEL: u8 = 0x02;
pub const FRAME_CLOSE_CHANNEL: u8 = 0x03;

pub const RESP_HEAD: u8 = 0x81;
pub const RESP_CHUNK: u8 = 0x82;
pub const RESP_END: u8 = 0x83;
pub const RESP_ERR: u8 = 0x84;

pub const FLAG_CLAIM: u8 = 0x01;

pub const ERR_UPSTREAM: u8 = 0x01;
pub const ERR_CHANNEL_UNAFFILIATED: u8 = 0x02;
pub const ERR_INVALID_REQUEST: u8 = 0x03;
pub const ERR_CHANNEL_SCOPE_MISMATCH: u8 = 0x04;

pub const GLOBAL_CHANNEL_COUNT: u16 = 32;
pub const CHAT_CHANNEL_BASE: u16 = 32;
pub const DEFAULT_CHAT_POOL_SIZE: u16 = 512;
pub const CHAT_CHANNEL_END: u16 = CHAT_CHANNEL_BASE + DEFAULT_CHAT_POOL_SIZE;

pub const IDLE_UNAFFILIATION: Duration = Duration::from_secs(30);
pub const CLIENT_PROACTIVE_CLAIM: Duration = Duration::from_secs(25);

pub const MAX_CHANNEL_THREAD_ID_BYTES: usize = 256;
pub const MAX_CHANNEL_META_BYTES: usize = 64 * 1024;
pub const MAX_CHANNEL_BODY_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_CHANNEL_FRAME_BYTES: usize = MAX_CHANNEL_BODY_BYTES + MAX_CHANNEL_META_BYTES + 512;

const FRAME_HEADER_BYTES: usize = 10;
const WRITER_CTRL_CHANNEL_CAP: usize = 128;
const WRITER_DATA_CHANNEL_CAP: usize = 8;
const CLIENT_WRITER_CHANNEL_CAP: usize = 128;
const DEFAULT_CHANNEL_PRIORITY: i32 = 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChannelScope {
    Global,
    Chat,
}

impl ChannelScope {
    pub fn to_wire_byte(self) -> u8 {
        match self {
            Self::Global => 0x00,
            Self::Chat => 0x01,
        }
    }

    pub fn from_wire_byte(byte: u8) -> Option<Self> {
        match byte {
            0x00 => Some(Self::Global),
            0x01 => Some(Self::Chat),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Chat => "chat",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GlobalChannelPurpose {
    Control,
    Config,
    Shell,
    Reads,
    Telemetry,
}

impl GlobalChannelPurpose {
    pub fn to_wire_byte(self) -> u8 {
        match self {
            Self::Control => 0,
            Self::Config => 1,
            Self::Shell => 2,
            Self::Reads => 3,
            Self::Telemetry => 4,
        }
    }

    pub fn from_wire_byte(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Self::Control),
            1 => Some(Self::Config),
            2 => Some(Self::Shell),
            3 => Some(Self::Reads),
            4 => Some(Self::Telemetry),
            _ => None,
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "control" => Some(Self::Control),
            "config" => Some(Self::Config),
            "shell" => Some(Self::Shell),
            "reads" => Some(Self::Reads),
            "telemetry" => Some(Self::Telemetry),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Control => "control",
            Self::Config => "config",
            Self::Shell => "shell",
            Self::Reads => "reads",
            Self::Telemetry => "telemetry",
        }
    }

    pub fn priority(self) -> i32 {
        match self {
            Self::Control => 115,
            Self::Config => 100,
            Self::Shell => 95,
            Self::Reads => 60,
            Self::Telemetry => 35,
        }
    }

    pub fn to_rpc_lane(self) -> RpcLane {
        match self {
            Self::Control => RpcLane::RpcActions,
            Self::Config => RpcLane::RpcConfig,
            Self::Shell => RpcLane::RpcShell,
            Self::Reads => RpcLane::RpcReads,
            Self::Telemetry => RpcLane::RpcTelemetry,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChatChannelPurpose {
    Control,
    Stream,
    Ports,
    History,
}

impl ChatChannelPurpose {
    pub fn to_wire_byte(self) -> u8 {
        match self {
            Self::Control => 0,
            Self::Stream => 1,
            Self::Ports => 2,
            Self::History => 3,
        }
    }

    pub fn from_wire_byte(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Self::Control),
            1 => Some(Self::Stream),
            2 => Some(Self::Ports),
            3 => Some(Self::History),
            _ => None,
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "control" => Some(Self::Control),
            "stream" => Some(Self::Stream),
            "ports" => Some(Self::Ports),
            "history" => Some(Self::History),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Control => "control",
            Self::Stream => "stream",
            Self::Ports => "ports",
            Self::History => "history",
        }
    }

    pub fn priority(self) -> i32 {
        match self {
            Self::Control => 115,
            Self::Stream => 90,
            Self::Ports => 85,
            Self::History => 60,
        }
    }

    pub fn to_rpc_lane(self) -> RpcLane {
        match self {
            Self::Control => RpcLane::RpcActions,
            Self::Stream => RpcLane::RpcThread,
            Self::Ports => RpcLane::RpcTerminal,
            Self::History => RpcLane::RpcReads,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelAffiliation {
    Global {
        purpose: GlobalChannelPurpose,
    },
    Chat {
        purpose: ChatChannelPurpose,
        thread_id: String,
    },
}

impl ChannelAffiliation {
    pub fn scope(&self) -> ChannelScope {
        match self {
            Self::Global { .. } => ChannelScope::Global,
            Self::Chat { .. } => ChannelScope::Chat,
        }
    }

    pub fn purpose_str(&self) -> &'static str {
        match self {
            Self::Global { purpose } => purpose.as_str(),
            Self::Chat { purpose, .. } => purpose.as_str(),
        }
    }

    pub fn priority(&self) -> i32 {
        match self {
            Self::Global { purpose } => purpose.priority(),
            Self::Chat { purpose, .. } => purpose.priority(),
        }
    }

    pub fn to_rpc_lane(&self) -> RpcLane {
        match self {
            Self::Global { purpose } => purpose.to_rpc_lane(),
            Self::Chat { purpose, .. } => purpose.to_rpc_lane(),
        }
    }

    pub fn matches_channel_id(&self, channel_id: u16) -> bool {
        match self {
            Self::Global { .. } => channel_id < GLOBAL_CHANNEL_COUNT,
            Self::Chat { .. } => (CHAT_CHANNEL_BASE..CHAT_CHANNEL_END).contains(&channel_id),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuicChannelDispatch {
    pub channel_id: u16,
    pub scope: ChannelScope,
    pub purpose: String,
    #[serde(default)]
    pub thread_id: Option<String>,
    pub claim: bool,
    pub priority: i32,
}

impl QuicChannelDispatch {
    pub fn to_affiliation(&self) -> Result<ChannelAffiliation, String> {
        let affiliation = match self.scope {
            ChannelScope::Global => {
                if self
                    .thread_id
                    .as_deref()
                    .is_some_and(|tid| !tid.trim().is_empty())
                {
                    return Err("global channel dispatch must not include threadId".to_string());
                }
                let purpose = GlobalChannelPurpose::parse(&self.purpose)
                    .ok_or_else(|| format!("invalid global channel purpose: {}", self.purpose))?;
                ChannelAffiliation::Global { purpose }
            }
            ChannelScope::Chat => {
                let purpose = ChatChannelPurpose::parse(&self.purpose)
                    .ok_or_else(|| format!("invalid chat channel purpose: {}", self.purpose))?;
                let raw_tid = self
                    .thread_id
                    .as_deref()
                    .ok_or_else(|| "chat channel dispatch requires threadId".to_string())?;
                let trimmed = raw_tid.trim();
                if trimmed.is_empty() || trimmed.len() > MAX_CHANNEL_THREAD_ID_BYTES {
                    return Err("chat channel threadId length out of bounds".to_string());
                }
                ChannelAffiliation::Chat {
                    purpose,
                    thread_id: trimmed.to_string(),
                }
            }
        };
        if !affiliation.matches_channel_id(self.channel_id) {
            return Err(format!(
                "channelId {} does not match {:?} scope",
                self.channel_id, self.scope
            ));
        }
        Ok(affiliation)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ChannelReqMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    pub path: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedChannelReq {
    pub affiliation: Option<ChannelAffiliation>,
    pub meta: ChannelReqMeta,
    pub body: Vec<u8>,
}

pub fn encode_stream_open_prefix(channel_id: u16) -> [u8; 4] {
    let id = channel_id.to_be_bytes();
    [STREAM_KIND_CHANNEL_POOL, CHANNEL_POOL_VERSION, id[0], id[1]]
}

pub fn encode_frame(frame_type: u8, flags: u8, msg_id: u32, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(FRAME_HEADER_BYTES + payload.len());
    out.push(frame_type);
    out.push(flags);
    out.extend_from_slice(&msg_id.to_be_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

pub fn encode_req_frame(
    msg_id: u32,
    affiliation: Option<&ChannelAffiliation>,
    meta: &ChannelReqMeta,
    body: &[u8],
) -> Result<Vec<u8>, String> {
    if msg_id == 0 {
        return Err("msg_id must be non-zero".to_string());
    }
    let meta_bytes =
        serde_json::to_vec(meta).map_err(|e| format!("serialize channel request meta: {e}"))?;
    if meta_bytes.is_empty() || meta_bytes.len() > MAX_CHANNEL_META_BYTES {
        return Err("channel request metadata exceeds 64 KiB limit".to_string());
    }
    if body.len() > MAX_CHANNEL_BODY_BYTES {
        return Err("channel request body exceeds 16 MiB limit".to_string());
    }

    let claim_len = match affiliation {
        None => 0,
        Some(ChannelAffiliation::Global { .. }) => 4,
        Some(ChannelAffiliation::Chat { thread_id, .. }) => {
            if thread_id.is_empty() || thread_id.len() > MAX_CHANNEL_THREAD_ID_BYTES {
                return Err("chat thread_id length out of bounds".to_string());
            }
            4 + thread_id.len()
        }
    };
    let payload_len = claim_len + 4 + meta_bytes.len() + 4 + body.len();
    if payload_len > MAX_CHANNEL_FRAME_BYTES {
        return Err("channel request frame exceeds max frame size".to_string());
    }

    let mut out = Vec::with_capacity(FRAME_HEADER_BYTES + payload_len);
    out.push(FRAME_REQ);
    out.push(if affiliation.is_some() { FLAG_CLAIM } else { 0 });
    out.extend_from_slice(&msg_id.to_be_bytes());
    out.extend_from_slice(&(payload_len as u32).to_be_bytes());

    if let Some(aff) = affiliation {
        match aff {
            ChannelAffiliation::Global { purpose } => {
                out.push(ChannelScope::Global.to_wire_byte());
                out.push(purpose.to_wire_byte());
                out.extend_from_slice(&0u16.to_be_bytes());
            }
            ChannelAffiliation::Chat { purpose, thread_id } => {
                out.push(ChannelScope::Chat.to_wire_byte());
                out.push(purpose.to_wire_byte());
                out.extend_from_slice(&(thread_id.len() as u16).to_be_bytes());
                out.extend_from_slice(thread_id.as_bytes());
            }
        }
    }

    out.extend_from_slice(&(meta_bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(&meta_bytes);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(body);
    Ok(out)
}

pub fn decode_req_payload(flags: u8, payload: &[u8]) -> Result<DecodedChannelReq, String> {
    if (flags & !FLAG_CLAIM) != 0 {
        return Err(format!("unsupported FRAME_REQ flags: 0x{flags:02x}"));
    }
    let mut offset = 0usize;
    let affiliation = if (flags & FLAG_CLAIM) != 0 {
        if payload.len() < 4 {
            return Err("truncated affiliation header".to_string());
        }
        let scope = ChannelScope::from_wire_byte(payload[0])
            .ok_or_else(|| format!("invalid affiliation scope byte: 0x{:02x}", payload[0]))?;
        let purpose_byte = payload[1];
        let thread_id_len = u16::from_be_bytes([payload[2], payload[3]]) as usize;
        offset = 4;
        if payload.len() - offset < thread_id_len {
            return Err("truncated affiliation thread_id".to_string());
        }
        let thread_id_slice = &payload[offset..offset + thread_id_len];
        offset += thread_id_len;
        match scope {
            ChannelScope::Global => {
                if thread_id_len != 0 {
                    return Err("global affiliation must have empty thread_id".to_string());
                }
                let purpose = GlobalChannelPurpose::from_wire_byte(purpose_byte).ok_or_else(|| {
                    format!("invalid global purpose byte: 0x{purpose_byte:02x}")
                })?;
                Some(ChannelAffiliation::Global { purpose })
            }
            ChannelScope::Chat => {
                if thread_id_len == 0 || thread_id_len > MAX_CHANNEL_THREAD_ID_BYTES {
                    return Err("chat affiliation thread_id length out of bounds".to_string());
                }
                let purpose = ChatChannelPurpose::from_wire_byte(purpose_byte)
                    .ok_or_else(|| format!("invalid chat purpose byte: 0x{purpose_byte:02x}"))?;
                let thread_id = std::str::from_utf8(thread_id_slice)
                    .map_err(|_| "chat affiliation thread_id is not valid UTF-8".to_string())?;
                if thread_id.trim().is_empty() {
                    return Err("chat affiliation thread_id must not be whitespace".to_string());
                }
                Some(ChannelAffiliation::Chat {
                    purpose,
                    thread_id: thread_id.to_string(),
                })
            }
        }
    } else {
        None
    };

    if payload.len() - offset < 4 {
        return Err("truncated meta_len".to_string());
    }
    let meta_len = u32::from_be_bytes([
        payload[offset],
        payload[offset + 1],
        payload[offset + 2],
        payload[offset + 3],
    ]) as usize;
    offset += 4;
    if meta_len == 0 || meta_len > MAX_CHANNEL_META_BYTES || payload.len() - offset < meta_len {
        return Err("invalid meta_len".to_string());
    }
    let meta: ChannelReqMeta = serde_json::from_slice(&payload[offset..offset + meta_len])
        .map_err(|e| format!("invalid channel request meta JSON: {e}"))?;
    offset += meta_len;

    if payload.len() - offset < 4 {
        return Err("truncated body_len".to_string());
    }
    let body_len = u32::from_be_bytes([
        payload[offset],
        payload[offset + 1],
        payload[offset + 2],
        payload[offset + 3],
    ]) as usize;
    offset += 4;
    if body_len > MAX_CHANNEL_BODY_BYTES || payload.len() - offset != body_len {
        return Err("invalid body_len or trailing frame bytes".to_string());
    }
    let body = payload[offset..offset + body_len].to_vec();
    Ok(DecodedChannelReq {
        affiliation,
        meta,
        body,
    })
}

pub fn encode_cancel_frame(msg_id: u32) -> [u8; FRAME_HEADER_BYTES] {
    let mut out = [0u8; FRAME_HEADER_BYTES];
    out[0] = FRAME_CANCEL;
    out[2..6].copy_from_slice(&msg_id.to_be_bytes());
    out
}

pub fn encode_close_channel_frame() -> [u8; FRAME_HEADER_BYTES] {
    let mut out = [0u8; FRAME_HEADER_BYTES];
    out[0] = FRAME_CLOSE_CHANNEL;
    out
}

pub fn encode_resp_head_frame(
    msg_id: u32,
    status: u16,
    headers: &HashMap<String, String>,
) -> Vec<u8> {
    let headers_bytes = serde_json::to_vec(headers).unwrap_or_else(|_| b"{}".to_vec());
    let payload_len = 2 + 4 + headers_bytes.len();
    let mut out = Vec::with_capacity(FRAME_HEADER_BYTES + payload_len);
    out.push(RESP_HEAD);
    out.push(0);
    out.extend_from_slice(&msg_id.to_be_bytes());
    out.extend_from_slice(&(payload_len as u32).to_be_bytes());
    out.extend_from_slice(&status.to_be_bytes());
    out.extend_from_slice(&(headers_bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(&headers_bytes);
    out
}

pub fn encode_resp_chunk_frame(msg_id: u32, chunk: &[u8]) -> Vec<u8> {
    encode_frame(RESP_CHUNK, 0, msg_id, chunk)
}

pub fn encode_resp_end_frame(msg_id: u32) -> [u8; FRAME_HEADER_BYTES] {
    let mut out = [0u8; FRAME_HEADER_BYTES];
    out[0] = RESP_END;
    out[2..6].copy_from_slice(&msg_id.to_be_bytes());
    out
}

pub fn encode_resp_err_frame(
    msg_id: u32,
    err_code: u8,
    http_status: u16,
    message: &str,
) -> Vec<u8> {
    let msg_bytes = message.as_bytes();
    let payload_len = 1 + 2 + msg_bytes.len();
    let mut out = Vec::with_capacity(FRAME_HEADER_BYTES + payload_len);
    out.push(RESP_ERR);
    out.push(0);
    out.extend_from_slice(&msg_id.to_be_bytes());
    out.extend_from_slice(&(payload_len as u32).to_be_bytes());
    out.push(err_code);
    out.extend_from_slice(&http_status.to_be_bytes());
    out.extend_from_slice(msg_bytes);
    out
}

pub fn decode_resp_head_payload(payload: &[u8]) -> Result<(u16, HashMap<String, String>), String> {
    if payload.len() < 6 {
        return Err("truncated RESP_HEAD payload".to_string());
    }
    let status = u16::from_be_bytes([payload[0], payload[1]]);
    let headers_len = u32::from_be_bytes([payload[2], payload[3], payload[4], payload[5]]) as usize;
    if headers_len > MAX_CHANNEL_META_BYTES || payload.len() != 6 + headers_len {
        return Err("invalid RESP_HEAD headers_len".to_string());
    }
    let headers = if headers_len == 0 {
        HashMap::new()
    } else {
        serde_json::from_slice(&payload[6..])
            .map_err(|e| format!("invalid RESP_HEAD headers JSON: {e}"))?
    };
    Ok((status, headers))
}

pub fn decode_resp_err_payload(payload: &[u8]) -> Result<(u8, u16, String), String> {
    if payload.len() < 3 {
        return Err("truncated RESP_ERR payload".to_string());
    }
    let err_code = payload[0];
    let http_status = u16::from_be_bytes([payload[1], payload[2]]);
    let message = String::from_utf8_lossy(&payload[3..]).into_owned();
    Ok((err_code, http_status, message))
}

async fn read_frame_header(recv: &mut quinn::RecvStream) -> io::Result<Option<(u8, u8, u32, u32)>> {
    let mut header = [0u8; FRAME_HEADER_BYTES];
    match recv.read(&mut header[..1]).await {
        Ok(None) => return Ok(None),
        Ok(Some(0)) => return Ok(None),
        Ok(Some(_)) => {}
        Err(err) => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, err.to_string())),
    }
    recv.read_exact(&mut header[1..])
        .await
        .map_err(|err| io::Error::new(io::ErrorKind::UnexpectedEof, err.to_string()))?;
    let frame_type = header[0];
    let flags = header[1];
    let msg_id = u32::from_be_bytes([header[2], header[3], header[4], header[5]]);
    let payload_len = u32::from_be_bytes([header[6], header[7], header[8], header[9]]);
    Ok(Some((frame_type, flags, msg_id, payload_len)))
}

#[derive(Clone)]
struct CancelToken {
    tx: watch::Sender<bool>,
}

impl CancelToken {
    fn new() -> Self {
        let (tx, _rx) = watch::channel(false);
        Self { tx }
    }

    fn cancel(&self) {
        let _ = self.tx.send(true);
    }

    fn is_cancelled(&self) -> bool {
        *self.tx.borrow()
    }

    async fn cancelled(&self) {
        let mut rx = self.tx.subscribe();
        let _ = rx.wait_for(|v| *v).await;
    }
}

#[derive(Clone)]
enum ChannelClock {
    System { origin: std::time::Instant },
    #[cfg(test)]
    Mock(Arc<AtomicU64>),
}

impl ChannelClock {
    fn system() -> Self {
        Self::System {
            origin: std::time::Instant::now(),
        }
    }

    fn now_ms(&self) -> u64 {
        match self {
            Self::System { origin } => origin.elapsed().as_millis() as u64,
            #[cfg(test)]
            Self::Mock(ms) => ms.load(Ordering::Relaxed),
        }
    }
}

/// Snapshot of a pooled channel entry tracked on the server connection table.
///
/// Per-`msg_id` `in_flight_priorities` stay local to each stream task; entries are tagged with
/// `stream_gen` so stale stream teardown cannot clobber a replacement stream for the same
/// `channel_id`.
#[derive(Debug, Clone)]
pub struct ServerChannelSnapshot {
    pub stream_gen: u64,
    pub affiliation: Option<ChannelAffiliation>,
    pub last_activity_ms: u64,
    pub effective_priority: i32,
}

#[derive(Default)]
pub struct ConnectionChannelTable {
    next_stream_gen: AtomicU64,
    entries: std::sync::Mutex<HashMap<u16, ServerChannelSnapshot>>,
}

impl ConnectionChannelTable {
    pub fn new() -> Self {
        Self {
            next_stream_gen: AtomicU64::new(1),
            entries: std::sync::Mutex::new(HashMap::new()),
        }
    }

    pub fn allocate_stream_gen(&self) -> u64 {
        self.next_stream_gen.fetch_add(1, Ordering::Relaxed)
    }

    pub fn register_stream(
        &self,
        channel_id: u16,
        stream_gen: u64,
        now_ms: u64,
        effective_priority: i32,
    ) {
        if let Ok(mut guard) = self.entries.lock() {
            guard.insert(
                channel_id,
                ServerChannelSnapshot {
                    stream_gen,
                    affiliation: None,
                    last_activity_ms: now_ms,
                    effective_priority,
                },
            );
        }
    }

    pub fn update_entry(
        &self,
        channel_id: u16,
        stream_gen: u64,
        affiliation: Option<ChannelAffiliation>,
        last_activity_ms: u64,
        effective_priority: i32,
    ) {
        if let Ok(mut guard) = self.entries.lock()
            && let Some(entry) = guard.get_mut(&channel_id)
            && entry.stream_gen == stream_gen
        {
            entry.affiliation = affiliation;
            entry.last_activity_ms = last_activity_ms;
            entry.effective_priority = effective_priority;
        }
    }

    pub fn touch_activity(&self, channel_id: u16, stream_gen: u64, now_ms: u64) {
        if let Ok(mut guard) = self.entries.lock()
            && let Some(entry) = guard.get_mut(&channel_id)
            && entry.stream_gen == stream_gen
        {
            entry.last_activity_ms = now_ms;
        }
    }

    pub fn update_priority(&self, channel_id: u16, stream_gen: u64, effective_priority: i32) {
        if let Ok(mut guard) = self.entries.lock()
            && let Some(entry) = guard.get_mut(&channel_id)
            && entry.stream_gen == stream_gen
        {
            entry.effective_priority = effective_priority;
        }
    }

    pub fn remove_if_gen(&self, channel_id: u16, stream_gen: u64) {
        if let Ok(mut guard) = self.entries.lock()
            && guard
                .get(&channel_id)
                .is_some_and(|entry| entry.stream_gen == stream_gen)
        {
            guard.remove(&channel_id);
        }
    }

    pub fn snapshot(&self, channel_id: u16) -> Option<ServerChannelSnapshot> {
        self.entries
            .lock()
            .ok()
            .and_then(|guard| guard.get(&channel_id).cloned())
    }
}

struct StreamLocalState {
    affiliation: Option<ChannelAffiliation>,
    last_activity_ms: u64,
    in_flight_priorities: HashMap<u32, i32>,
}

impl StreamLocalState {
    fn effective_priority(&self) -> i32 {
        self.in_flight_priorities
            .values()
            .copied()
            .max()
            .or_else(|| self.affiliation.as_ref().map(ChannelAffiliation::priority))
            .unwrap_or(DEFAULT_CHANNEL_PRIORITY)
    }
}

struct ActiveServerMsg {
    cancel: CancelToken,
    handle: tokio::task::JoinHandle<()>,
}

struct OutboundFrame {
    bytes: Vec<u8>,
    touch_activity: bool,
}

struct ServerStreamTeardownGuard {
    channel_id: u16,
    stream_gen: u64,
    conn_table: Arc<ConnectionChannelTable>,
    stream_cancel: CancelToken,
    active_tasks: Arc<std::sync::Mutex<HashMap<u32, ActiveServerMsg>>>,
    writer_handle: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for ServerStreamTeardownGuard {
    fn drop(&mut self) {
        self.stream_cancel.cancel();
        if let Ok(mut guard) = self.active_tasks.lock() {
            for (_, task) in guard.drain() {
                task.cancel.cancel();
                task.handle.abort();
            }
        }
        if let Some(handle) = self.writer_handle.take() {
            handle.abort();
        }
        self.conn_table.remove_if_gen(self.channel_id, self.stream_gen);
    }
}

struct ServerMsgCleanupGuard {
    channel_id: u16,
    stream_gen: u64,
    msg_id: u32,
    local_state: Arc<std::sync::Mutex<StreamLocalState>>,
    conn_table: Arc<ConnectionChannelTable>,
    prio_tx: watch::Sender<i32>,
    active_tasks: Arc<std::sync::Mutex<HashMap<u32, ActiveServerMsg>>>,
}

impl Drop for ServerMsgCleanupGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.active_tasks.lock() {
            guard.remove(&self.msg_id);
        }
        let eff = if let Ok(mut state) = self.local_state.lock() {
            state.in_flight_priorities.remove(&self.msg_id);
            state.effective_priority()
        } else {
            DEFAULT_CHANNEL_PRIORITY
        };
        let _ = self.prio_tx.send(eff);
        self.conn_table
            .update_priority(self.channel_id, self.stream_gen, eff);
    }
}

fn is_allowed_http_method(method: &str) -> bool {
    matches!(
        method,
        "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS"
    )
}

fn sanitize_and_validate_channel_req_path(raw_path: &str) -> Option<String> {
    let clean = sanitize_http_header_value(raw_path);
    if !clean.starts_with('/') || clean.bytes().any(|b| b.is_ascii_whitespace()) {
        return None;
    }
    Some(clean)
}

struct UpstreamHttpHeadParams<'a> {
    method: &'a str,
    clean_path: &'a str,
    headers: &'a HashMap<String, String>,
    body_len: usize,
    upstream_addr: std::net::SocketAddr,
    channel_id: u16,
    affiliation: &'a ChannelAffiliation,
    peer_ip: std::net::IpAddr,
}

fn build_upstream_http_head(params: UpstreamHttpHeadParams<'_>) -> String {
    let UpstreamHttpHeadParams {
        method,
        clean_path,
        headers,
        body_len,
        upstream_addr,
        channel_id,
        affiliation,
        peer_ip,
    } = params;
    let mut has_host = false;
    let mut has_content_type = false;
    let mut head = format!("{method} {clean_path} HTTP/1.1\r\n");
    for (k, v) in headers {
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
            || lower == HEADER_RPC_LANE
            || lower.starts_with("x-t3-channel-")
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
    if method == "POST" && !has_content_type {
        head.push_str("Content-Type: application/ndjson\r\n");
    }
    head.push_str(&format!(
        "Content-Length: {body_len}\r\nConnection: close\r\nAccept-Encoding: identity\r\n{HEADER_RPC_LANE}: {}\r\n{HEADER_CHANNEL_ID}: {channel_id}\r\n{HEADER_CHANNEL_SCOPE}: {}\r\n{HEADER_CHANNEL_PURPOSE}: {}\r\nX-T3-Quic-Proxy: 1\r\nX-Forwarded-For: {peer_ip}\r\n\r\n",
        affiliation.to_rpc_lane().as_str(),
        affiliation.scope().as_str(),
        affiliation.purpose_str()
    ));
    head
}

async fn send_cancellable(
    tx: &mpsc::Sender<OutboundFrame>,
    frame: OutboundFrame,
    msg_cancel: &CancelToken,
    stream_cancel: &CancelToken,
) -> bool {
    tokio::select! {
        biased;
        _ = msg_cancel.cancelled() => false,
        _ = stream_cancel.cancelled() => false,
        res = tx.send(frame) => res.is_ok(),
    }
}

async fn send_ctrl_from_recv_loop(
    ctrl_tx: &mpsc::Sender<OutboundFrame>,
    frame: OutboundFrame,
    stream_cancel: &CancelToken,
) -> bool {
    tokio::select! {
        biased;
        _ = stream_cancel.cancelled() => false,
        res = ctrl_tx.send(frame) => res.is_ok(),
    }
}

struct UpstreamMsgParams {
    channel_id: u16,
    stream_gen: u64,
    msg_id: u32,
    method: String,
    clean_path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
    affiliation: ChannelAffiliation,
    peer_ip: std::net::IpAddr,
    upstream_connector: UpstreamConnector,
    ctrl_tx: mpsc::Sender<OutboundFrame>,
    data_tx: mpsc::Sender<OutboundFrame>,
    msg_cancel: CancelToken,
    stream_cancel: CancelToken,
    local_state: Arc<std::sync::Mutex<StreamLocalState>>,
    conn_table: Arc<ConnectionChannelTable>,
    prio_tx: watch::Sender<i32>,
    active_tasks: Arc<std::sync::Mutex<HashMap<u32, ActiveServerMsg>>>,
}

async fn run_server_channel_msg(params: UpstreamMsgParams) {
    let _cleanup = ServerMsgCleanupGuard {
        channel_id: params.channel_id,
        stream_gen: params.stream_gen,
        msg_id: params.msg_id,
        local_state: params.local_state,
        conn_table: params.conn_table,
        prio_tx: params.prio_tx,
        active_tasks: params.active_tasks,
    };

    let (mut tcp, upstream_addr) = tokio::select! {
        biased;
        _ = params.msg_cancel.cancelled() => return,
        _ = params.stream_cancel.cancelled() => return,
        res = params.upstream_connector.connect() => match res {
            Ok(pair) => pair,
            Err(err) => {
                let _ = send_cancellable(
                    &params.ctrl_tx,
                    OutboundFrame {
                        bytes: encode_resp_err_frame(
                            params.msg_id,
                            ERR_UPSTREAM,
                            502,
                            &format!("upstream connect failed: {err}"),
                        ),
                        touch_activity: false,
                    },
                    &params.msg_cancel,
                    &params.stream_cancel,
                )
                .await;
                return;
            }
        }
    };
    let _ = tcp.set_nodelay(true);

    let head = build_upstream_http_head(UpstreamHttpHeadParams {
        method: &params.method,
        clean_path: &params.clean_path,
        headers: &params.headers,
        body_len: params.body.len(),
        upstream_addr,
        channel_id: params.channel_id,
        affiliation: &params.affiliation,
        peer_ip: params.peer_ip,
    });

    let write_res = tokio::select! {
        biased;
        _ = params.msg_cancel.cancelled() => return,
        _ = params.stream_cancel.cancelled() => return,
        res = async {
            tcp.write_all(head.as_bytes()).await?;
            if !params.body.is_empty() {
                tcp.write_all(&params.body).await?;
            }
            tcp.flush().await
        } => res,
    };
    if let Err(err) = write_res {
        let _ = send_cancellable(
            &params.ctrl_tx,
            OutboundFrame {
                bytes: encode_resp_err_frame(
                    params.msg_id,
                    ERR_UPSTREAM,
                    502,
                    &format!("upstream write failed: {err}"),
                ),
                touch_activity: false,
            },
            &params.msg_cancel,
            &params.stream_cancel,
        )
        .await;
        return;
    }

    let mut reader = BufReader::with_capacity(IO_CHUNK_BYTES, tcp);
    let raw_resp_head = tokio::select! {
        biased;
        _ = params.msg_cancel.cancelled() => return,
        _ = params.stream_cancel.cancelled() => return,
        res = read_http_head(&mut reader) => match res {
            Ok(Some(h)) => h,
            _ => {
                let _ = send_cancellable(
                    &params.ctrl_tx,
                    OutboundFrame {
                        bytes: encode_resp_err_frame(
                            params.msg_id,
                            ERR_UPSTREAM,
                            502,
                            "upstream closed before HTTP response head",
                        ),
                        touch_activity: false,
                    },
                    &params.msg_cancel,
                    &params.stream_cancel,
                )
                .await;
                return;
            }
        }
    };
    let Some(parsed_resp) = parse_http_head(raw_resp_head.clone(), false) else {
        let _ = send_cancellable(
            &params.ctrl_tx,
            OutboundFrame {
                bytes: encode_resp_err_frame(
                    params.msg_id,
                    ERR_UPSTREAM,
                    502,
                    "invalid upstream HTTP response head",
                ),
                touch_activity: false,
            },
            &params.msg_cancel,
            &params.stream_cancel,
        )
        .await;
        return;
    };

    let status = parsed_resp.status_code.unwrap_or(502);
    let resp_headers = parse_http_response_headers(&raw_resp_head);
    if !send_cancellable(
        &params.ctrl_tx,
        OutboundFrame {
            bytes: encode_resp_head_frame(params.msg_id, status, &resp_headers),
            touch_activity: true,
        },
        &params.msg_cancel,
        &params.stream_cancel,
    )
    .await
    {
        return;
    }

    let mut sent_any_chunk = false;
    let body_ok = forward_pooled_body_chunks(
        params.msg_id,
        &mut reader,
        &parsed_resp,
        &params.method,
        &params.data_tx,
        &params.msg_cancel,
        &params.stream_cancel,
        &mut sent_any_chunk,
    )
    .await;

    if params.msg_cancel.is_cancelled() || params.stream_cancel.is_cancelled() {
        return;
    }

    // Preserve per-msg_id ordering: once chunks were queued on data_tx, queue RESP_END / RESP_ERR
    // on data_tx too so it never overtakes buffered RESP_CHUNK frames under biased polling.
    let final_tx = if sent_any_chunk {
        &params.data_tx
    } else {
        &params.ctrl_tx
    };
    match body_ok {
        Ok(()) => {
            let _ = send_cancellable(
                final_tx,
                OutboundFrame {
                    bytes: encode_resp_end_frame(params.msg_id).to_vec(),
                    touch_activity: true,
                },
                &params.msg_cancel,
                &params.stream_cancel,
            )
            .await;
        }
        Err(err) => {
            let _ = send_cancellable(
                final_tx,
                OutboundFrame {
                    bytes: encode_resp_err_frame(
                        params.msg_id,
                        ERR_UPSTREAM,
                        502,
                        &format!("upstream body read failed: {err}"),
                    ),
                    touch_activity: false,
                },
                &params.msg_cancel,
                &params.stream_cancel,
            )
            .await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn forward_pooled_body_chunks(
    msg_id: u32,
    reader: &mut BufReader<tokio::net::TcpStream>,
    parsed_resp: &ParsedHttpHead,
    req_method: &str,
    data_tx: &mpsc::Sender<OutboundFrame>,
    msg_cancel: &CancelToken,
    stream_cancel: &CancelToken,
    sent_any_chunk: &mut bool,
) -> io::Result<()> {
    let status = parsed_resp.status_code.unwrap_or(502);
    if response_has_no_body(Some(req_method), Some(status)) {
        return Ok(());
    }

    if parsed_resp.is_chunked {
        loop {
            let next_chunk = tokio::select! {
                biased;
                _ = msg_cancel.cancelled() => return Ok(()),
                _ = stream_cancel.cancelled() => return Ok(()),
                res = read_next_http_chunk(reader) => res,
            };
            match next_chunk {
                Ok(Some(data)) => {
                    for slice in data.chunks(IO_CHUNK_BYTES) {
                        if slice.is_empty() {
                            continue;
                        }
                        *sent_any_chunk = true;
                        if !send_cancellable(
                            data_tx,
                            OutboundFrame {
                                bytes: encode_resp_chunk_frame(msg_id, slice),
                                touch_activity: true,
                            },
                            msg_cancel,
                            stream_cancel,
                        )
                        .await
                        {
                            return Ok(());
                        }
                    }
                }
                Ok(None) => return Ok(()),
                Err(err) => return Err(err),
            }
        }
    }

    if let Some(mut remaining) = parsed_resp.content_length {
        let mut buf = vec![0u8; IO_CHUNK_BYTES];
        while remaining > 0 {
            let to_read = (remaining as usize).min(buf.len());
            let read_res = tokio::select! {
                biased;
                _ = msg_cancel.cancelled() => return Ok(()),
                _ = stream_cancel.cancelled() => return Ok(()),
                res = reader.read(&mut buf[..to_read]) => res,
            };
            match read_res {
                Ok(0) => return Ok(()),
                Ok(n) => {
                    remaining -= n as u64;
                    *sent_any_chunk = true;
                    if !send_cancellable(
                        data_tx,
                        OutboundFrame {
                            bytes: encode_resp_chunk_frame(msg_id, &buf[..n]),
                            touch_activity: true,
                        },
                        msg_cancel,
                        stream_cancel,
                    )
                    .await
                    {
                        return Ok(());
                    }
                }
                Err(err) => return Err(err),
            }
        }
        return Ok(());
    }

    let mut buf = vec![0u8; IO_CHUNK_BYTES];
    loop {
        let read_res = tokio::select! {
            biased;
            _ = msg_cancel.cancelled() => return Ok(()),
            _ = stream_cancel.cancelled() => return Ok(()),
            res = reader.read(&mut buf) => res,
        };
        match read_res {
            Ok(0) => return Ok(()),
            Ok(n) => {
                *sent_any_chunk = true;
                if !send_cancellable(
                    data_tx,
                    OutboundFrame {
                        bytes: encode_resp_chunk_frame(msg_id, &buf[..n]),
                        touch_activity: true,
                    },
                    msg_cancel,
                    stream_cancel,
                )
                .await
                {
                    return Ok(());
                }
            }
            Err(err) => return Err(err),
        }
    }
}

/// Server-side handler for `STREAM_KIND_CHANNEL_POOL (0x0A)`, shared by native QUIC (`server.rs`)
/// and WebTransport (`webtransport.rs`).
///
/// The leading `STREAM_KIND_CHANNEL_POOL` byte has already been read by the caller.
pub async fn handle_server_channel_pool_stream(
    send: quinn::SendStream,
    recv: quinn::RecvStream,
    conn_table: Arc<ConnectionChannelTable>,
    upstream_connector: UpstreamConnector,
    peer_ip: std::net::IpAddr,
) {
    handle_server_channel_pool_stream_with_clock(
        send,
        recv,
        conn_table,
        upstream_connector,
        peer_ip,
        ChannelClock::system(),
    )
    .await;
}

async fn handle_server_channel_pool_stream_with_clock(
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    conn_table: Arc<ConnectionChannelTable>,
    upstream_connector: UpstreamConnector,
    peer_ip: std::net::IpAddr,
    clock: ChannelClock,
) {
    let mut prefix = [0u8; 3];
    if recv.read_exact(&mut prefix).await.is_err() {
        let _ = send.finish();
        return;
    }
    let version = prefix[0];
    let channel_id = u16::from_be_bytes([prefix[1], prefix[2]]);
    if version != CHANNEL_POOL_VERSION {
        let _ = send.reset(1u32.into());
        return;
    }

    let stream_gen = conn_table.allocate_stream_gen();
    let now_ms = clock.now_ms();
    conn_table.register_stream(channel_id, stream_gen, now_ms, DEFAULT_CHANNEL_PRIORITY);

    let local_state = Arc::new(std::sync::Mutex::new(StreamLocalState {
        affiliation: None,
        last_activity_ms: now_ms,
        in_flight_priorities: HashMap::new(),
    }));
    let active_tasks: Arc<std::sync::Mutex<HashMap<u32, ActiveServerMsg>>> =
        Arc::new(std::sync::Mutex::new(HashMap::new()));
    let stream_cancel = CancelToken::new();

    let mut teardown_guard = ServerStreamTeardownGuard {
        channel_id,
        stream_gen,
        conn_table: Arc::clone(&conn_table),
        stream_cancel: stream_cancel.clone(),
        active_tasks: Arc::clone(&active_tasks),
        writer_handle: None,
    };

    let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<OutboundFrame>(WRITER_CTRL_CHANNEL_CAP);
    let (data_tx, mut data_rx) = mpsc::channel::<OutboundFrame>(WRITER_DATA_CHANNEL_CAP);
    let (prio_tx, mut prio_rx) = watch::channel::<i32>(DEFAULT_CHANNEL_PRIORITY);

    let writer_cancel = stream_cancel.clone();
    let writer_state = Arc::clone(&local_state);
    let writer_table = Arc::clone(&conn_table);
    let writer_clock = clock.clone();
    let writer_handle = tokio::spawn(async move {
        let _ = send.set_priority(*prio_rx.borrow_and_update());
        let mut reset_on_exit = false;
        loop {
            if prio_rx.has_changed().unwrap_or(false) {
                let p = *prio_rx.borrow_and_update();
                let _ = send.set_priority(p);
            }
            let frame = tokio::select! {
                biased;
                _ = writer_cancel.cancelled() => {
                    reset_on_exit = true;
                    break;
                }
                _ = send.stopped() => {
                    writer_cancel.cancel();
                    break;
                }
                changed = prio_rx.changed() => {
                    if changed.is_ok() {
                        let p = *prio_rx.borrow_and_update();
                        let _ = send.set_priority(p);
                    }
                    continue;
                }
                maybe_ctrl = ctrl_rx.recv() => match maybe_ctrl {
                    Some(frame) => frame,
                    None => break,
                },
                maybe_data = data_rx.recv() => match maybe_data {
                    Some(frame) => frame,
                    None => break,
                },
            };

            if prio_rx.has_changed().unwrap_or(false) {
                let p = *prio_rx.borrow_and_update();
                let _ = send.set_priority(p);
            }
            if frame.touch_activity {
                let activity_now_ms = writer_clock.now_ms();
                if let Ok(mut state) = writer_state.lock() {
                    state.last_activity_ms = activity_now_ms;
                }
                writer_table.touch_activity(channel_id, stream_gen, activity_now_ms);
            }
            let write_ok = tokio::select! {
                biased;
                _ = writer_cancel.cancelled() => {
                    reset_on_exit = true;
                    false
                }
                res = send.write_all(&frame.bytes) => res.is_ok(),
            };
            if !write_ok {
                writer_cancel.cancel();
                break;
            }
        }
        if reset_on_exit {
            let _ = send.reset(0u32.into());
        } else {
            let _ = send.finish();
        }
    });
    teardown_guard.writer_handle = Some(writer_handle);

    loop {
        let header = tokio::select! {
            biased;
            _ = stream_cancel.cancelled() => break,
            res = read_frame_header(&mut recv) => match res {
                Ok(Some(hdr)) => hdr,
                Ok(None) | Err(_) => break,
            }
        };
        let (frame_type, flags, msg_id, payload_len) = header;
        let payload_len = payload_len as usize;
        if payload_len > MAX_CHANNEL_FRAME_BYTES {
            break;
        }
        let mut payload = vec![0u8; payload_len];
        if payload_len > 0 {
            let read_ok = tokio::select! {
                biased;
                _ = stream_cancel.cancelled() => false,
                res = recv.read_exact(&mut payload) => res.is_ok(),
            };
            if !read_ok {
                break;
            }
        }

        match frame_type {
            FRAME_REQ => {
                if msg_id == 0 {
                    if !send_ctrl_from_recv_loop(
                        &ctrl_tx,
                        OutboundFrame {
                            bytes: encode_resp_err_frame(
                                0,
                                ERR_INVALID_REQUEST,
                                400,
                                "msg_id must be non-zero",
                            ),
                            touch_activity: false,
                        },
                        &stream_cancel,
                    )
                    .await
                    {
                        break;
                    }
                    continue;
                }

                let decoded = match decode_req_payload(flags, &payload) {
                    Ok(d) => d,
                    Err(err) => {
                        if !send_ctrl_from_recv_loop(
                            &ctrl_tx,
                            OutboundFrame {
                                bytes: encode_resp_err_frame(msg_id, ERR_INVALID_REQUEST, 400, &err),
                                touch_activity: false,
                            },
                            &stream_cancel,
                        )
                        .await
                        {
                            break;
                        }
                        continue;
                    }
                };

                let method = decoded
                    .meta
                    .method
                    .as_deref()
                    .unwrap_or("POST")
                    .trim()
                    .to_ascii_uppercase();
                let Some(clean_path) = sanitize_and_validate_channel_req_path(&decoded.meta.path)
                else {
                    if !send_ctrl_from_recv_loop(
                        &ctrl_tx,
                        OutboundFrame {
                            bytes: encode_resp_err_frame(
                                msg_id,
                                ERR_INVALID_REQUEST,
                                400,
                                "invalid request path",
                            ),
                            touch_activity: false,
                        },
                        &stream_cancel,
                    )
                    .await
                    {
                        break;
                    }
                    continue;
                };
                if is_blocked_internal_proxy_path(&clean_path) {
                    if !send_ctrl_from_recv_loop(
                        &ctrl_tx,
                        OutboundFrame {
                            bytes: encode_resp_err_frame(
                                msg_id,
                                ERR_INVALID_REQUEST,
                                403,
                                "forbidden internal path",
                            ),
                            touch_activity: false,
                        },
                        &stream_cancel,
                    )
                    .await
                    {
                        break;
                    }
                    continue;
                }
                if !is_allowed_http_method(&method) {
                    if !send_ctrl_from_recv_loop(
                        &ctrl_tx,
                        OutboundFrame {
                            bytes: encode_resp_err_frame(
                                msg_id,
                                ERR_INVALID_REQUEST,
                                400,
                                "disallowed HTTP method",
                            ),
                            touch_activity: false,
                        },
                        &stream_cancel,
                    )
                    .await
                    {
                        break;
                    }
                    continue;
                }

                // Reject duplicate active msg_id BEFORE mutating affiliation or in_flight_priorities
                // so a buggy duplicate never erases the live request's priority entry.
                let duplicate = active_tasks
                    .lock()
                    .map(|guard| guard.contains_key(&msg_id))
                    .unwrap_or(false);
                if duplicate {
                    if !send_ctrl_from_recv_loop(
                        &ctrl_tx,
                        OutboundFrame {
                            bytes: encode_resp_err_frame(
                                msg_id,
                                ERR_INVALID_REQUEST,
                                400,
                                "duplicate active msg_id",
                            ),
                            touch_activity: false,
                        },
                        &stream_cancel,
                    )
                    .await
                    {
                        break;
                    }
                    continue;
                }

                // Validate claim / affiliation / 30s idle expiry STRICTLY BEFORE dialing upstream.
                let req_now_ms = clock.now_ms();
                let idle_limit_ms = IDLE_UNAFFILIATION.as_millis() as u64;
                let affiliation_outcome: Result<(ChannelAffiliation, i32), (u8, u16, &'static str)> = {
                    let mut state = match local_state.lock() {
                        Ok(guard) => guard,
                        Err(_) => break,
                    };
                    if let Some(new_aff) = decoded.affiliation {
                        if !new_aff.matches_channel_id(channel_id) {
                            Err((
                                ERR_CHANNEL_SCOPE_MISMATCH,
                                400,
                                "channel scope mismatch for channelId",
                            ))
                        } else {
                            state.affiliation = Some(new_aff.clone());
                            state.last_activity_ms = req_now_ms;
                            state.in_flight_priorities.insert(msg_id, new_aff.priority());
                            let eff = state.effective_priority();
                            conn_table.update_entry(
                                channel_id,
                                stream_gen,
                                Some(new_aff.clone()),
                                req_now_ms,
                                eff,
                            );
                            Ok((new_aff, eff))
                        }
                    } else {
                        match state.affiliation.as_ref() {
                            None => Err((ERR_CHANNEL_UNAFFILIATED, 0, "channel is unaffiliated")),
                            Some(ChannelAffiliation::Chat { .. })
                                if req_now_ms.saturating_sub(state.last_activity_ms)
                                    >= idle_limit_ms =>
                            {
                                state.affiliation = None;
                                let eff = state.effective_priority();
                                conn_table.update_entry(
                                    channel_id,
                                    stream_gen,
                                    None,
                                    state.last_activity_ms,
                                    eff,
                                );
                                Err((
                                    ERR_CHANNEL_UNAFFILIATED,
                                    0,
                                    "channel affiliation expired after 30s idle",
                                ))
                            }
                            Some(existing) => {
                                let aff = existing.clone();
                                state.last_activity_ms = req_now_ms;
                                state.in_flight_priorities.insert(msg_id, aff.priority());
                                let eff = state.effective_priority();
                                conn_table.update_entry(
                                    channel_id,
                                    stream_gen,
                                    Some(aff.clone()),
                                    req_now_ms,
                                    eff,
                                );
                                Ok((aff, eff))
                            }
                        }
                    }
                };

                let (resolved_aff, effective_priority) = match affiliation_outcome {
                    Ok(pair) => pair,
                    Err((err_code, http_status, message)) => {
                        if !send_ctrl_from_recv_loop(
                            &ctrl_tx,
                            OutboundFrame {
                                bytes: encode_resp_err_frame(
                                    msg_id,
                                    err_code,
                                    http_status,
                                    message,
                                ),
                                touch_activity: false,
                            },
                            &stream_cancel,
                        )
                        .await
                        {
                            break;
                        }
                        continue;
                    }
                };

                let _ = prio_tx.send(effective_priority);

                let msg_cancel = CancelToken::new();
                let task_cancel = msg_cancel.clone();
                let params = UpstreamMsgParams {
                    channel_id,
                    stream_gen,
                    msg_id,
                    method,
                    clean_path,
                    headers: decoded.meta.headers,
                    body: decoded.body,
                    affiliation: resolved_aff,
                    peer_ip,
                    upstream_connector: upstream_connector.clone(),
                    ctrl_tx: ctrl_tx.clone(),
                    data_tx: data_tx.clone(),
                    msg_cancel: task_cancel,
                    stream_cancel: stream_cancel.clone(),
                    local_state: Arc::clone(&local_state),
                    conn_table: Arc::clone(&conn_table),
                    prio_tx: prio_tx.clone(),
                    active_tasks: Arc::clone(&active_tasks),
                };
                if let Ok(mut guard) = active_tasks.lock() {
                    let handle = tokio::spawn(run_server_channel_msg(params));
                    guard.insert(
                        msg_id,
                        ActiveServerMsg {
                            cancel: msg_cancel,
                            handle,
                        },
                    );
                }
            }
            FRAME_CANCEL => {
                if let Ok(mut guard) = active_tasks.lock()
                    && let Some(task) = guard.remove(&msg_id)
                {
                    task.cancel.cancel();
                }
            }
            FRAME_CLOSE_CHANNEL => {
                break;
            }
            _ => {
                break;
            }
        }
    }

    stream_cancel.cancel();
    drop(ctrl_tx);
    drop(data_tx);
    if let Some(mut handle) = teardown_guard.writer_handle.take()
        && tokio::time::timeout(Duration::from_millis(250), &mut handle)
            .await
            .is_err()
    {
        handle.abort();
    }
}

// ============================================================================
// Client-side multiplexed pooled channel (`ClientPooledChannel`)
// ============================================================================

pub(crate) type SessionPooledChannelMap =
    Arc<std::sync::Mutex<HashMap<u16, Arc<ClientPooledChannel>>>>;

pub(crate) type ActivePooledRequestMap =
    Arc<std::sync::Mutex<HashMap<u64, (Arc<ClientPooledChannel>, u32)>>>;

#[derive(Debug)]
pub(crate) enum PooledSendError {
    /// Deterministic local request error (e.g. oversized body/meta); the channel stays healthy.
    Local(String),
    /// Channel/transport failure; the caller should evict this channel and reopen if retrying.
    Transport(String),
}

impl PooledSendError {
    pub(crate) fn into_message(self) -> String {
        match self {
            Self::Local(msg) | Self::Transport(msg) => msg,
        }
    }
}

struct PendingPooledRequest {
    stream_id: u64,
    lane: RpcLane,
    pending_utf8: Vec<u8>,
    /// Set to `true` only once the serialized writer finishes writing `FRAME_REQ` onto QUIC.
    /// Uncommitted entries still awaiting `send_request` never emit `QuicRpcStreamEvent::Error`
    /// on channel teardown so callers can safely retry without leaking stale stream events.
    committed: bool,
}

enum ClientWriterCmd {
    SendReq {
        msg_id: u32,
        claim_requested: bool,
        affiliation: ChannelAffiliation,
        path: String,
        headers: HashMap<String, String>,
        body: Vec<u8>,
        lane: RpcLane,
        reply: oneshot::Sender<Result<(), PooledSendError>>,
    },
    Cancel {
        msg_id: u32,
    },
    Close,
}

const CLIENT_CLOSE_FLUSH_TIMEOUT: Duration = Duration::from_millis(100);

pub(crate) struct ClientPooledChannel {
    next_msg_id: AtomicU32,
    writer_tx: mpsc::Sender<ClientWriterCmd>,
    pending: Arc<std::sync::Mutex<HashMap<u32, PendingPooledRequest>>>,
    active_pooled_requests: ActivePooledRequestMap,
    metrics: Arc<SemanticMetricsAtomic>,
    callback: SharedRpcEventCallback,
    closed: std::sync::atomic::AtomicBool,
    cancel: CancelToken,
}

impl ClientPooledChannel {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn(
        channel_id: u16,
        mut send: quinn::SendStream,
        mut recv: quinn::RecvStream,
        conn: quinn::Connection,
        tunnel_key: String,
        session_channels: SessionPooledChannelMap,
        active_pooled_requests: ActivePooledRequestMap,
        metrics: Arc<SemanticMetricsAtomic>,
        callback: SharedRpcEventCallback,
    ) -> Arc<Self> {
        let (writer_tx, mut writer_rx) = mpsc::channel::<ClientWriterCmd>(CLIENT_WRITER_CHANNEL_CAP);
        let pending: Arc<std::sync::Mutex<HashMap<u32, PendingPooledRequest>>> =
            Arc::new(std::sync::Mutex::new(HashMap::new()));
        let cancel = CancelToken::new();

        let channel = Arc::new(Self {
            next_msg_id: AtomicU32::new(1),
            writer_tx,
            pending: Arc::clone(&pending),
            active_pooled_requests: Arc::clone(&active_pooled_requests),
            metrics: Arc::clone(&metrics),
            callback: Arc::clone(&callback),
            closed: std::sync::atomic::AtomicBool::new(false),
            cancel: cancel.clone(),
        });

        // Serialized per-channel writer tracking last_sent_affiliation and last_sent_at right
        // before wire write (eliminates async reordering races between pool.acquire and send).
        let writer_cancel = cancel.clone();
        let writer_metrics = Arc::clone(&metrics);
        let writer_pending = Arc::clone(&pending);
        tokio::spawn(async move {
            let mut prefix_written = false;
            let mut last_sent_affiliation: Option<ChannelAffiliation> = None;
            let mut last_sent_at: Option<tokio::time::Instant> = None;

            loop {
                let cmd = tokio::select! {
                    biased;
                    _ = writer_cancel.cancelled() => break,
                    maybe_cmd = writer_rx.recv() => match maybe_cmd {
                        Some(cmd) => cmd,
                        None => break,
                    },
                };

                match cmd {
                    ClientWriterCmd::SendReq {
                        msg_id,
                        claim_requested,
                        affiliation,
                        path,
                        headers,
                        body,
                        lane,
                        reply,
                    } => {
                        let now = tokio::time::Instant::now();
                        let idle_reclaim = matches!(affiliation, ChannelAffiliation::Chat { .. })
                            && last_sent_at
                                .is_some_and(|t| now.duration_since(t) >= CLIENT_PROACTIVE_CLAIM);
                        let must_claim = !prefix_written
                            || claim_requested
                            || last_sent_affiliation.as_ref() != Some(&affiliation)
                            || idle_reclaim;

                        let meta = ChannelReqMeta {
                            method: Some("POST".to_string()),
                            path,
                            headers,
                        };
                        let frame = match encode_req_frame(
                            msg_id,
                            if must_claim { Some(&affiliation) } else { None },
                            &meta,
                            &body,
                        ) {
                            Ok(bytes) => bytes,
                            Err(err) => {
                                let _ = reply.send(Err(PooledSendError::Local(err)));
                                continue;
                            }
                        };

                        let _ = send.set_priority(affiliation.priority());
                        let write_res = if !prefix_written {
                            let prefix = encode_stream_open_prefix(channel_id);
                            let mut coalesced = Vec::with_capacity(prefix.len() + frame.len());
                            coalesced.extend_from_slice(&prefix);
                            coalesced.extend_from_slice(&frame);
                            let len = coalesced.len() as u64;
                            match send.write_all(&coalesced).await {
                                Ok(()) => {
                                    prefix_written = true;
                                    Ok(len)
                                }
                                Err(err) => Err(err),
                            }
                        } else {
                            let len = frame.len() as u64;
                            send.write_all(&frame).await.map(|()| len)
                        };

                        match write_res {
                            Ok(written) => {
                                last_sent_affiliation = Some(affiliation);
                                last_sent_at = Some(now);
                                if let Ok(mut guard) = writer_pending.lock()
                                    && let Some(entry) = guard.get_mut(&msg_id)
                                {
                                    entry.committed = true;
                                }
                                writer_metrics.record_rpc_bytes(lane, written, 0);
                                let _ = reply.send(Ok(()));
                            }
                            Err(err) => {
                                let _ = reply.send(Err(PooledSendError::Transport(format!(
                                    "pooled channel write failed: {err}"
                                ))));
                                writer_cancel.cancel();
                                break;
                            }
                        }
                    }
                    ClientWriterCmd::Cancel { msg_id } => {
                        if prefix_written {
                            let frame = encode_cancel_frame(msg_id);
                            if send.write_all(&frame).await.is_err() {
                                writer_cancel.cancel();
                                break;
                            }
                        }
                    }
                    ClientWriterCmd::Close => {
                        if prefix_written {
                            let frame = encode_close_channel_frame();
                            let _ = tokio::time::timeout(
                                CLIENT_CLOSE_FLUSH_TIMEOUT,
                                send.write_all(&frame),
                            )
                            .await;
                            let _ = send.finish();
                        } else {
                            let _ = send.reset(0u32.into());
                        }
                        writer_cancel.cancel();
                        break;
                    }
                }
            }
            let _ = send.finish();
        });

        // Background per-channel response demuxer.
        let reader_channel = Arc::clone(&channel);
        tokio::spawn(async move {
            let failure_reason: String = loop {
                let header = tokio::select! {
                    biased;
                    _ = reader_channel.cancel.cancelled() => {
                        break "pooled QUIC channel closed".to_string();
                    }
                    res = read_frame_header(&mut recv) => match res {
                        Ok(Some(hdr)) => hdr,
                        Ok(None) => break "pooled QUIC channel closed by peer".to_string(),
                        Err(err) => break err.to_string(),
                    }
                };
                let (frame_type, _flags, msg_id, payload_len) = header;
                let payload_len = payload_len as usize;
                if payload_len > MAX_CHANNEL_FRAME_BYTES {
                    break "pooled channel response frame exceeded max size".to_string();
                }
                let mut payload = vec![0u8; payload_len];
                if payload_len > 0 {
                    let read_res = tokio::select! {
                        biased;
                        _ = reader_channel.cancel.cancelled() => {
                            break "pooled QUIC channel closed".to_string();
                        }
                        res = recv.read_exact(&mut payload) => res,
                    };
                    if let Err(err) = read_res {
                        break err.to_string();
                    }
                }

                let wire_bytes = (FRAME_HEADER_BYTES + payload_len) as u64;
                match frame_type {
                    RESP_HEAD => {
                        let Ok((status, headers)) = decode_resp_head_payload(&payload) else {
                            break "malformed RESP_HEAD payload".to_string();
                        };
                        let maybe_entry = reader_channel
                            .pending
                            .lock()
                            .ok()
                            .and_then(|guard| guard.get(&msg_id).map(|e| (e.stream_id, e.lane)));
                        if let Some((stream_id, lane)) = maybe_entry {
                            reader_channel.metrics.record_rpc_bytes(lane, 0, wire_bytes);
                            emit_rpc_event(
                                &reader_channel.callback,
                                QuicRpcStreamEvent::Open {
                                    stream_id,
                                    status,
                                    headers,
                                },
                            );
                        }
                    }
                    RESP_CHUNK => {
                        let emitted = reader_channel.pending.lock().ok().and_then(|mut guard| {
                            let entry = guard.get_mut(&msg_id)?;
                            entry.pending_utf8.extend_from_slice(&payload);
                            let text = drain_valid_utf8(&mut entry.pending_utf8);
                            Some((entry.stream_id, entry.lane, text))
                        });
                        if let Some((stream_id, lane, maybe_text)) = emitted {
                            reader_channel.metrics.record_rpc_bytes(lane, 0, wire_bytes);
                            if let Some(data) = maybe_text {
                                emit_rpc_event(
                                    &reader_channel.callback,
                                    QuicRpcStreamEvent::Data { stream_id, data },
                                );
                            }
                        }
                    }
                    RESP_END => {
                        let removed = reader_channel
                            .pending
                            .lock()
                            .ok()
                            .and_then(|mut guard| guard.remove(&msg_id));
                        if let Some(entry) = removed {
                            if let Ok(mut active) = reader_channel.active_pooled_requests.lock() {
                                active.remove(&entry.stream_id);
                            }
                            reader_channel.metrics.record_rpc_bytes(entry.lane, 0, wire_bytes);
                            reader_channel.metrics.record_rpc_stream_close(entry.lane);
                            if !entry.pending_utf8.is_empty() {
                                let tail =
                                    String::from_utf8_lossy(&entry.pending_utf8).into_owned();
                                emit_rpc_event(
                                    &reader_channel.callback,
                                    QuicRpcStreamEvent::Data {
                                        stream_id: entry.stream_id,
                                        data: tail,
                                    },
                                );
                            }
                            emit_rpc_event(
                                &reader_channel.callback,
                                QuicRpcStreamEvent::End {
                                    stream_id: entry.stream_id,
                                },
                            );
                        }
                    }
                    RESP_ERR => {
                        let Ok((err_code, http_status, message)) = decode_resp_err_payload(&payload)
                        else {
                            break "malformed RESP_ERR payload".to_string();
                        };
                        let removed = reader_channel
                            .pending
                            .lock()
                            .ok()
                            .and_then(|mut guard| guard.remove(&msg_id));
                        if let Some(entry) = removed {
                            if let Ok(mut active) = reader_channel.active_pooled_requests.lock() {
                                active.remove(&entry.stream_id);
                            }
                            reader_channel.metrics.record_rpc_bytes(entry.lane, 0, wire_bytes);
                            reader_channel.metrics.record_rpc_stream_close(entry.lane);
                            emit_rpc_event(
                                &reader_channel.callback,
                                QuicRpcStreamEvent::Error {
                                    stream_id: entry.stream_id,
                                    error: message,
                                    status: if http_status > 0 {
                                        Some(http_status)
                                    } else {
                                        None
                                    },
                                    reclaim_required: if err_code == ERR_CHANNEL_UNAFFILIATED {
                                        Some(true)
                                    } else {
                                        None
                                    },
                                },
                            );
                        }
                    }
                    _ => break format!("unknown channel response frame type: 0x{frame_type:02x}"),
                }
            };

            reader_channel.cancel.cancel();
            evict_pooled_channel(&session_channels, channel_id, &reader_channel);
            reader_channel.fail_all_pending(&failure_reason);

            if conn.close_reason().is_some() {
                emit_rpc_event(
                    &reader_channel.callback,
                    QuicRpcStreamEvent::TunnelClosed {
                        tunnel_key,
                        error: Some(failure_reason),
                    },
                );
            }
        });

        channel
    }

    pub(crate) fn is_alive(&self) -> bool {
        !self.closed.load(Ordering::Acquire)
            && !self.cancel.is_cancelled()
            && !self.writer_tx.is_closed()
    }

    fn allocate_msg_id(&self) -> u32 {
        loop {
            let id = self.next_msg_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn send_request(
        self: &Arc<Self>,
        stream_id: u64,
        lane: RpcLane,
        claim_requested: bool,
        affiliation: ChannelAffiliation,
        path: String,
        headers: HashMap<String, String>,
        body: Vec<u8>,
    ) -> Result<(), PooledSendError> {
        if !self.is_alive() {
            return Err(PooledSendError::Transport(
                "pooled QUIC channel is closed".to_string(),
            ));
        }
        let msg_id = self.allocate_msg_id();

        self.metrics.record_rpc_stream_open(lane);
        if let Ok(mut guard) = self.pending.lock() {
            guard.insert(
                msg_id,
                PendingPooledRequest {
                    stream_id,
                    lane,
                    pending_utf8: Vec::new(),
                    committed: false,
                },
            );
        }
        if let Ok(mut active) = self.active_pooled_requests.lock() {
            active.insert(stream_id, (Arc::clone(self), msg_id));
        }

        let (reply_tx, reply_rx) = oneshot::channel();
        let send_res = self
            .writer_tx
            .send(ClientWriterCmd::SendReq {
                msg_id,
                claim_requested,
                affiliation,
                path,
                headers,
                body,
                lane,
                reply: reply_tx,
            })
            .await;

        let outcome = match send_res {
            Ok(()) => reply_rx.await.unwrap_or_else(|_| {
                Err(PooledSendError::Transport(
                    "pooled channel writer dropped".to_string(),
                ))
            }),
            Err(_) => Err(PooledSendError::Transport(
                "pooled channel writer closed".to_string(),
            )),
        };

        if let Err(err) = outcome {
            let removed = self
                .pending
                .lock()
                .ok()
                .and_then(|mut guard| guard.remove(&msg_id));
            if let Some(entry) = removed {
                if let Ok(mut active) = self.active_pooled_requests.lock() {
                    active.remove(&entry.stream_id);
                }
                self.metrics.record_rpc_stream_close(entry.lane);
            }
            return Err(err);
        }
        Ok(())
    }

    pub(crate) fn cancel_request(&self, msg_id: u32) {
        let removed = self
            .pending
            .lock()
            .ok()
            .and_then(|mut guard| guard.remove(&msg_id));
        if let Some(entry) = removed {
            if let Ok(mut active) = self.active_pooled_requests.lock() {
                active.remove(&entry.stream_id);
            }
            self.metrics.record_rpc_stream_close(entry.lane);
            if self
                .writer_tx
                .try_send(ClientWriterCmd::Cancel { msg_id })
                .is_err()
            {
                let tx = self.writer_tx.clone();
                tokio::spawn(async move {
                    let _ = tx.send(ClientWriterCmd::Cancel { msg_id }).await;
                });
            }
        }
    }

    pub(crate) fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        self.fail_all_pending("pooled QUIC channel closed");
        // Let the writer flush FRAME_CLOSE_CHANNEL (bounded by CLIENT_CLOSE_FLUSH_TIMEOUT)
        // before cancelling; if the writer channel is full or closed, cancel immediately.
        if self.writer_tx.try_send(ClientWriterCmd::Close).is_err() {
            self.cancel.cancel();
        }
    }

    fn fail_all_pending(&self, reason: &str) {
        let drained: Vec<PendingPooledRequest> = self
            .pending
            .lock()
            .map(|mut guard| guard.drain().map(|(_, v)| v).collect())
            .unwrap_or_default();
        if drained.is_empty() {
            return;
        }
        if let Ok(mut active) = self.active_pooled_requests.lock() {
            for entry in &drained {
                active.remove(&entry.stream_id);
            }
        }
        for entry in drained {
            self.metrics.record_rpc_stream_close(entry.lane);
            if entry.committed {
                emit_rpc_event(
                    &self.callback,
                    QuicRpcStreamEvent::Error {
                        stream_id: entry.stream_id,
                        error: reason.to_string(),
                        status: None,
                        reclaim_required: None,
                    },
                );
            }
        }
    }
}

pub(crate) fn evict_pooled_channel(
    map: &SessionPooledChannelMap,
    channel_id: u16,
    target: &Arc<ClientPooledChannel>,
) {
    if let Ok(mut guard) = map.lock()
        && guard
            .get(&channel_id)
            .is_some_and(|existing| Arc::ptr_eq(existing, target))
    {
        guard.remove(&channel_id);
    }
}

pub(crate) fn shutdown_pooled_channels(map: &SessionPooledChannelMap) {
    let channels: Vec<Arc<ClientPooledChannel>> = map
        .lock()
        .map(|mut guard| guard.drain().map(|(_, ch)| ch).collect())
        .unwrap_or_default();
    for ch in channels {
        ch.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use crate::client::{QuicClientManager, QuicRpcStreamOpenRequest, TunnelEnsureRequest};
    use crate::redundancy::RedundancyMode;
    use crate::server::start_quic_server;
    use crate::tls::{decode_fingerprint_hex, load_or_create_server_identity};
    use crate::transport::{
        DEFAULT_ALPN, build_endpoint_config, build_interactive_client_config,
        build_interactive_client_tls, build_interactive_server_config, default_crypto_provider,
    };

    async fn loopback_quic_pair() -> (quinn::Connection, quinn::Connection, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let identity = load_or_create_server_identity(dir.path()).unwrap();
        let wt_certs =
            crate::tls::WebTransportCertManager::load_or_create(dir.path(), default_crypto_provider())
                .unwrap();
        let server_cfg =
            build_interactive_server_config(&identity, wt_certs, DEFAULT_ALPN).unwrap();
        let server_ep = quinn::Endpoint::server(server_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let server_addr = server_ep.local_addr().unwrap();

        let fp = decode_fingerprint_hex(&identity.fingerprint_sha256).unwrap();
        let client_tls = build_interactive_client_tls(fp, DEFAULT_ALPN).unwrap();
        let client_cfg = build_interactive_client_config(client_tls).unwrap();
        let mut client_ep =
            quinn::Endpoint::new(build_endpoint_config(), None, std::net::UdpSocket::bind("127.0.0.1:0").unwrap(), quinn::default_runtime().unwrap())
                .unwrap();
        client_ep.set_default_client_config(client_cfg);

        let (client_conn, server_conn) = tokio::join!(
            async {
                client_ep
                    .connect(server_addr, "t3-quic.local")
                    .unwrap()
                    .await
                    .unwrap()
            },
            async { server_ep.accept().await.unwrap().await.unwrap() }
        );
        (client_conn, server_conn, dir)
    }

    async fn read_one_server_frame(recv: &mut quinn::RecvStream) -> (u8, u8, u32, Vec<u8>) {
        let (frame_type, flags, msg_id, payload_len) =
            read_frame_header(recv).await.unwrap().expect("expected frame");
        let mut payload = vec![0u8; payload_len as usize];
        if payload_len > 0 {
            recv.read_exact(&mut payload).await.unwrap();
        }
        (frame_type, flags, msg_id, payload)
    }

    #[test]
    fn frame_codec_roundtrips_and_rejects_malformed_inputs() {
        let mut headers = HashMap::new();
        headers.insert("authorization".to_string(), "Bearer tok".to_string());
        let meta = ChannelReqMeta {
            method: Some("POST".to_string()),
            path: "/api/rpc/quic?orchestrationProtocol=2".to_string(),
            headers: headers.clone(),
        };

        // Global claim roundtrip
        let global_aff = ChannelAffiliation::Global {
            purpose: GlobalChannelPurpose::Control,
        };
        let encoded_global = encode_req_frame(7, Some(&global_aff), &meta, b"{\"a\":1}\n").unwrap();
        assert_eq!(encoded_global[0], FRAME_REQ);
        assert_eq!(encoded_global[1], FLAG_CLAIM);
        assert_eq!(u32::from_be_bytes(encoded_global[2..6].try_into().unwrap()), 7);
        let decoded_global = decode_req_payload(encoded_global[1], &encoded_global[10..]).unwrap();
        assert_eq!(decoded_global.affiliation, Some(global_aff));
        assert_eq!(decoded_global.meta, meta);
        assert_eq!(decoded_global.body, b"{\"a\":1}\n");

        // Chat claim roundtrip
        let chat_aff = ChannelAffiliation::Chat {
            purpose: ChatChannelPurpose::History,
            thread_id: "thread-abc-🚀".to_string(),
        };
        let encoded_chat = encode_req_frame(8, Some(&chat_aff), &meta, b"body").unwrap();
        let decoded_chat = decode_req_payload(encoded_chat[1], &encoded_chat[10..]).unwrap();
        assert_eq!(decoded_chat.affiliation, Some(chat_aff));
        assert_eq!(decoded_chat.body, b"body");

        // Hot reuse without FLAG_CLAIM
        let encoded_hot = encode_req_frame(9, None, &meta, b"").unwrap();
        assert_eq!(encoded_hot[1], 0);
        let decoded_hot = decode_req_payload(0, &encoded_hot[10..]).unwrap();
        assert_eq!(decoded_hot.affiliation, None);
        assert!(decoded_hot.body.is_empty());

        // Cancel / close / response frames
        let cancel = encode_cancel_frame(42);
        assert_eq!(cancel[0], FRAME_CANCEL);
        assert_eq!(u32::from_be_bytes(cancel[2..6].try_into().unwrap()), 42);
        assert_eq!(u32::from_be_bytes(cancel[6..10].try_into().unwrap()), 0);

        let close = encode_close_channel_frame();
        assert_eq!(close[0], FRAME_CLOSE_CHANNEL);

        let head = encode_resp_head_frame(5, 200, &headers);
        assert_eq!(head[0], RESP_HEAD);
        let (status, parsed_headers) = decode_resp_head_payload(&head[10..]).unwrap();
        assert_eq!(status, 200);
        assert_eq!(parsed_headers, headers);

        let err_frame = encode_resp_err_frame(6, ERR_CHANNEL_UNAFFILIATED, 0, "expired");
        assert_eq!(err_frame[0], RESP_ERR);
        let (code, http_status, msg) = decode_resp_err_payload(&err_frame[10..]).unwrap();
        assert_eq!((code, http_status, msg.as_str()), (ERR_CHANNEL_UNAFFILIATED, 0, "expired"));

        // Reject unsupported flags, trailing bytes, invalid scope/thread_id combos
        assert!(decode_req_payload(0x02, &encoded_hot[10..]).is_err());
        let mut with_trailing = encoded_hot[10..].to_vec();
        with_trailing.push(0xFF);
        assert!(decode_req_payload(0, &with_trailing).is_err());

        // Global with non-empty thread_id
        let mut bad_global = vec![0x00, 0x00, 0x00, 0x01, b'x'];
        bad_global.extend_from_slice(&encoded_hot[10..]);
        assert!(decode_req_payload(FLAG_CLAIM, &bad_global).is_err());

        // Chat with empty thread_id
        let mut bad_chat_empty = vec![0x01, 0x00, 0x00, 0x00];
        bad_chat_empty.extend_from_slice(&encoded_hot[10..]);
        assert!(decode_req_payload(FLAG_CLAIM, &bad_chat_empty).is_err());

        // Chat with oversized thread_id (> 256)
        let big_tid = "t".repeat(MAX_CHANNEL_THREAD_ID_BYTES + 1);
        assert!(
            encode_req_frame(
                10,
                Some(&ChannelAffiliation::Chat {
                    purpose: ChatChannelPurpose::Control,
                    thread_id: big_tid,
                }),
                &meta,
                b"",
            )
            .is_err()
        );

        // Scope mismatch on QuicChannelDispatch
        let bad_dispatch = QuicChannelDispatch {
            channel_id: 0,
            scope: ChannelScope::Chat,
            purpose: "control".to_string(),
            thread_id: Some("t-1".to_string()),
            claim: true,
            priority: 115,
        };
        assert!(bad_dispatch.to_affiliation().is_err());

        // Path & header sanitization
        assert!(sanitize_and_validate_channel_req_path("/api/rpc/quic HTTP/1.1").is_none());
        assert!(sanitize_and_validate_channel_req_path("relative/path").is_none());
        let mut spoofed = HashMap::new();
        spoofed.insert("x-t3-channel-id".to_string(), "999".to_string());
        spoofed.insert("x-t3-channel-scope".to_string(), "global".to_string());
        spoofed.insert("x-t3-rpc-lane".to_string(), "rpc-actions".to_string());
        spoofed.insert("authorization".to_string(), "Bearer ok".to_string());
        let built = build_upstream_http_head(UpstreamHttpHeadParams {
            method: "GET",
            clean_path: "/api/test",
            headers: &spoofed,
            body_len: 0,
            upstream_addr: "127.0.0.1:3773".parse().unwrap(),
            channel_id: 32,
            affiliation: &ChannelAffiliation::Chat {
                purpose: ChatChannelPurpose::History,
                thread_id: "t-1".to_string(),
            },
            peer_ip: "100.64.0.9".parse().unwrap(),
        });
        assert!(!built.contains("999"));
        assert!(!built.contains("Content-Type: application/ndjson"));
        assert!(built.contains("x-t3-channel-id: 32\r\n"));
        assert!(built.contains("x-t3-channel-scope: chat\r\n"));
        assert!(built.contains("x-t3-channel-purpose: history\r\n"));
        assert!(built.contains("x-t3-rpc-lane: rpc-reads\r\n"));
        assert!(built.contains("X-T3-Quic-Proxy: 1\r\n"));
        assert!(built.contains("X-Forwarded-For: 100.64.0.9\r\n"));
    }

    #[tokio::test]
    async fn server_enforces_30s_idle_unaffiliation_pre_dispatch_and_scope_checks() {
        let mock_clock_ms = Arc::new(AtomicU64::new(10_000));
        let upstream_hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&upstream_hits);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let _upstream_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut sock);
                    let Ok(Some(raw_head)) = read_http_head(&mut reader).await else {
                        return;
                    };
                    let head_text = String::from_utf8_lossy(&raw_head).into_owned();
                    let parsed = parse_http_head(raw_head, true).unwrap();
                    let body_len = parsed.content_length.unwrap_or(0) as usize;
                    let mut body = vec![0u8; body_len];
                    if body_len > 0 {
                        let _ = reader.read_exact(&mut body).await;
                    }
                    let resp_body = format!(
                        "scope={} purpose={} id={}",
                        head_text
                            .lines()
                            .find(|l| l.to_ascii_lowercase().starts_with("x-t3-channel-scope:"))
                            .unwrap_or(""),
                        head_text
                            .lines()
                            .find(|l| l.to_ascii_lowercase().starts_with("x-t3-channel-purpose:"))
                            .unwrap_or(""),
                        head_text
                            .lines()
                            .find(|l| l.to_ascii_lowercase().starts_with("x-t3-channel-id:"))
                            .unwrap_or(""),
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let (_up_tx, up_rx) = watch::channel(upstream_addr);
        let (_det_tx, det_rx) = watch::channel(false);
        let (_shut_tx, shut_rx) = watch::channel(false);
        let connector = UpstreamConnector::new(up_rx, det_rx, shut_rx);
        let conn_table = Arc::new(ConnectionChannelTable::new());

        let (client_conn, server_conn, _dir) = loopback_quic_pair().await;

        let srv_table = Arc::clone(&conn_table);
        let srv_connector = connector.clone();
        let srv_clock = Arc::clone(&mock_clock_ms);
        let _accept_task = tokio::spawn(async move {
            while let Ok((send, mut recv)) = server_conn.accept_bi().await {
                let mut kind = [0u8; 1];
                if recv.read_exact(&mut kind).await.is_ok() && kind[0] == STREAM_KIND_CHANNEL_POOL {
                    let t = Arc::clone(&srv_table);
                    let c = srv_connector.clone();
                    let clk = ChannelClock::Mock(Arc::clone(&srv_clock));
                    let peer_ip = server_conn.remote_address().ip();
                    tokio::spawn(async move {
                        handle_server_channel_pool_stream_with_clock(
                            send, recv, t, c, peer_ip, clk,
                        )
                        .await;
                    });
                }
            }
        });

        let meta = ChannelReqMeta {
            method: Some("POST".to_string()),
            path: "/api/rpc/quic".to_string(),
            headers: HashMap::new(),
        };

        // Open chat channel 32.
        let (mut send, mut recv) = client_conn.open_bi().await.unwrap();
        send.write_all(&encode_stream_open_prefix(32)).await.unwrap();

        // 1. Unclaimed request -> ERR_CHANNEL_UNAFFILIATED before upstream connect.
        let unclaimed = encode_req_frame(1, None, &meta, b"{}").unwrap();
        send.write_all(&unclaimed).await.unwrap();
        let (ft, _, mid, payload) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_ERR, 1));
        let (err_code, _, _) = decode_resp_err_payload(&payload).unwrap();
        assert_eq!(err_code, ERR_CHANNEL_UNAFFILIATED);
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 0);

        // 2. Scope mismatch (Global affiliation on chat channel 32) -> ERR_CHANNEL_SCOPE_MISMATCH.
        let wrong_scope = encode_req_frame(
            2,
            Some(&ChannelAffiliation::Global {
                purpose: GlobalChannelPurpose::Control,
            }),
            &meta,
            b"{}",
        )
        .unwrap();
        send.write_all(&wrong_scope).await.unwrap();
        let (ft, _, mid, payload) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_ERR, 2));
        let (err_code, _, _) = decode_resp_err_payload(&payload).unwrap();
        assert_eq!(err_code, ERR_CHANNEL_SCOPE_MISMATCH);
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 0);

        // 3. Valid claim -> succeeds, upstream hit = 1.
        let chat_aff = ChannelAffiliation::Chat {
            purpose: ChatChannelPurpose::History,
            thread_id: "thread-A".to_string(),
        };
        send.write_all(&encode_req_frame(3, Some(&chat_aff), &meta, b"{}").unwrap())
            .await
            .unwrap();
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_HEAD, 3));
        let (ft, _, mid, chunk) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_CHUNK, 3));
        let chunk_str = String::from_utf8(chunk).unwrap();
        assert!(chunk_str.contains("x-t3-channel-scope: chat"));
        assert!(chunk_str.contains("x-t3-channel-purpose: history"));
        assert!(chunk_str.contains("x-t3-channel-id: 32"));
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_END, 3));
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 1);

        // 4. Advance 20s (< 30s): hot reuse without FLAG_CLAIM succeeds.
        mock_clock_ms.fetch_add(20_000, Ordering::SeqCst);
        send.write_all(&encode_req_frame(4, None, &meta, b"{}").unwrap())
            .await
            .unwrap();
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_HEAD, 4));
        let _ = read_one_server_frame(&mut recv).await; // chunk
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_END, 4));
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 2);

        // 5. Advance 30s (>= 30s): FLAG_CLAIM == 0 returns ERR_CHANNEL_UNAFFILIATED pre-dispatch!
        mock_clock_ms.fetch_add(30_000, Ordering::SeqCst);
        send.write_all(&encode_req_frame(5, None, &meta, b"{}").unwrap())
            .await
            .unwrap();
        let (ft, _, mid, payload) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_ERR, 5));
        let (err_code, _, _) = decode_resp_err_payload(&payload).unwrap();
        assert_eq!(err_code, ERR_CHANNEL_UNAFFILIATED);
        assert_eq!(
            upstream_hits.load(Ordering::SeqCst),
            2,
            "zero bytes may reach upstream on ERR_CHANNEL_UNAFFILIATED"
        );

        // 6. Re-claim on the same stream succeeds immediately.
        send.write_all(&encode_req_frame(6, Some(&chat_aff), &meta, b"{}").unwrap())
            .await
            .unwrap();
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_HEAD, 6));
        let _ = read_one_server_frame(&mut recv).await;
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_END, 6));
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 3);

        // 7. Global channel 0 does NOT expire after 60s idle.
        let (mut g_send, mut g_recv) = client_conn.open_bi().await.unwrap();
        g_send.write_all(&encode_stream_open_prefix(0)).await.unwrap();
        g_send
            .write_all(
                &encode_req_frame(
                    1,
                    Some(&ChannelAffiliation::Global {
                        purpose: GlobalChannelPurpose::Control,
                    }),
                    &meta,
                    b"{}",
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let (ft, _, _, _) = read_one_server_frame(&mut g_recv).await;
        assert_eq!(ft, RESP_HEAD);
        let _ = read_one_server_frame(&mut g_recv).await;
        let (ft, _, _, _) = read_one_server_frame(&mut g_recv).await;
        assert_eq!(ft, RESP_END);

        mock_clock_ms.fetch_add(60_000, Ordering::SeqCst);
        g_send
            .write_all(&encode_req_frame(2, None, &meta, b"{}").unwrap())
            .await
            .unwrap();
        let (ft, _, mid, _) = read_one_server_frame(&mut g_recv).await;
        assert_eq!((ft, mid), (RESP_HEAD, 2));
        let _ = read_one_server_frame(&mut g_recv).await;
        let (ft, _, mid, _) = read_one_server_frame(&mut g_recv).await;
        assert_eq!((ft, mid), (RESP_END, 2));
    }

    #[tokio::test]
    async fn priority_anti_inversion_cancel_teardown_and_stream_gen_isolation() {
        let (release_ctrl_tx, release_ctrl_rx) = oneshot::channel::<()>();
        let release_ctrl_rx = Arc::new(tokio::sync::Mutex::new(Some(release_ctrl_rx)));
        let (cancel_observed_tx, cancel_observed_rx) = oneshot::channel::<()>();
        let cancel_observed_tx = Arc::new(tokio::sync::Mutex::new(Some(cancel_observed_tx)));
        let (teardown_observed_tx, teardown_observed_rx) = oneshot::channel::<()>();
        let teardown_observed_tx = Arc::new(tokio::sync::Mutex::new(Some(teardown_observed_tx)));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let _upstream_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let rel_rx = Arc::clone(&release_ctrl_rx);
                let cancel_tx = Arc::clone(&cancel_observed_tx);
                let tear_tx = Arc::clone(&teardown_observed_tx);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut sock);
                    let Ok(Some(raw_head)) = read_http_head(&mut reader).await else {
                        return;
                    };
                    let head_text = String::from_utf8_lossy(&raw_head).into_owned();
                    let first_line = head_text.lines().next().unwrap_or("");
                    if first_line.contains("mode=slow-control") {
                        let _ = sock
                            .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\npart1\r\n")
                            .await;
                        let _ = sock.flush().await;
                        if let Some(rx) = rel_rx.lock().await.take() {
                            let _ = rx.await;
                        }
                        let _ = sock.write_all(b"5\r\npart2\r\n0\r\n\r\n").await;
                    } else if first_line.contains("mode=fast-history") {
                        let _ = sock
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\n\r\nhistory")
                            .await;
                    } else if first_line.contains("mode=stall-cancel") {
                        let _ = sock
                            .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nhold\r\n")
                            .await;
                        let _ = sock.flush().await;
                        let mut buf = [0u8; 16];
                        let _ = sock.read(&mut buf).await;
                        if let Some(tx) = cancel_tx.lock().await.take() {
                            let _ = tx.send(());
                        }
                    } else if first_line.contains("mode=stall-teardown") {
                        let _ = sock
                            .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nwait\r\n")
                            .await;
                        let _ = sock.flush().await;
                        let mut buf = [0u8; 16];
                        let _ = sock.read(&mut buf).await;
                        if let Some(tx) = tear_tx.lock().await.take() {
                            let _ = tx.send(());
                        }
                    }
                });
            }
        });

        let (_up_tx, up_rx) = watch::channel(upstream_addr);
        let (_det_tx, det_rx) = watch::channel(false);
        let (_shut_tx, shut_rx) = watch::channel(false);
        let connector = UpstreamConnector::new(up_rx, det_rx, shut_rx);
        let conn_table = Arc::new(ConnectionChannelTable::new());

        let (client_conn, server_conn, _dir) = loopback_quic_pair().await;

        let srv_table = Arc::clone(&conn_table);
        let srv_connector = connector.clone();
        let _accept_task = tokio::spawn(async move {
            while let Ok((send, mut recv)) = server_conn.accept_bi().await {
                let mut kind = [0u8; 1];
                if recv.read_exact(&mut kind).await.is_ok() && kind[0] == STREAM_KIND_CHANNEL_POOL {
                    let t = Arc::clone(&srv_table);
                    let c = srv_connector.clone();
                    let peer_ip = server_conn.remote_address().ip();
                    tokio::spawn(async move {
                        handle_server_channel_pool_stream(send, recv, t, c, peer_ip).await;
                    });
                }
            }
        });

        // 1. Overlapping responses + max-of-in-flight priority anti-inversion on channel 32.
        let (mut send, mut recv) = client_conn.open_bi().await.unwrap();
        send.write_all(&encode_stream_open_prefix(32)).await.unwrap();

        let ctrl_req = encode_req_frame(
            1,
            Some(&ChannelAffiliation::Chat {
                purpose: ChatChannelPurpose::Control,
                thread_id: "thread-A".to_string(),
            }),
            &ChannelReqMeta {
                method: Some("POST".to_string()),
                path: "/api/rpc/quic?mode=slow-control".to_string(),
                headers: HashMap::new(),
            },
            b"{}",
        )
        .unwrap();
        send.write_all(&ctrl_req).await.unwrap();

        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_HEAD, 1));
        let (ft, _, mid, first_chunk) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid, first_chunk.as_slice()), (RESP_CHUNK, 1, b"part1".as_slice()));
        assert_eq!(conn_table.snapshot(32).unwrap().effective_priority, 115);

        // Mid-flight LRU reclaim to lower-priority History (60): effective priority MUST stay 115!
        let hist_req = encode_req_frame(
            2,
            Some(&ChannelAffiliation::Chat {
                purpose: ChatChannelPurpose::History,
                thread_id: "thread-B".to_string(),
            }),
            &ChannelReqMeta {
                method: Some("POST".to_string()),
                path: "/api/rpc/quic?mode=fast-history".to_string(),
                headers: HashMap::new(),
            },
            b"{}",
        )
        .unwrap();
        send.write_all(&hist_req).await.unwrap();

        let mut hist_body = Vec::new();
        loop {
            let (ft, _, mid, payload) = read_one_server_frame(&mut recv).await;
            assert_eq!(mid, 2);
            match ft {
                RESP_HEAD => {
                    assert_eq!(
                        conn_table.snapshot(32).unwrap().effective_priority,
                        115,
                        "reclaiming for history while control is in flight must not invert priority"
                    );
                }
                RESP_CHUNK => hist_body.extend_from_slice(&payload),
                RESP_END => break,
                other => panic!("unexpected frame 0x{other:02x}"),
            }
        }
        assert_eq!(hist_body, b"history");

        // Release msg_id = 1; once it completes, priority drops to current affiliation (60).
        let _ = release_ctrl_tx.send(());
        let (ft, _, mid, second_chunk) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid, second_chunk.as_slice()), (RESP_CHUNK, 1, b"part2".as_slice()));
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_END, 1));

        // Wait briefly for msg_id = 1 cleanup guard to drop priority to 60.
        let mut dropped = false;
        for _ in 0..40 {
            if conn_table.snapshot(32).map(|s| s.effective_priority) == Some(60) {
                dropped = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(dropped, "priority must drop to 60 once control msg finishes");

        // 2. FRAME_CANCEL cancels only stalled msg_id without closing channel 32.
        let stall_req = encode_req_frame(
            3,
            None,
            &ChannelReqMeta {
                method: Some("POST".to_string()),
                path: "/api/rpc/quic?mode=stall-cancel".to_string(),
                headers: HashMap::new(),
            },
            b"{}",
        )
        .unwrap();
        send.write_all(&stall_req).await.unwrap();
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_HEAD, 3));
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_CHUNK, 3));

        send.write_all(&encode_cancel_frame(3)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), cancel_observed_rx)
            .await
            .expect("FRAME_CANCEL must abort upstream loopback socket promptly")
            .unwrap();

        // Channel 32 is still open and serves msg_id = 4 cleanly!
        let after_cancel_req = encode_req_frame(
            4,
            None,
            &ChannelReqMeta {
                method: Some("POST".to_string()),
                path: "/api/rpc/quic?mode=fast-history".to_string(),
                headers: HashMap::new(),
            },
            b"{}",
        )
        .unwrap();
        send.write_all(&after_cancel_req).await.unwrap();
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_HEAD, 4));
        let (ft, _, mid, body) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid, body.as_slice()), (RESP_CHUNK, 4, b"history".as_slice()));
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_END, 4));

        // 3. Stream teardown aborts active upstream tasks AND preserves newer stream_gen entry.
        let (mut send_old, mut recv_old) = client_conn.open_bi().await.unwrap();
        send_old.write_all(&encode_stream_open_prefix(33)).await.unwrap();
        send_old
            .write_all(
                &encode_req_frame(
                    1,
                    Some(&ChannelAffiliation::Chat {
                        purpose: ChatChannelPurpose::Stream,
                        thread_id: "thread-old".to_string(),
                    }),
                    &ChannelReqMeta {
                        method: Some("POST".to_string()),
                        path: "/api/rpc/quic?mode=stall-teardown".to_string(),
                        headers: HashMap::new(),
                    },
                    b"{}",
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let (ft, _, _, _) = read_one_server_frame(&mut recv_old).await;
        assert_eq!(ft, RESP_HEAD);
        let _ = read_one_server_frame(&mut recv_old).await;
        let old_gen = conn_table.snapshot(33).unwrap().stream_gen;

        // Open replacement stream for channel 33 BEFORE old stream tears down.
        let (mut send_new, mut recv_new) = client_conn.open_bi().await.unwrap();
        send_new.write_all(&encode_stream_open_prefix(33)).await.unwrap();
        send_new
            .write_all(
                &encode_req_frame(
                    1,
                    Some(&ChannelAffiliation::Chat {
                        purpose: ChatChannelPurpose::Control,
                        thread_id: "thread-new".to_string(),
                    }),
                    &ChannelReqMeta {
                        method: Some("POST".to_string()),
                        path: "/api/rpc/quic?mode=fast-history".to_string(),
                        headers: HashMap::new(),
                    },
                    b"{}",
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let (ft, _, _, _) = read_one_server_frame(&mut recv_new).await;
        assert_eq!(ft, RESP_HEAD);
        let _ = read_one_server_frame(&mut recv_new).await;
        let _ = read_one_server_frame(&mut recv_new).await;
        let new_gen = conn_table.snapshot(33).unwrap().stream_gen;
        assert!(new_gen > old_gen);

        // Close old stream: upstream stall-teardown task MUST abort, AND channel 33's new_gen MUST survive!
        let _ = send_old.finish();
        drop(recv_old);
        tokio::time::timeout(Duration::from_secs(2), teardown_observed_rx)
            .await
            .expect("stream teardown must abort active upstream task promptly")
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let surviving = conn_table
            .snapshot(33)
            .expect("newer stream_gen must not be removed by stale stream teardown");
        assert_eq!(surviving.stream_gen, new_gen);
    }

    #[tokio::test]
    async fn native_quic_pooled_channels_and_legacy_0x07_work_end_to_end() {
        let temp_dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();

        let _upstream = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut sock);
                    let Ok(Some(raw_head)) = read_http_head(&mut reader).await else {
                        return;
                    };
                    let head_text = String::from_utf8_lossy(&raw_head).into_owned();
                    let parsed = parse_http_head(raw_head, true).unwrap();
                    let body_len = parsed.content_length.unwrap_or(0) as usize;
                    let mut body = vec![0u8; body_len];
                    if body_len > 0 {
                        let _ = reader.read_exact(&mut body).await;
                    }
                    let ch_id = head_text
                        .lines()
                        .find_map(|l| l.strip_prefix("x-t3-channel-id:").or_else(|| l.strip_prefix("X-T3-Channel-Id:")))
                        .map(str::trim)
                        .unwrap_or("legacy");
                    let body_str = String::from_utf8_lossy(&body);
                    let resp_body = format!("{{\"ch\":\"{ch_id}\",\"echo\":{body_str}}}\n");
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/ndjson\r\nContent-Length: {}\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            temp_dir.path(),
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Off,
        )
        .unwrap();
        assert!(server.ready.quic_channel_pool);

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
            .unwrap();
        assert!(ensured.quic_channel_pool);

        // 1. Pooled request 1 (initial claim on channel 32)
        let s1 = mgr
            .open_rpc_stream(QuicRpcStreamOpenRequest {
                tunnel_key: ensured.tunnel_key.clone(),
                lane: RpcLane::RpcActions,
                path: "/api/rpc/quic".into(),
                headers: HashMap::new(),
                body: "1".into(),
                channel: Some(QuicChannelDispatch {
                    channel_id: 32,
                    scope: ChannelScope::Chat,
                    purpose: "control".into(),
                    thread_id: Some("thread-1".into()),
                    claim: true,
                    priority: 115,
                }),
            })
            .await
            .unwrap();

        // 2. Pooled request 2 (hot reuse on channel 32, claim: false)
        let s2 = mgr
            .open_rpc_stream(QuicRpcStreamOpenRequest {
                tunnel_key: ensured.tunnel_key.clone(),
                lane: RpcLane::RpcActions,
                path: "/api/rpc/quic".into(),
                headers: HashMap::new(),
                body: "2".into(),
                channel: Some(QuicChannelDispatch {
                    channel_id: 32,
                    scope: ChannelScope::Chat,
                    purpose: "control".into(),
                    thread_id: Some("thread-1".into()),
                    claim: false,
                    priority: 115,
                }),
            })
            .await
            .unwrap();

        // 3. Legacy 0x07 request (channel: None) on the exact same connection
        let s3 = mgr
            .open_rpc_stream(QuicRpcStreamOpenRequest {
                tunnel_key: ensured.tunnel_key.clone(),
                lane: RpcLane::RpcReads,
                path: "/api/rpc/quic".into(),
                headers: HashMap::new(),
                body: "3".into(),
                channel: None,
            })
            .await
            .unwrap();

        let mut bodies: HashMap<u64, String> = HashMap::new();
        let mut ended = std::collections::HashSet::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while ended.len() < 3 {
            let ev = tokio::time::timeout_at(deadline, ev_rx.recv())
                .await
                .expect("E2E completion timeout")
                .unwrap();
            match ev {
                QuicRpcStreamEvent::Data { stream_id, data } => {
                    bodies.entry(stream_id).or_default().push_str(&data);
                }
                QuicRpcStreamEvent::End { stream_id } => {
                    ended.insert(stream_id);
                }
                QuicRpcStreamEvent::Error { stream_id, error, .. } => {
                    panic!("unexpected error on stream {stream_id}: {error}");
                }
                _ => {}
            }
        }

        assert_eq!(bodies.get(&s1).map(String::as_str), Some("{\"ch\":\"32\",\"echo\":1}\n"));
        assert_eq!(bodies.get(&s2).map(String::as_str), Some("{\"ch\":\"32\",\"echo\":2}\n"));
        assert_eq!(bodies.get(&s3).map(String::as_str), Some("{\"ch\":\"legacy\",\"echo\":3}\n"));

        mgr.close_all();
        server.shutdown();
        let _addr_check: SocketAddr = server.ready.listen_addr.parse().unwrap();
    }

    #[tokio::test]
    async fn stalled_writer_teardown_and_duplicate_msg_id_priority_safety() {
        let (release_ctrl_tx, release_ctrl_rx) = oneshot::channel::<()>();
        let release_ctrl_rx = Arc::new(tokio::sync::Mutex::new(Some(release_ctrl_rx)));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let _upstream_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let rel_rx = Arc::clone(&release_ctrl_rx);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(&mut sock);
                    let Ok(Some(raw_head)) = read_http_head(&mut reader).await else {
                        return;
                    };
                    let head_text = String::from_utf8_lossy(&raw_head).into_owned();
                    let first_line = head_text.lines().next().unwrap_or("");
                    if first_line.contains("mode=flood") {
                        // Send a 4 MiB body so server writer blocks on QUIC flow control when
                        // the peer never reads its RecvStream.
                        let total = 4 * 1024 * 1024usize;
                        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {total}\r\n\r\n");
                        if sock.write_all(head.as_bytes()).await.is_err() {
                            return;
                        }
                        let chunk = vec![b'x'; 64 * 1024];
                        let mut remaining = total;
                        while remaining > 0 {
                            let n = remaining.min(chunk.len());
                            if sock.write_all(&chunk[..n]).await.is_err() {
                                return;
                            }
                            remaining -= n;
                        }
                    } else if first_line.contains("mode=hold-ctrl") {
                        let _ = sock
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nhold\r\n",
                            )
                            .await;
                        let _ = sock.flush().await;
                        if let Some(rx) = rel_rx.lock().await.take() {
                            let _ = rx.await;
                        }
                        let _ = sock.write_all(b"4\r\ndone\r\n0\r\n\r\n").await;
                    }
                });
            }
        });

        let (_up_tx, up_rx) = watch::channel(upstream_addr);
        let (_det_tx, det_rx) = watch::channel(false);
        let (_shut_tx, shut_rx) = watch::channel(false);
        let connector = UpstreamConnector::new(up_rx, det_rx, shut_rx);
        let conn_table = Arc::new(ConnectionChannelTable::new());

        let (client_conn, server_conn, _dir) = loopback_quic_pair().await;

        let (handler_done_tx, mut handler_done_rx) = mpsc::unbounded_channel::<u16>();
        let srv_table = Arc::clone(&conn_table);
        let srv_connector = connector.clone();
        let _accept_task = tokio::spawn(async move {
            while let Ok((send, mut recv)) = server_conn.accept_bi().await {
                let mut kind = [0u8; 1];
                if recv.read_exact(&mut kind).await.is_ok() && kind[0] == STREAM_KIND_CHANNEL_POOL {
                    let t = Arc::clone(&srv_table);
                    let c = srv_connector.clone();
                    let done_tx = handler_done_tx.clone();
                    let peer_ip = server_conn.remote_address().ip();
                    tokio::spawn(async move {
                        handle_server_channel_pool_stream(send, recv, t, c, peer_ip).await;
                        let _ = done_tx.send(1);
                    });
                }
            }
        });

        // 1. P1: Half-closed client that never reads recv stalls send.write_all on flow control;
        //    handle_server_channel_pool_stream MUST exit promptly and clean up ConnectionChannelTable.
        let (mut stalled_send, _stalled_recv_unread) = client_conn.open_bi().await.unwrap();
        stalled_send
            .write_all(&encode_stream_open_prefix(34))
            .await
            .unwrap();
        let flood_req = encode_req_frame(
            1,
            Some(&ChannelAffiliation::Chat {
                purpose: ChatChannelPurpose::History,
                thread_id: "thread-stalled".to_string(),
            }),
            &ChannelReqMeta {
                method: Some("POST".to_string()),
                path: "/api/rpc/quic?mode=flood".to_string(),
                headers: HashMap::new(),
            },
            b"{}",
        )
        .unwrap();
        stalled_send.write_all(&flood_req).await.unwrap();

        // Wait until channel 34 is registered and actively writing into the unread stream.
        for _ in 0..40 {
            if conn_table.snapshot(34).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(conn_table.snapshot(34).is_some());
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Client half-closes send without ever reading _stalled_recv_unread.
        stalled_send.finish().unwrap();
        tokio::time::timeout(Duration::from_secs(2), handler_done_rx.recv())
            .await
            .expect("server handler must not hang in send.write_all on stalled peer teardown")
            .unwrap();
        assert!(
            conn_table.snapshot(34).is_none(),
            "ConnectionChannelTable entry must be cleaned up after stalled teardown"
        );

        // 2. P2: Duplicate active msg_id returns ERR_INVALID_REQUEST without erasing live priority.
        let (mut send, mut recv) = client_conn.open_bi().await.unwrap();
        send.write_all(&encode_stream_open_prefix(35)).await.unwrap();
        let hold_req = encode_req_frame(
            1,
            Some(&ChannelAffiliation::Chat {
                purpose: ChatChannelPurpose::Control,
                thread_id: "thread-dup".to_string(),
            }),
            &ChannelReqMeta {
                method: Some("POST".to_string()),
                path: "/api/rpc/quic?mode=hold-ctrl".to_string(),
                headers: HashMap::new(),
            },
            b"{}",
        )
        .unwrap();
        send.write_all(&hold_req).await.unwrap();
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_HEAD, 1));
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_CHUNK, 1));
        assert_eq!(conn_table.snapshot(35).unwrap().effective_priority, 115);

        // Send a duplicate active msg_id = 1 with lower-priority History claim.
        let dup_req = encode_req_frame(
            1,
            Some(&ChannelAffiliation::Chat {
                purpose: ChatChannelPurpose::History,
                thread_id: "thread-dup-2".to_string(),
            }),
            &ChannelReqMeta {
                method: Some("POST".to_string()),
                path: "/api/rpc/quic?mode=hold-ctrl".to_string(),
                headers: HashMap::new(),
            },
            b"{}",
        )
        .unwrap();
        send.write_all(&dup_req).await.unwrap();
        let (ft, _, mid, payload) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_ERR, 1));
        let (err_code, _, _) = decode_resp_err_payload(&payload).unwrap();
        assert_eq!(err_code, ERR_INVALID_REQUEST);
        assert_eq!(
            conn_table.snapshot(35).unwrap().effective_priority,
            115,
            "rejected duplicate active msg_id must not erase live request priority"
        );

        let _ = release_ctrl_tx.send(());
        let (ft, _, mid, chunk) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid, chunk.as_slice()), (RESP_CHUNK, 1, b"done".as_slice()));
        let (ft, _, mid, _) = read_one_server_frame(&mut recv).await;
        assert_eq!((ft, mid), (RESP_END, 1));
    }

    #[tokio::test]
    async fn dead_channel_fallback_and_local_error_preserve_stream_ids_and_healthy_channel() {
        let (client_conn, server_conn, _dir) = loopback_quic_pair().await;
        let accepted_streams = Arc::new(AtomicUsize::new(0));
        let accepted_clone = Arc::clone(&accepted_streams);
        let (kill_first_tx, kill_first_rx) = oneshot::channel::<()>();
        let kill_first_rx = Arc::new(tokio::sync::Mutex::new(Some(kill_first_rx)));

        // Custom server: accepts pooled streams, serves request 1 on stream 1, then on signal
        // resets stream 1 to simulate a dead cached channel while serving stream 2 normally.
        let _server_task = tokio::spawn(async move {
            while let Ok((mut send, mut recv)) = server_conn.accept_bi().await {
                let idx = accepted_clone.fetch_add(1, Ordering::SeqCst);
                let kill_rx = Arc::clone(&kill_first_rx);
                tokio::spawn(async move {
                    let mut prefix = [0u8; 4];
                    if recv.read_exact(&mut prefix).await.is_err() {
                        return;
                    }
                    assert_eq!(prefix[0], STREAM_KIND_CHANNEL_POOL);
                    if idx == 0 {
                        // Read and answer first request normally.
                        let (ft, _, mid, plen) = read_frame_header(&mut recv).await.unwrap().unwrap();
                        assert_eq!(ft, FRAME_REQ);
                        let mut p = vec![0u8; plen as usize];
                        recv.read_exact(&mut p).await.unwrap();
                        send.write_all(&encode_resp_head_frame(mid, 200, &HashMap::new()))
                            .await
                            .unwrap();
                        send.write_all(&encode_resp_chunk_frame(mid, b"ok-1"))
                            .await
                            .unwrap();
                        send.write_all(&encode_resp_end_frame(mid)).await.unwrap();

                        // Wait for trigger to abruptly reset stream 1 before next write.
                        if let Some(rx) = kill_rx.lock().await.take() {
                            let _ = rx.await;
                        }
                        let _ = send.reset(9u32.into());
                        let _ = recv.stop(9u32.into());
                        return;
                    }
                    // Stream 2+: serve all requests cleanly.
                    while let Ok(Some((ft, _, mid, plen))) = read_frame_header(&mut recv).await {
                        let mut p = vec![0u8; plen as usize];
                        if plen > 0 && recv.read_exact(&mut p).await.is_err() {
                            break;
                        }
                        if ft == FRAME_REQ {
                            send.write_all(&encode_resp_head_frame(mid, 200, &HashMap::new()))
                                .await
                                .unwrap();
                            send.write_all(&encode_resp_chunk_frame(
                                mid,
                                format!("recovered-{mid}").as_bytes(),
                            ))
                            .await
                            .unwrap();
                            send.write_all(&encode_resp_end_frame(mid)).await.unwrap();
                        }
                    }
                });
            }
        });

        let session_channels: SessionPooledChannelMap = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let active_pooled: ActivePooledRequestMap = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let metrics = Arc::new(SemanticMetricsAtomic::default());
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<QuicRpcStreamEvent>();
        let callback: SharedRpcEventCallback = Arc::new(std::sync::RwLock::new(Some(Arc::new(
            move |ev| {
                let _ = ev_tx.send(ev);
            },
        ))));

        let (s1, r1) = client_conn.open_bi().await.unwrap();
        let ch1 = ClientPooledChannel::spawn(
            32,
            s1,
            r1,
            client_conn.clone(),
            "test-tunnel".into(),
            Arc::clone(&session_channels),
            Arc::clone(&active_pooled),
            Arc::clone(&metrics),
            Arc::clone(&callback),
        );
        session_channels.lock().unwrap().insert(32, Arc::clone(&ch1));

        let aff = ChannelAffiliation::Chat {
            purpose: ChatChannelPurpose::Control,
            thread_id: "t-1".into(),
        };

        // 1. Initial request succeeds on ch1 (stream_id = 1).
        ch1.send_request(
            1,
            RpcLane::RpcActions,
            true,
            aff.clone(),
            "/api/rpc/quic".into(),
            HashMap::new(),
            b"hi".to_vec(),
        )
        .await
        .unwrap();
        loop {
            let ev = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
                .await
                .unwrap()
                .unwrap();
            if matches!(ev, QuicRpcStreamEvent::End { stream_id: 1 }) {
                break;
            }
        }
        assert_eq!(accepted_streams.load(Ordering::SeqCst), 1);

        // 2. Deterministic local error (body > 16 MiB) returns PooledSendError::Local, keeps
        //    ch1 healthy and alive, and emits ZERO QuicRpcStreamEvent::Error.
        let oversized = vec![b'a'; MAX_CHANNEL_BODY_BYTES + 1];
        let local_err = ch1
            .send_request(
                2,
                RpcLane::RpcActions,
                false,
                aff.clone(),
                "/api/rpc/quic".into(),
                HashMap::new(),
                oversized,
            )
            .await;
        assert!(matches!(local_err, Err(PooledSendError::Local(_))));
        assert!(ch1.is_alive(), "local encode error must not kill healthy channel");
        assert!(ev_rx.try_recv().is_err(), "local error must not emit stream event");

        // 3. Kill ch1 abruptly and attempt send on dead ch1 (stream_id = 3):
        //    uncommitted attempt returns PooledSendError::Transport and emits ZERO Error events!
        let _ = kill_first_tx.send(());
        // Wait briefly for peer reset to propagate so ch1 dies.
        for _ in 0..40 {
            if !ch1.is_alive() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let dead_err = ch1
            .send_request(
                3,
                RpcLane::RpcActions,
                false,
                aff.clone(),
                "/api/rpc/quic".into(),
                HashMap::new(),
                b"after-reset".to_vec(),
            )
            .await;
        assert!(matches!(dead_err, Err(PooledSendError::Transport(_))));
        assert!(
            ev_rx.try_recv().is_err(),
            "uncommitted send on dead channel must not emit stale QuicRpcStreamEvent::Error"
        );

        // 4. Open replacement stream 2 with fresh stream_id = 4 and verify clean completion.
        let (s2, r2) = client_conn.open_bi().await.unwrap();
        let ch2 = ClientPooledChannel::spawn(
            32,
            s2,
            r2,
            client_conn.clone(),
            "test-tunnel".into(),
            Arc::clone(&session_channels),
            Arc::clone(&active_pooled),
            Arc::clone(&metrics),
            Arc::clone(&callback),
        );
        ch2.send_request(
            4,
            RpcLane::RpcActions,
            true,
            aff,
            "/api/rpc/quic".into(),
            HashMap::new(),
            b"retry".to_vec(),
        )
        .await
        .unwrap();
        let mut recovered_body = String::new();
        loop {
            let ev = tokio::time::timeout(Duration::from_secs(2), ev_rx.recv())
                .await
                .unwrap()
                .unwrap();
            match ev {
                QuicRpcStreamEvent::Data { stream_id: 4, data } => recovered_body.push_str(&data),
                QuicRpcStreamEvent::End { stream_id: 4 } => break,
                QuicRpcStreamEvent::Error { stream_id, error, .. } => {
                    panic!("unexpected stale error for stream {stream_id}: {error}");
                }
                _ => {}
            }
        }
        assert_eq!(recovered_body, "recovered-1");
        assert_eq!(accepted_streams.load(Ordering::SeqCst), 2);
        ch2.shutdown();
    }

    #[test]
    fn build_upstream_http_head_strips_internal_headers_and_injects_proxy_markers() {
        let mut headers = HashMap::new();
        headers.insert("X-T3-Quic-Server-Profile".to_string(), "1".to_string());
        headers.insert(
            "X-T3-Quic-Server-Profile-Token".to_string(),
            "forged".to_string(),
        );
        headers.insert("X-T3-Quic-Proxy".to_string(), "0".to_string());
        headers.insert("X-Forwarded-For".to_string(), "127.0.0.1".to_string());
        headers.insert("X-Allowed".to_string(), "yes".to_string());

        let built = build_upstream_http_head(UpstreamHttpHeadParams {
            method: "POST",
            clean_path: "/api/rpc/quic",
            headers: &headers,
            body_len: 2,
            upstream_addr: "127.0.0.1:3773".parse().unwrap(),
            channel_id: 1,
            affiliation: &ChannelAffiliation::Global {
                purpose: GlobalChannelPurpose::Control,
            },
            peer_ip: "100.64.2.3".parse().unwrap(),
        });
        let lower = built.to_ascii_lowercase();
        assert!(!lower.contains("x-t3-quic-server-profile"));
        assert!(!lower.contains("x-forwarded-for: 127.0.0.1"));
        assert!(built.contains("X-T3-Quic-Proxy: 1\r\n"));
        assert!(built.contains("X-Forwarded-For: 100.64.2.3\r\n"));
        assert!(built.contains("X-Allowed: yes\r\n"));
    }

    #[tokio::test]
    async fn channel_pool_rejects_blocked_internal_path_with_403_without_tearing_down_channel() {
        use tokio::sync::Mutex;

        let captured_heads: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let captured_clone = Arc::clone(&captured_heads);
        let _upstream_task = tokio::spawn(async move {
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
                });
            }
        });

        let (_up_tx, up_rx) = watch::channel(upstream_addr);
        let (_det_tx, det_rx) = watch::channel(false);
        let (_shut_tx, shut_rx) = watch::channel(false);
        let connector = UpstreamConnector::new(up_rx, det_rx, shut_rx);
        let conn_table = Arc::new(ConnectionChannelTable::new());
        let (client_conn, server_conn, _dir) = loopback_quic_pair().await;

        let peer_ip: std::net::IpAddr = "100.64.9.8".parse().unwrap();
        let srv_table = Arc::clone(&conn_table);
        let srv_connector = connector.clone();
        let _accept_task = tokio::spawn(async move {
            while let Ok((send, mut recv)) = server_conn.accept_bi().await {
                let mut kind = [0u8; 1];
                if recv.read_exact(&mut kind).await.is_ok() && kind[0] == STREAM_KIND_CHANNEL_POOL {
                    let t = Arc::clone(&srv_table);
                    let c = srv_connector.clone();
                    tokio::spawn(async move {
                        handle_server_channel_pool_stream(send, recv, t, c, peer_ip).await;
                    });
                }
            }
        });

        let (mut send, mut recv) = client_conn.open_bi().await.unwrap();
        send.write_all(&encode_stream_open_prefix(1)).await.unwrap();

        let aff = ChannelAffiliation::Global {
            purpose: GlobalChannelPurpose::Control,
        };

        // 1. Blocked internal paths receive 403 ERR_INVALID_REQUEST per msg_id without closing the channel.
        for (msg_id, blocked_path) in [
            (1u32, "/api/mobile/android/update-profile/server"),
            (2u32, "/api/mobile/android/update-profile/server/?x=1"),
        ] {
            let req = encode_req_frame(
                msg_id,
                Some(&aff),
                &ChannelReqMeta {
                    method: Some("POST".to_string()),
                    path: blocked_path.to_string(),
                    headers: HashMap::new(),
                },
                b"{}",
            )
            .unwrap();
            send.write_all(&req).await.unwrap();
            let (ftype, _flags, resp_msg_id, len) = read_frame_header(&mut recv).await.unwrap().unwrap();
            assert_eq!(ftype, RESP_ERR);
            assert_eq!(resp_msg_id, msg_id);
            let mut payload = vec![0u8; len as usize];
            recv.read_exact(&mut payload).await.unwrap();
            let (code, http_status, msg) = decode_resp_err_payload(&payload).unwrap();
            assert_eq!(code, ERR_INVALID_REQUEST);
            assert_eq!(http_status, 403);
            assert!(msg.contains("forbidden"), "unexpected error message: {msg}");
        }
        assert!(
            captured_heads.lock().await.is_empty(),
            "blocked paths must never contact loopback upstream"
        );

        // 2. The SAME pooled channel remains healthy for subsequent valid requests.
        let mut spoofed_headers = HashMap::new();
        spoofed_headers.insert("X-T3-Quic-Server-Profile".to_string(), "1".to_string());
        spoofed_headers.insert(
            "X-T3-Quic-Server-Profile-Token".to_string(),
            "forged".to_string(),
        );
        spoofed_headers.insert("X-T3-Quic-Proxy".to_string(), "0".to_string());
        spoofed_headers.insert("X-Forwarded-For".to_string(), "127.0.0.1".to_string());
        spoofed_headers.insert("X-Custom".to_string(), "ok".to_string());

        let valid_req = encode_req_frame(
            3,
            Some(&aff),
            &ChannelReqMeta {
                method: Some("POST".to_string()),
                path: "/api/rpc/quic".to_string(),
                headers: spoofed_headers,
            },
            b"{}",
        )
        .unwrap();
        send.write_all(&valid_req).await.unwrap();

        let (ftype, _flags, resp_msg_id, len) = read_frame_header(&mut recv).await.unwrap().unwrap();
        assert_eq!(ftype, RESP_HEAD);
        assert_eq!(resp_msg_id, 3);
        let mut payload = vec![0u8; len as usize];
        recv.read_exact(&mut payload).await.unwrap();
        let (status, _) = decode_resp_head_payload(&payload).unwrap();
        assert_eq!(status, 200);

        let (ftype, _flags, resp_msg_id, len) = read_frame_header(&mut recv).await.unwrap().unwrap();
        assert_eq!(ftype, RESP_CHUNK);
        assert_eq!(resp_msg_id, 3);
        let mut chunk = vec![0u8; len as usize];
        recv.read_exact(&mut chunk).await.unwrap();
        assert_eq!(chunk, b"ok");

        let (ftype, _flags, resp_msg_id, _len) =
            read_frame_header(&mut recv).await.unwrap().unwrap();
        assert_eq!(ftype, RESP_END);
        assert_eq!(resp_msg_id, 3);

        let heads = captured_heads.lock().await;
        assert_eq!(heads.len(), 1);
        let head = &heads[0];
        let lower = head.to_ascii_lowercase();
        assert!(!lower.contains("x-t3-quic-server-profile"));
        assert!(!lower.contains("x-forwarded-for: 127.0.0.1"));
        assert!(head.contains("X-T3-Quic-Proxy: 1\r\n"));
        assert!(head.contains("X-Forwarded-For: 100.64.9.8\r\n"));
        assert!(head.contains("X-Custom: ok\r\n"));
    }
}
