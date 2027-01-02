//! High-resolution, low-overhead transfer profiler for Android APK self-updates.
//!
//! Gated strictly to `/api/mobile/android/apk` and `/android.apk` transfers so normal API
//! requests incur zero overhead. Hot paths touch only relaxed atomics; a background 250 ms
//! sampler captures `quinn::Connection::stats()`, `quinn_bulk::CcTelemetryBridge`, and
//! `quinn_flaky::AdaptiveRedundancySocket` snapshots and detects stalls (`>= 250 ms`).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use quinn_bulk::TransferStats;
use quinn_flaky::AdaptiveRedundancySocket;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;

use crate::bulk::BulkPlane;
use crate::semantic::{HEADER_QUIC_SERVER_PROFILE, HEADER_UPDATE_TRANSFER_ID};
use crate::server::UpstreamConnector;

pub const PROFILE_SCHEMA_VERSION: u32 = 1;
pub const SAMPLE_INTERVAL_MS: u64 = 250;
pub const STALL_THRESHOLD_MS: u64 = 250;
pub const MAX_SAMPLES: usize = 1_200;
pub const MAX_STALLS: usize = 200;
pub const MAX_EVENTS: usize = 200;
pub const SERVER_PROFILE_UPLOAD_PATH: &str = "/api/mobile/android/update-profile/server";
const MAX_RETAINED_CLIENT_PROFILES: usize = 8;

pub fn sanitize_transfer_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.len() < 8 || trimmed.len() > 96 {
        return None;
    }
    if trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        Some(trimmed.to_string())
    } else {
        None
    }
}

pub fn generate_transfer_id(prefix: &str) -> String {
    let mut bytes = [0u8; 16];
    rand::rng().fill_bytes(&mut bytes);
    let mut hex = String::with_capacity(prefix.len() + 1 + 32);
    hex.push_str(prefix);
    hex.push('-');
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

pub fn extract_transfer_id_from_map(headers: &HashMap<String, String>) -> Option<String> {
    headers
        .iter()
        .find(|(k, _)| k.trim().eq_ignore_ascii_case(HEADER_UPDATE_TRANSFER_ID))
        .and_then(|(_, v)| sanitize_transfer_id(v))
}

pub fn extract_header_from_raw_http(raw_head: &[u8], header_lower: &str) -> Option<String> {
    let text = std::str::from_utf8(raw_head).ok()?;
    for line in text.split("\r\n").skip(1) {
        if line.is_empty() {
            break;
        }
        let Some((name, val)) = line.split_once(':') else {
            continue;
        };
        if name.trim().eq_ignore_ascii_case(header_lower) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn percent_decode_ascii_path(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            let decoded = (hi << 4) | lo;
            if decoded.is_ascii() {
                out.push(decoded);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Returns true when `path` targets the internal loopback server-profile upload route after
/// normalizing query/fragment/matrix suffixes, ASCII percent escapes, case, and slashes.
pub fn is_server_profile_upload_path(path: &str) -> bool {
    let raw = path.split(['?', '#', ';']).next().unwrap_or(path);
    let decoded = percent_decode_ascii_path(raw);
    let mut normalized = String::with_capacity(decoded.len());
    let mut prev_slash = false;
    for ch in decoded.chars() {
        if ch == '/' {
            if !prev_slash {
                normalized.push('/');
                prev_slash = true;
            }
        } else {
            normalized.push(ch.to_ascii_lowercase());
            prev_slash = false;
        }
    }
    normalized.trim_end_matches('/') == SERVER_PROFILE_UPLOAD_PATH
}

/// Remove any client-supplied internal server-profile headers before forwarding to loopback Node.
pub fn strip_internal_profile_header(raw_head: &[u8]) -> Vec<u8> {
    let Ok(text) = std::str::from_utf8(raw_head) else {
        return raw_head.to_vec();
    };
    if !text
        .to_ascii_lowercase()
        .contains(HEADER_QUIC_SERVER_PROFILE)
    {
        return raw_head.to_vec();
    }
    let mut out = String::with_capacity(raw_head.len());
    let mut lines = text.split("\r\n");
    if let Some(first) = lines.next() {
        out.push_str(first);
        out.push_str("\r\n");
    }
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((name, _)) = line.split_once(':')
            && name
                .trim()
                .to_ascii_lowercase()
                .starts_with(HEADER_QUIC_SERVER_PROFILE)
        {
            continue;
        }
        out.push_str(line);
        out.push_str("\r\n");
    }
    out.push_str("\r\n");
    out.into_bytes()
}

/// Inject `X-T3-Update-Transfer-Id` onto a raw HTTP request head if not already present.
pub fn ensure_transfer_id_header_in_raw_http(raw_head: &[u8], transfer_id: &str) -> Vec<u8> {
    if extract_header_from_raw_http(raw_head, HEADER_UPDATE_TRANSFER_ID).is_some() {
        return raw_head.to_vec();
    }
    let Some(end) = raw_head.len().checked_sub(4) else {
        return raw_head.to_vec();
    };
    if &raw_head[end..] != b"\r\n\r\n" {
        return raw_head.to_vec();
    }
    let mut out = Vec::with_capacity(raw_head.len() + transfer_id.len() + 32);
    out.extend_from_slice(&raw_head[..end]);
    out.extend_from_slice(b"\r\nX-T3-Update-Transfer-Id: ");
    out.extend_from_slice(transfer_id.as_bytes());
    out.extend_from_slice(b"\r\n\r\n");
    out
}

pub fn epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferRole {
    Client,
    ServerQuic,
    ServerHttp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferStatus {
    Completed,
    Failed,
    Aborted,
    Fallback,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferPhase {
    Handshake,
    LaneWait,
    UpstreamRead,
    FecEncode,
    FecDecode,
    QuicWrite,
    QuicRead,
    DiskWrite,
    DiskRead,
    HttpsRead,
    DownstreamBackpressure,
    Finishing,
    Verifying,
    Idle,
}

impl TransferPhase {
    pub const fn to_u8(self) -> u8 {
        match self {
            Self::Handshake => 0,
            Self::LaneWait => 1,
            Self::UpstreamRead => 2,
            Self::FecEncode => 3,
            Self::FecDecode => 4,
            Self::QuicWrite => 5,
            Self::QuicRead => 6,
            Self::DiskWrite => 7,
            Self::DiskRead => 8,
            Self::HttpsRead => 9,
            Self::DownstreamBackpressure => 10,
            Self::Finishing => 11,
            Self::Verifying => 12,
            Self::Idle => 13,
        }
    }

    pub const fn from_u8(val: u8) -> Self {
        match val {
            0 => Self::Handshake,
            1 => Self::LaneWait,
            2 => Self::UpstreamRead,
            3 => Self::FecEncode,
            4 => Self::FecDecode,
            5 => Self::QuicWrite,
            6 => Self::QuicRead,
            7 => Self::DiskWrite,
            8 => Self::DiskRead,
            9 => Self::HttpsRead,
            10 => Self::DownstreamBackpressure,
            11 => Self::Finishing,
            12 => Self::Verifying,
            _ => Self::Idle,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Handshake => "handshake",
            Self::LaneWait => "lane_wait",
            Self::UpstreamRead => "upstream_read",
            Self::FecEncode => "fec_encode",
            Self::FecDecode => "fec_decode",
            Self::QuicWrite => "quic_write",
            Self::QuicRead => "quic_read",
            Self::DiskWrite => "disk_write",
            Self::DiskRead => "disk_read",
            Self::HttpsRead => "https_read",
            Self::DownstreamBackpressure => "downstream_backpressure",
            Self::Finishing => "finishing",
            Self::Verifying => "verifying",
            Self::Idle => "idle",
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuinnStatsSnapshot {
    pub rtt_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_rtt_ms: Option<f64>,
    pub cwnd: u64,
    pub mtu: u16,
    pub black_holes: u64,
    pub congestion_events: u64,
    pub lost_packets: u64,
    pub lost_bytes: u64,
    pub sent_packets: u64,
    pub udp_tx_datagrams: u64,
    pub udp_rx_datagrams: u64,
    pub udp_tx_bytes: u64,
    pub udp_rx_bytes: u64,
    pub data_blocked_tx: u64,
    pub data_blocked_rx: u64,
    pub stream_data_blocked_tx: u64,
    pub stream_data_blocked_rx: u64,
    pub max_data_tx: u64,
    pub max_data_rx: u64,
    pub max_stream_data_tx: u64,
    pub max_stream_data_rx: u64,
    pub reset_stream_tx: u64,
    pub reset_stream_rx: u64,
    pub stop_sending_tx: u64,
    pub stop_sending_rx: u64,
    pub path_challenge_tx: u64,
    pub path_challenge_rx: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub datagram_tx: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub datagram_rx: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub acks_tx: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub acks_rx: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub closed: Option<bool>,
}

impl QuinnStatsSnapshot {
    pub fn from_connection(conn: &quinn::Connection) -> Self {
        let s = conn.stats();
        let round2 = |v: f64| (v * 100.0).round() / 100.0;
        Self {
            rtt_ms: round2(s.path.rtt.as_secs_f64() * 1000.0),
            min_rtt_ms: Some(round2(s.path.min_rtt.as_secs_f64() * 1000.0)),
            cwnd: s.path.cwnd,
            mtu: s.path.current_mtu,
            black_holes: s.path.black_holes_detected,
            congestion_events: s.path.congestion_events,
            lost_packets: s.path.lost_packets,
            lost_bytes: s.path.lost_bytes,
            sent_packets: s.path.sent_packets,
            udp_tx_datagrams: s.udp_tx.datagrams,
            udp_rx_datagrams: s.udp_rx.datagrams,
            udp_tx_bytes: s.udp_tx.bytes,
            udp_rx_bytes: s.udp_rx.bytes,
            data_blocked_tx: s.frame_tx.data_blocked,
            data_blocked_rx: s.frame_rx.data_blocked,
            stream_data_blocked_tx: s.frame_tx.stream_data_blocked,
            stream_data_blocked_rx: s.frame_rx.stream_data_blocked,
            max_data_tx: s.frame_tx.max_data,
            max_data_rx: s.frame_rx.max_data,
            max_stream_data_tx: s.frame_tx.max_stream_data,
            max_stream_data_rx: s.frame_rx.max_stream_data,
            reset_stream_tx: s.frame_tx.reset_stream,
            reset_stream_rx: s.frame_rx.reset_stream,
            stop_sending_tx: s.frame_tx.stop_sending,
            stop_sending_rx: s.frame_rx.stop_sending,
            path_challenge_tx: s.frame_tx.path_challenge,
            path_challenge_rx: s.frame_rx.path_challenge,
            datagram_tx: Some(s.frame_tx.datagram),
            datagram_rx: Some(s.frame_rx.datagram),
            acks_tx: Some(s.frame_tx.acks),
            acks_rx: Some(s.frame_rx.acks),
            closed: Some(conn.close_reason().is_some()),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuinnConnectionPairSnapshot {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub primary: Option<QuinnStatsSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk: Option<QuinnStatsSnapshot>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BulkStateSnapshot {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_ready: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_pipeline_depth: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_active_transfers: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_transfers_sent: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_transfers_received: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_bytes_sent: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_bytes_received: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_mds_parities_sent: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_retransmits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub redundancy_factor: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_loss_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quic_loss_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flaky_duplicates_sent: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flaky_duplicates_dropped_rx: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cc_pacing_rate_bps: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cc_bw_est_bps: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cc_p_clean: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cc_min_rtt_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cc_srtt_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cc_congested: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cc_blackout_frozen: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cc_delay_target_mode: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub used_uni_fallback: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compression_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_config_compression: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transfer_mds_parities_sent: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transfer_retransmits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transfer_ram_drops: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WaitBreakdownMs {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_read_wait_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spool_write_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quic_write_wait_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quic_read_wait_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fec_encode_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fec_decode_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_write_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_read_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verify_hash_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress_callback_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_read_wait_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub downstream_write_wait_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineSample {
    pub t_ms: u64,
    pub bytes: u64,
    pub delta_bytes: u64,
    pub rate_mbps: f64,
    pub phase: TransferPhase,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wire_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub waits_ms: Option<WaitBreakdownMs>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quinn: Option<QuinnConnectionPairSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk: Option<BulkStateSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StallEvent {
    pub start_ms: u64,
    pub end_ms: u64,
    pub duration_ms: u64,
    pub bytes_at_start: u64,
    pub bytes_at_end: u64,
    #[serde(rename = "where")]
    pub where_phase: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quinn_at_start: Option<QuinnConnectionPairSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quinn_at_end: Option<QuinnConnectionPairSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_at_start: Option<BulkStateSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_at_end: Option<BulkStateSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProtocolEvent {
    pub at_ms: u64,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransferMilestones {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_sent_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers_received_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_byte_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub download_done_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_accepted_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_request_start_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_headers_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_upstream_chunk_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_done_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_sidecar_ready_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_prep_start_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_prep_done_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_quic_write_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_finish_start_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_finish_done_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransferProfile {
    pub schema_version: u32,
    pub transfer_id: String,
    pub role: TransferRole,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_index: Option<u32>,
    pub started_at_ms: u64,
    pub finished_at_ms: u64,
    pub duration_ms: u64,
    pub status: TransferStatus,
    pub error: Option<String>,
    pub transport: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_bytes: Option<u64>,
    pub transferred_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wire_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub range_header: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset_bytes: Option<u64>,
    pub avg_goodput_mbps: f64,
    pub peak_sample_mbps: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_to_first_byte_ms: Option<u64>,
    pub stall_count250ms: u64,
    pub stall_count1000ms: u64,
    pub max_stall_ms: u64,
    pub total_stalled_ms: u64,
    pub sample_interval_ms: u64,
    pub sample_stride: u32,
    pub milestones: TransferMilestones,
    pub waits_ms: WaitBreakdownMs,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_quinn: Option<QuinnConnectionPairSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_bulk: Option<BulkStateSnapshot>,
    pub samples: Vec<TimelineSample>,
    pub stalls: Vec<StallEvent>,
    pub events: Vec<ProtocolEvent>,
}

/// Bounded in-memory ring of recent client transfer profiles so Kotlin/FFI can always retrieve
/// a transfer's Rust profile even when the download call returned an error.
#[derive(Default)]
pub struct TransferProfileStore {
    entries: Mutex<VecDeque<(String, TransferProfile)>>,
}

impl TransferProfileStore {
    pub fn store(&self, profile: TransferProfile) {
        let Ok(mut guard) = self.entries.lock() else {
            return;
        };
        guard.retain(|(id, _)| id != &profile.transfer_id);
        if guard.len() >= MAX_RETAINED_CLIENT_PROFILES {
            guard.pop_front();
        }
        guard.push_back((profile.transfer_id.clone(), profile));
    }

    pub fn take(&self, transfer_id: &str) -> Option<TransferProfile> {
        let mut guard = self.entries.lock().ok()?;
        let pos = guard.iter().position(|(id, _)| id == transfer_id)?;
        guard.remove(pos).map(|(_, p)| p)
    }

    pub fn peek(&self, transfer_id: &str) -> Option<TransferProfile> {
        let guard = self.entries.lock().ok()?;
        guard
            .iter()
            .find(|(id, _)| id == transfer_id)
            .map(|(_, p)| p.clone())
    }
}

#[derive(Debug, Clone, Copy)]
pub enum WaitKind {
    UpstreamRead,
    SpoolWrite,
    QuicWrite,
    QuicRead,
    FecEncode,
    FecDecode,
    DiskWrite,
    DiskRead,
    VerifyHash,
    ProgressCallback,
    HttpRead,
}

pub struct StartProfileParams {
    pub transfer_id: String,
    pub role: TransferRole,
    pub transport: String,
    pub path: String,
    pub range_header: Option<String>,
    pub offset_bytes: Option<u64>,
    pub expected_bytes: Option<u64>,
    pub compression_hint: Option<String>,
    pub primary_conn: Option<quinn::Connection>,
    pub bulk_plane: Option<Arc<BulkPlane>>,
    pub socket: Option<Arc<AdaptiveRedundancySocket>>,
}

struct OpenStall {
    start_ms: u64,
    bytes_at_start: u64,
    where_phase: TransferPhase,
    quinn_at_start: Option<QuinnConnectionPairSnapshot>,
    bulk_at_start: Option<BulkStateSnapshot>,
}

struct ProfilerMutableState {
    milestones: TransferMilestones,
    samples: Vec<TimelineSample>,
    sample_stride: u32,
    stalls: Vec<StallEvent>,
    explicit_stalls: Vec<StallEvent>,
    events: Vec<ProtocolEvent>,
    open_stall: Option<OpenStall>,
    prev_sample_ms: u64,
    prev_bytes: u64,
    prev_progress_metric: u64,
    prev_redundancy_factor: Option<u8>,
    prev_cc_blackout: Option<bool>,
    peak_sample_mbps: f64,
    baseline_wire_bytes: Option<u64>,
}

struct ProfilerShared {
    transfer_id: String,
    role: TransferRole,
    transport: String,
    path: String,
    range_header: Option<String>,
    offset_bytes: Option<u64>,
    compression_hint: Option<String>,
    started_at_ms: u64,
    started_instant: Instant,
    primary_conn: Option<quinn::Connection>,
    bulk_plane: Option<Arc<BulkPlane>>,
    socket: Option<Arc<AdaptiveRedundancySocket>>,
    phase: AtomicU8,
    expected_bytes: AtomicU64,
    payload_bytes: AtomicU64,
    upstream_bytes: AtomicU64,
    prep_bytes: AtomicU64,
    first_byte_ms: AtomicU64, // u64::MAX = unset
    wait_upstream_read_us: AtomicU64,
    wait_spool_write_us: AtomicU64,
    wait_quic_write_us: AtomicU64,
    wait_quic_read_us: AtomicU64,
    wait_fec_encode_us: AtomicU64,
    wait_fec_decode_us: AtomicU64,
    wait_disk_write_us: AtomicU64,
    wait_disk_read_us: AtomicU64,
    wait_verify_hash_us: AtomicU64,
    wait_progress_cb_us: AtomicU64,
    wait_http_read_us: AtomicU64,
    state: Mutex<ProfilerMutableState>,
}

impl ProfilerShared {
    fn elapsed_ms(&self) -> u64 {
        self.started_instant.elapsed().as_millis() as u64
    }

    fn snapshot_quinn(&self) -> Option<QuinnConnectionPairSnapshot> {
        let primary = self
            .primary_conn
            .as_ref()
            .map(QuinnStatsSnapshot::from_connection);
        let bulk = self
            .bulk_plane
            .as_ref()
            .map(|b| QuinnStatsSnapshot::from_connection(b.connection()));
        if primary.is_none() && bulk.is_none() {
            None
        } else {
            Some(QuinnConnectionPairSnapshot { primary, bulk })
        }
    }

    fn snapshot_bulk(&self, final_stats: Option<&TransferStats>) -> Option<BulkStateSnapshot> {
        if self.bulk_plane.is_none() && self.socket.is_none() && final_stats.is_none() {
            return None;
        }
        let mut snap = BulkStateSnapshot {
            compression_hint: self.compression_hint.clone(),
            ..Default::default()
        };
        if let Some(plane) = self.bulk_plane.as_ref() {
            let m = plane.metrics();
            snap.bulk_ready = Some(m.bulk_ready);
            snap.bulk_pipeline_depth = Some(m.bulk_pipeline_depth);
            snap.bulk_active_transfers = Some(m.bulk_active_transfers);
            snap.bulk_transfers_sent = Some(m.bulk_transfers_sent);
            snap.bulk_transfers_received = Some(m.bulk_transfers_received);
            snap.bulk_bytes_sent = Some(m.bulk_bytes_sent);
            snap.bulk_bytes_received = Some(m.bulk_bytes_received);
            snap.bulk_mds_parities_sent = Some(m.bulk_mds_parities_sent);
            snap.bulk_retransmits = Some(m.bulk_retransmits);
            snap.used_uni_fallback = Some(plane.will_use_uni_fallback());
            snap.bulk_config_compression = Some("zstd-frames-256k".to_string());
            if let Some(cc) = plane.cc_telemetry() {
                snap.cc_pacing_rate_bps = Some(cc.pacing_rate_bps);
                snap.cc_bw_est_bps = Some(cc.bw_est_bps);
                snap.cc_p_clean = Some((cc.p_clean * 10_000.0).round() / 10_000.0);
                snap.cc_min_rtt_ms = Some((cc.min_rtt_us as f64 / 10.0).round() / 100.0);
                snap.cc_srtt_ms = Some((cc.srtt_us as f64 / 10.0).round() / 100.0);
                snap.cc_congested = Some(cc.congested);
                snap.cc_blackout_frozen = Some(cc.blackout_frozen);
                snap.cc_delay_target_mode = Some(cc.delay_target_mode);
            }
        }
        if let Some(sock) = self.socket.as_ref() {
            let fm = sock.metrics();
            snap.redundancy_factor = Some(fm.redundancy_factor);
            snap.raw_loss_rate = Some((fm.raw_loss_rate * 10_000.0).round() / 10_000.0);
            snap.quic_loss_rate = Some((fm.quic_loss_rate * 10_000.0).round() / 10_000.0);
            snap.flaky_duplicates_sent = Some(fm.duplicates_sent);
            snap.flaky_duplicates_dropped_rx = Some(fm.duplicates_dropped_rx);
        }
        if let Some(ts) = final_stats {
            snap.transfer_mds_parities_sent = Some(ts.mds_parities_sent);
            snap.transfer_retransmits = Some(ts.retransmits);
            snap.transfer_ram_drops = Some(ts.ram_drops);
            snap.used_uni_fallback = Some(ts.used_uni_fallback);
        }
        Some(snap)
    }

    fn snapshot_waits(&self) -> WaitBreakdownMs {
        let ms = |a: &AtomicU64| {
            let v = a.load(Ordering::Relaxed) / 1_000;
            if v > 0 { Some(v) } else { None }
        };
        WaitBreakdownMs {
            upstream_read_wait_ms: ms(&self.wait_upstream_read_us),
            spool_write_ms: ms(&self.wait_spool_write_us),
            quic_write_wait_ms: ms(&self.wait_quic_write_us),
            quic_read_wait_ms: ms(&self.wait_quic_read_us),
            fec_encode_ms: ms(&self.wait_fec_encode_us),
            fec_decode_ms: ms(&self.wait_fec_decode_us),
            disk_write_ms: ms(&self.wait_disk_write_us),
            disk_read_ms: ms(&self.wait_disk_read_us),
            verify_hash_ms: ms(&self.wait_verify_hash_us),
            progress_callback_ms: ms(&self.wait_progress_cb_us),
            http_read_wait_ms: ms(&self.wait_http_read_us),
            downstream_write_wait_ms: None,
        }
    }

    fn current_wire_bytes_raw(&self, quinn: Option<&QuinnConnectionPairSnapshot>) -> Option<u64> {
        let q = quinn?;
        let target = if self.transport == "quic-bulk" {
            q.bulk.as_ref().or(q.primary.as_ref())?
        } else {
            q.primary.as_ref().or(q.bulk.as_ref())?
        };
        Some(match self.role {
            TransferRole::Client => target.udp_rx_bytes,
            TransferRole::ServerQuic | TransferRole::ServerHttp => target.udp_tx_bytes,
        })
    }

    fn current_reported_bytes_and_progress(
        &self,
        phase: TransferPhase,
        wire_delta: Option<u64>,
    ) -> (u64, u64) {
        let payload = self.payload_bytes.load(Ordering::Relaxed);
        let upstream = self.upstream_bytes.load(Ordering::Relaxed);
        let prep = self.prep_bytes.load(Ordering::Relaxed);
        match self.role {
            TransferRole::Client => (payload, payload),
            TransferRole::ServerQuic => {
                let wire = wire_delta.unwrap_or(0);
                // Payload bytes advance directly for inline QUIC writes, or via wire TX during
                // quinn-bulk datagram sends (where payload was spooled upfront).
                let display_bytes = payload.max(wire).max(upstream);
                let progress_metric = match phase {
                    TransferPhase::UpstreamRead | TransferPhase::DiskWrite => upstream,
                    TransferPhase::FecEncode | TransferPhase::DiskRead => prep,
                    TransferPhase::QuicWrite | TransferPhase::Finishing => {
                        if payload > 0 {
                            payload
                        } else {
                            wire
                        }
                    }
                    _ => payload.max(wire).max(upstream).max(prep),
                };
                (display_bytes, progress_metric)
            }
            TransferRole::ServerHttp => (payload, payload),
        }
    }

    fn take_sample(&self, is_final: bool) {
        let now_ms = self.elapsed_ms();
        let phase = TransferPhase::from_u8(self.phase.load(Ordering::Relaxed));
        let quinn = self.snapshot_quinn();
        let bulk = self.snapshot_bulk(None);
        let waits = self.snapshot_waits();

        let Ok(mut st) = self.state.lock() else {
            return;
        };

        let raw_wire = self.current_wire_bytes_raw(quinn.as_ref());
        let wire_delta = match (raw_wire, st.baseline_wire_bytes) {
            (Some(raw), Some(base)) => Some(raw.saturating_sub(base)),
            (Some(raw), None) => {
                st.baseline_wire_bytes = Some(raw);
                Some(0)
            }
            _ => None,
        };

        // Detect discrete redundancy / blackout transitions between samples.
        if let Some(ref b) = bulk {
            if let Some(rf) = b.redundancy_factor {
                if let Some(prev_rf) = st.prev_redundancy_factor
                    && prev_rf != rf
                    && st.events.len() < MAX_EVENTS
                {
                    st.events.push(ProtocolEvent {
                        at_ms: now_ms,
                        kind: "redundancy_level_changed".to_string(),
                        detail: Some(format!("{prev_rf}x -> {rf}x")),
                    });
                }
                st.prev_redundancy_factor = Some(rf);
            }
            if let Some(bf) = b.cc_blackout_frozen {
                if let Some(prev_bf) = st.prev_cc_blackout
                    && prev_bf != bf
                    && st.events.len() < MAX_EVENTS
                {
                    st.events.push(ProtocolEvent {
                        at_ms: now_ms,
                        kind: if bf {
                            "cc_blackout_frozen"
                        } else {
                            "cc_blackout_recovered"
                        }
                        .to_string(),
                        detail: None,
                    });
                }
                st.prev_cc_blackout = Some(bf);
            }
        }

        let (bytes, progress_metric) = self.current_reported_bytes_and_progress(phase, wire_delta);
        let dt_ms = now_ms.saturating_sub(st.prev_sample_ms);
        let delta_bytes = bytes.saturating_sub(st.prev_bytes);
        let rate_mbps = if dt_ms > 0 {
            let raw = (delta_bytes as f64 * 8.0) / (dt_ms as f64 * 1_000.0);
            (raw * 100.0).round() / 100.0
        } else {
            0.0
        };
        if rate_mbps > st.peak_sample_mbps {
            st.peak_sample_mbps = rate_mbps;
        }

        // Track stalls where forward progress does not advance across a >=250 ms interval.
        let progressed = progress_metric > st.prev_progress_metric || delta_bytes > 0;
        if !progressed && dt_ms > 0 && phase != TransferPhase::Idle {
            if st.open_stall.is_none() {
                st.open_stall = Some(OpenStall {
                    start_ms: st.prev_sample_ms,
                    bytes_at_start: st.prev_bytes,
                    where_phase: phase,
                    quinn_at_start: quinn.clone(),
                    bulk_at_start: bulk.clone(),
                });
            }
        } else if let Some(open) = st.open_stall.take() {
            let duration_ms = now_ms.saturating_sub(open.start_ms);
            if duration_ms >= STALL_THRESHOLD_MS && st.stalls.len() < MAX_STALLS {
                let note = build_stall_note(
                    self.role,
                    open.where_phase,
                    open.quinn_at_start.as_ref(),
                    quinn.as_ref(),
                    open.bulk_at_start.as_ref(),
                    bulk.as_ref(),
                );
                st.stalls.push(StallEvent {
                    start_ms: open.start_ms,
                    end_ms: now_ms,
                    duration_ms,
                    bytes_at_start: open.bytes_at_start,
                    bytes_at_end: bytes,
                    where_phase: open.where_phase.as_str().to_string(),
                    quinn_at_start: open.quinn_at_start,
                    quinn_at_end: quinn.clone(),
                    bulk_at_start: open.bulk_at_start,
                    bulk_at_end: bulk.clone(),
                    note,
                });
            }
        }

        if is_final && let Some(open) = st.open_stall.take() {
            let duration_ms = now_ms.saturating_sub(open.start_ms);
            if duration_ms >= STALL_THRESHOLD_MS && st.stalls.len() < MAX_STALLS {
                let note = build_stall_note(
                    self.role,
                    open.where_phase,
                    open.quinn_at_start.as_ref(),
                    quinn.as_ref(),
                    open.bulk_at_start.as_ref(),
                    bulk.as_ref(),
                );
                st.stalls.push(StallEvent {
                    start_ms: open.start_ms,
                    end_ms: now_ms,
                    duration_ms,
                    bytes_at_start: open.bytes_at_start,
                    bytes_at_end: bytes,
                    where_phase: open.where_phase.as_str().to_string(),
                    quinn_at_start: open.quinn_at_start,
                    quinn_at_end: quinn.clone(),
                    bulk_at_start: open.bulk_at_start,
                    bulk_at_end: bulk.clone(),
                    note,
                });
            }
        }

        if st.samples.len() >= MAX_SAMPLES {
            compact_samples(&mut st.samples);
            st.sample_stride = st.sample_stride.saturating_mul(2);
        }
        st.samples.push(TimelineSample {
            t_ms: now_ms,
            bytes,
            delta_bytes,
            rate_mbps,
            phase,
            wire_bytes: wire_delta,
            waits_ms: Some(waits),
            quinn,
            bulk,
        });

        st.prev_sample_ms = now_ms;
        st.prev_bytes = bytes;
        st.prev_progress_metric = progress_metric;
    }
}

fn compact_samples(samples: &mut Vec<TimelineSample>) {
    if samples.len() <= 2 {
        return;
    }
    let last = samples.pop();
    let mut compacted = Vec::with_capacity(samples.len() / 2 + 2);
    for (idx, sample) in samples.drain(..).enumerate() {
        if idx % 2 == 0 {
            compacted.push(sample);
        }
    }
    if let Some(last_sample) = last {
        compacted.push(last_sample);
    }
    *samples = compacted;
}

fn build_stall_note(
    role: TransferRole,
    phase: TransferPhase,
    q_start: Option<&QuinnConnectionPairSnapshot>,
    q_end: Option<&QuinnConnectionPairSnapshot>,
    _b_start: Option<&BulkStateSnapshot>,
    b_end: Option<&BulkStateSnapshot>,
) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    let active_start = q_start.and_then(|q| q.bulk.as_ref().or(q.primary.as_ref()));
    let active_end = q_end.and_then(|q| q.bulk.as_ref().or(q.primary.as_ref()));
    if let (Some(s), Some(e)) = (active_start, active_end) {
        let rx_dg = e.udp_rx_datagrams.saturating_sub(s.udp_rx_datagrams);
        let tx_dg = e.udp_tx_datagrams.saturating_sub(s.udp_tx_datagrams);
        let lost = e.lost_packets.saturating_sub(s.lost_packets);
        let db_tx = e.data_blocked_tx.saturating_sub(s.data_blocked_tx);
        let sdb_tx = e
            .stream_data_blocked_tx
            .saturating_sub(s.stream_data_blocked_tx);
        parts.push(format!("udpTxDg=+{tx_dg}, udpRxDg=+{rx_dg}"));
        if lost > 0 {
            parts.push(format!("lostPkts=+{lost}"));
        }
        if db_tx > 0 || sdb_tx > 0 {
            parts.push(format!("flowBlocked(data=+{db_tx},stream=+{sdb_tx})"));
        }
        parts.push(format!("cwnd={}, rttMs={:.1}", e.cwnd, e.rtt_ms));
        if matches!(role, TransferRole::Client) && rx_dg > 0 && phase == TransferPhase::QuicRead {
            parts.push("datagrams_arrived_while_payload_stalled".to_string());
        }
        if e.closed == Some(true) {
            parts.push("quic_conn_closed".to_string());
        }
    }
    if let Some(b) = b_end {
        if b.cc_blackout_frozen == Some(true) {
            parts.push("cc_blackout_frozen".to_string());
        }
        if b.cc_congested == Some(true) {
            parts.push("cc_congested".to_string());
        }
        if let Some(pace) = b.cc_pacing_rate_bps {
            parts.push(format!("paceMbps={:.2}", pace as f64 * 8.0 / 1_000_000.0));
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("; "))
    }
}

/// Cheap cloneable handle used by hot-path I/O wrappers (`BulkSource`, `BulkSink`, upstream loops).
#[derive(Clone)]
pub struct ProfilerHandle {
    shared: Arc<ProfilerShared>,
}

impl ProfilerHandle {
    pub fn transfer_id(&self) -> &str {
        &self.shared.transfer_id
    }

    pub fn elapsed_ms(&self) -> u64 {
        self.shared.elapsed_ms()
    }

    #[inline]
    pub fn set_phase(&self, phase: TransferPhase) {
        self.shared.phase.store(phase.to_u8(), Ordering::Relaxed);
    }

    #[inline]
    pub fn set_expected_bytes(&self, bytes: u64) {
        self.shared.expected_bytes.store(bytes, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_bytes(&self, delta: u64) {
        if delta > 0 {
            self.shared
                .payload_bytes
                .fetch_add(delta, Ordering::Relaxed);
            self.mark_first_byte();
        }
    }

    #[inline]
    pub fn set_bytes(&self, total: u64) {
        self.shared.payload_bytes.store(total, Ordering::Relaxed);
        if total > 0 {
            self.mark_first_byte();
        }
    }

    #[inline]
    pub fn add_upstream_bytes(&self, delta: u64) {
        if delta > 0 {
            self.shared
                .upstream_bytes
                .fetch_add(delta, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn add_prep_bytes(&self, delta: u64) {
        if delta > 0 {
            self.shared.prep_bytes.fetch_add(delta, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn mark_first_byte(&self) {
        if self.shared.first_byte_ms.load(Ordering::Relaxed) == u64::MAX {
            let now = self.shared.elapsed_ms();
            let _ = self.shared.first_byte_ms.compare_exchange(
                u64::MAX,
                now,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
    }

    #[inline]
    pub fn add_wait(&self, kind: WaitKind, duration: Duration) {
        let us = duration.as_micros() as u64;
        if us == 0 {
            return;
        }
        let target = match kind {
            WaitKind::UpstreamRead => &self.shared.wait_upstream_read_us,
            WaitKind::SpoolWrite => &self.shared.wait_spool_write_us,
            WaitKind::QuicWrite => &self.shared.wait_quic_write_us,
            WaitKind::QuicRead => &self.shared.wait_quic_read_us,
            WaitKind::FecEncode => &self.shared.wait_fec_encode_us,
            WaitKind::FecDecode => &self.shared.wait_fec_decode_us,
            WaitKind::DiskWrite => &self.shared.wait_disk_write_us,
            WaitKind::DiskRead => &self.shared.wait_disk_read_us,
            WaitKind::VerifyHash => &self.shared.wait_verify_hash_us,
            WaitKind::ProgressCallback => &self.shared.wait_progress_cb_us,
            WaitKind::HttpRead => &self.shared.wait_http_read_us,
        };
        target.fetch_add(us, Ordering::Relaxed);
    }

    pub fn update_milestones(&self, f: impl FnOnce(&mut TransferMilestones)) {
        if let Ok(mut st) = self.shared.state.lock() {
            f(&mut st.milestones);
        }
    }

    pub fn record_event(&self, kind: impl Into<String>, detail: Option<String>) {
        let at_ms = self.shared.elapsed_ms();
        if let Ok(mut st) = self.shared.state.lock()
            && st.events.len() < MAX_EVENTS
        {
            st.events.push(ProtocolEvent {
                at_ms,
                kind: kind.into(),
                detail,
            });
        }
    }

    /// Record a single blocking await/syscall stall >= 250 ms observed directly on the I/O path.
    pub fn record_blocking_stall(
        &self,
        where_phase: TransferPhase,
        start_ms: u64,
        end_ms: u64,
        bytes_at_start: u64,
        bytes_at_end: u64,
        note: Option<String>,
    ) {
        let duration_ms = end_ms.saturating_sub(start_ms);
        if duration_ms < STALL_THRESHOLD_MS {
            return;
        }
        let quinn_end = self.shared.snapshot_quinn();
        let bulk_end = self.shared.snapshot_bulk(None);
        if let Ok(mut st) = self.shared.state.lock()
            && st.explicit_stalls.len() < MAX_STALLS
        {
            st.explicit_stalls.push(StallEvent {
                start_ms,
                end_ms,
                duration_ms,
                bytes_at_start,
                bytes_at_end,
                where_phase: where_phase.as_str().to_string(),
                quinn_at_start: None,
                quinn_at_end: quinn_end,
                bulk_at_start: None,
                bulk_at_end: bulk_end,
                note,
            });
        }
    }
}

/// Active profiler owning the background 250 ms sampler task.
pub struct ActiveTransferProfiler {
    shared: Arc<ProfilerShared>,
    stop_tx: watch::Sender<bool>,
    sampler_task: Option<tokio::task::JoinHandle<()>>,
}

impl ActiveTransferProfiler {
    pub fn start(params: StartProfileParams) -> Self {
        let expected = params.expected_bytes.unwrap_or(0);
        let shared = Arc::new(ProfilerShared {
            transfer_id: params.transfer_id,
            role: params.role,
            transport: params.transport,
            path: params.path,
            range_header: params.range_header,
            offset_bytes: params.offset_bytes,
            compression_hint: params.compression_hint,
            started_at_ms: epoch_ms(),
            started_instant: Instant::now(),
            primary_conn: params.primary_conn,
            bulk_plane: params.bulk_plane,
            socket: params.socket,
            phase: AtomicU8::new(TransferPhase::Handshake.to_u8()),
            expected_bytes: AtomicU64::new(expected),
            payload_bytes: AtomicU64::new(0),
            upstream_bytes: AtomicU64::new(0),
            prep_bytes: AtomicU64::new(0),
            first_byte_ms: AtomicU64::new(u64::MAX),
            wait_upstream_read_us: AtomicU64::new(0),
            wait_spool_write_us: AtomicU64::new(0),
            wait_quic_write_us: AtomicU64::new(0),
            wait_quic_read_us: AtomicU64::new(0),
            wait_fec_encode_us: AtomicU64::new(0),
            wait_fec_decode_us: AtomicU64::new(0),
            wait_disk_write_us: AtomicU64::new(0),
            wait_disk_read_us: AtomicU64::new(0),
            wait_verify_hash_us: AtomicU64::new(0),
            wait_progress_cb_us: AtomicU64::new(0),
            wait_http_read_us: AtomicU64::new(0),
            state: Mutex::new(ProfilerMutableState {
                milestones: TransferMilestones::default(),
                samples: Vec::with_capacity(64),
                sample_stride: 1,
                stalls: Vec::new(),
                explicit_stalls: Vec::new(),
                events: Vec::new(),
                open_stall: None,
                prev_sample_ms: 0,
                prev_bytes: 0,
                prev_progress_metric: 0,
                prev_redundancy_factor: None,
                prev_cc_blackout: None,
                peak_sample_mbps: 0.0,
                baseline_wire_bytes: None,
            }),
        });

        // Capture t=0 baseline sample immediately so wire byte deltas and initial Quinn state are anchored.
        shared.take_sample(false);

        let (stop_tx, mut stop_rx) = watch::channel(false);
        let sampler_shared = Arc::clone(&shared);
        let sampler_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(SAMPLE_INTERVAL_MS));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Consume immediate first tick (we already took t=0 sample above).
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            break;
                        }
                    }
                    _ = interval.tick() => {
                        sampler_shared.take_sample(false);
                    }
                }
            }
        });

        Self {
            shared,
            stop_tx,
            sampler_task: Some(sampler_task),
        }
    }

    pub fn handle(&self) -> ProfilerHandle {
        ProfilerHandle {
            shared: Arc::clone(&self.shared),
        }
    }

    pub async fn finish(
        mut self,
        status: TransferStatus,
        error: Option<String>,
        final_transfer_stats: Option<&TransferStats>,
    ) -> TransferProfile {
        let _ = self.stop_tx.send(true);
        if let Some(task) = self.sampler_task.take() {
            let _ = tokio::time::timeout(Duration::from_millis(100), task).await;
        }
        if let Some(ts) = final_transfer_stats
            && ts.bytes_transferred > 0
        {
            self.shared
                .payload_bytes
                .fetch_max(ts.bytes_transferred, Ordering::Relaxed);
        }
        self.shared.take_sample(true);

        let duration_ms = self.shared.elapsed_ms();
        let finished_at_ms = epoch_ms();
        let expected_raw = self.shared.expected_bytes.load(Ordering::Relaxed);
        let expected_bytes = if expected_raw > 0 {
            Some(expected_raw)
        } else {
            None
        };
        let transferred_bytes = self.shared.payload_bytes.load(Ordering::Relaxed);
        let first_byte_raw = self.shared.first_byte_ms.load(Ordering::Relaxed);
        let time_to_first_byte_ms = if first_byte_raw == u64::MAX {
            None
        } else {
            Some(first_byte_raw)
        };
        let final_quinn = self.shared.snapshot_quinn();
        let final_bulk = self.shared.snapshot_bulk(final_transfer_stats);
        let waits_ms = self.shared.snapshot_waits();

        let (
            mut milestones,
            samples,
            sample_stride,
            mut stalls,
            explicit_stalls,
            events,
            peak_sample_mbps,
            baseline_wire,
        ) = {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            (
                std::mem::take(&mut st.milestones),
                std::mem::take(&mut st.samples),
                st.sample_stride,
                std::mem::take(&mut st.stalls),
                std::mem::take(&mut st.explicit_stalls),
                std::mem::take(&mut st.events),
                st.peak_sample_mbps,
                st.baseline_wire_bytes,
            )
        };

        if milestones.first_byte_ms.is_none() {
            milestones.first_byte_ms = time_to_first_byte_ms;
        }

        // Merge explicit blocking I/O stalls that did not already overlap a sampler-detected stall.
        for exp in explicit_stalls {
            let overlaps = stalls
                .iter()
                .any(|existing| existing.start_ms <= exp.end_ms && exp.start_ms <= existing.end_ms);
            if !overlaps && stalls.len() < MAX_STALLS {
                stalls.push(exp);
            }
        }
        stalls.sort_by_key(|s| s.start_ms);
        if stalls.len() > MAX_STALLS {
            stalls.truncate(MAX_STALLS);
        }

        let mut stall_count250ms = 0u64;
        let mut stall_count1000ms = 0u64;
        let mut max_stall_ms = 0u64;
        let mut total_stalled_ms = 0u64;
        for stall in &stalls {
            if stall.duration_ms >= 250 {
                stall_count250ms += 1;
            }
            if stall.duration_ms >= 1000 {
                stall_count1000ms += 1;
            }
            if stall.duration_ms > max_stall_ms {
                max_stall_ms = stall.duration_ms;
            }
            total_stalled_ms = total_stalled_ms.saturating_add(stall.duration_ms);
        }

        let wire_bytes = final_transfer_stats
            .map(|ts| ts.wire_bytes)
            .filter(|&w| w > 0)
            .or_else(|| {
                let raw = self.shared.current_wire_bytes_raw(final_quinn.as_ref())?;
                Some(raw.saturating_sub(baseline_wire.unwrap_or(raw)))
            });

        let avg_goodput_mbps = if duration_ms > 0 {
            let raw = (transferred_bytes as f64 * 8.0) / (duration_ms as f64 * 1_000.0);
            (raw * 100.0).round() / 100.0
        } else {
            0.0
        };

        TransferProfile {
            schema_version: PROFILE_SCHEMA_VERSION,
            transfer_id: self.shared.transfer_id.clone(),
            role: self.shared.role,
            attempt_index: None,
            started_at_ms: self.shared.started_at_ms,
            finished_at_ms,
            duration_ms,
            status,
            error,
            transport: self.shared.transport.clone(),
            path: self.shared.path.clone(),
            expected_bytes,
            transferred_bytes,
            wire_bytes,
            range_header: self.shared.range_header.clone(),
            offset_bytes: self.shared.offset_bytes,
            avg_goodput_mbps,
            peak_sample_mbps,
            time_to_first_byte_ms,
            stall_count250ms,
            stall_count1000ms,
            max_stall_ms,
            total_stalled_ms,
            sample_interval_ms: SAMPLE_INTERVAL_MS,
            sample_stride,
            milestones,
            waits_ms,
            final_quinn,
            final_bulk,
            samples,
            stalls,
            events,
        }
    }
}

impl Drop for ActiveTransferProfiler {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(task) = self.sampler_task.take() {
            task.abort();
        }
    }
}

/// Fire-and-forget async POST of a completed/failed `serverQuic` transfer profile to the local
/// Node upstream server. Never blocks closing the QUIC stream.
pub fn spawn_post_server_profile(upstream: UpstreamConnector, profile: TransferProfile) {
    tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            let Ok(body) = serde_json::to_vec(&profile) else {
                return;
            };
            let Ok((mut tcp, addr)) = upstream.connect().await else {
                return;
            };
            let _ = tcp.set_nodelay(true);
            let token_header = upstream
                .server_profile_token()
                .map(|token| format!("X-T3-Quic-Server-Profile-Token: {token}\r\n"))
                .unwrap_or_default();
            let head = format!(
                "POST {SERVER_PROFILE_UPLOAD_PATH} HTTP/1.1\r\n\
                 Host: {addr}\r\n\
                 Content-Type: application/json\r\n\
                 Content-Length: {}\r\n\
                 X-T3-Quic-Server-Profile: 1\r\n\
                 {token_header}\
                 Connection: close\r\n\r\n",
                body.len()
            );
            if tcp.write_all(head.as_bytes()).await.is_err()
                || tcp.write_all(&body).await.is_err()
                || tcp.flush().await.is_err()
            {
                return;
            }
            let mut drain = [0u8; 256];
            let _ = tokio::time::timeout(Duration::from_secs(2), tcp.read(&mut drain)).await;
        })
        .await;
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::{DirectFileDownloadRequest, QuicClientManager, TunnelEnsureRequest};
    use crate::redundancy::RedundancyMode;
    use crate::semantic::HEADER_QUIC_SERVER_PROFILE_TOKEN;
    use crate::server::start_quic_server;
    use crate::transport::DEFAULT_ALPN;
    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    #[test]
    fn sanitizes_transfer_ids_and_rewrites_http_headers() {
        assert_eq!(
            sanitize_transfer_id("  android-1234_ABCD  ").as_deref(),
            Some("android-1234_ABCD")
        );
        assert!(sanitize_transfer_id("short").is_none());
        assert!(sanitize_transfer_id("../etc/passwd").is_none());
        assert!(sanitize_transfer_id("has space 12345").is_none());

        let raw = b"GET /api/mobile/android/apk HTTP/1.1\r\nHost: localhost\r\nX-T3-Quic-Server-Profile: 1\r\nX-T3-Quic-Server-Profile-Token: secret-token\r\n\r\n";
        let stripped = strip_internal_profile_header(raw);
        let stripped_str = std::str::from_utf8(&stripped).unwrap();
        assert!(
            !stripped_str
                .to_ascii_lowercase()
                .contains("x-t3-quic-server-profile")
        );
        assert!(stripped_str.contains("Host: localhost"));

        for blocked in [
            "/api/mobile/android/update-profile/server",
            "/api/mobile/android/update-profile/server/",
            "//api//mobile/android/update-profile/server",
            "/API/Mobile/Android/Update-Profile/SERVER",
            "/api/mobile/android/update-profile/%73erver",
            "/api/mobile/android/update-profile/%53erver",
            "/api/mobile/android/update-profile/server;x=1",
            "/api/mobile/android/update-profile/server#frag",
            "/api/mobile/android/update-profile/server?q=1",
            "/api/mobile/android/update-profile/server/?foo=1",
        ] {
            assert!(
                is_server_profile_upload_path(blocked),
                "expected blocked internal path: {blocked}"
            );
        }
        assert!(!is_server_profile_upload_path(
            "/api/mobile/android/update-profile"
        ));
        assert!(!is_server_profile_upload_path(
            "/api/mobile/android/update-profile/server-extra"
        ));

        let injected = ensure_transfer_id_header_in_raw_http(&stripped, "srv-test-12345678");
        let injected_str = std::str::from_utf8(&injected).unwrap();
        assert!(injected_str.contains("X-T3-Update-Transfer-Id: srv-test-12345678"));
        // Second call preserves existing header without duplicating.
        let again = ensure_transfer_id_header_in_raw_http(&injected, "srv-other-99999999");
        assert_eq!(again, injected);
    }

    #[tokio::test]
    async fn apk_direct_file_transfer_profiles_client_and_server_and_detects_stall() {
        let temp_dir = std::env::temp_dir().join(format!(
            "t3-quic-profile-test-{}-{}",
            std::process::id(),
            epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let cert_dir = temp_dir.join("certs");
        let dest_path = temp_dir.join("downloaded.apk");

        let payload: Vec<u8> = (0..(512 * 1024))
            .map(|i| ((i * 37 + 13) & 0xff) as u8)
            .collect();
        let payload_arc = Arc::new(payload);
        let expected_tid = "test-transfer-stall-0001".to_string();

        let (server_profile_tx, server_profile_rx) =
            oneshot::channel::<(TransferProfile, Option<String>)>();
        let server_profile_tx = Arc::new(Mutex::new(Some(server_profile_tx)));
        let (upstream_tid_tx, upstream_tid_rx) = oneshot::channel::<Option<String>>();
        let upstream_tid_tx = Arc::new(Mutex::new(Some(upstream_tid_tx)));
        let expected_profile_token = "0123456789abcdef".repeat(4);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let payload_srv = Arc::clone(&payload_arc);
        let profile_tx_srv = Arc::clone(&server_profile_tx);
        let tid_tx_srv = Arc::clone(&upstream_tid_tx);

        let upstream_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let payload = Arc::clone(&payload_srv);
                let profile_tx = Arc::clone(&profile_tx_srv);
                let tid_tx = Arc::clone(&tid_tx_srv);
                tokio::spawn(async move {
                    let (r, mut w) = stream.into_split();
                    let mut reader = BufReader::new(r);
                    let mut req_line = String::new();
                    if reader.read_line(&mut req_line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let mut content_len = 0usize;
                    let mut transfer_id_hdr = None;
                    let mut internal_hdr = false;
                    let mut profile_token_hdr = None;
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 || line == "\r\n" {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':') {
                            let lower = k.trim().to_ascii_lowercase();
                            let val = v.trim().to_string();
                            if lower == "content-length" {
                                content_len = val.parse().unwrap_or(0);
                            } else if lower == HEADER_UPDATE_TRANSFER_ID {
                                transfer_id_hdr = Some(val);
                            } else if lower == HEADER_QUIC_SERVER_PROFILE && val == "1" {
                                internal_hdr = true;
                            } else if lower == HEADER_QUIC_SERVER_PROFILE_TOKEN {
                                profile_token_hdr = Some(val);
                            }
                        }
                    }

                    let mut parts = req_line.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("/");

                    if method == "GET" && path == "/api/mobile/android/apk" {
                        if let Some(tx) = tid_tx.lock().unwrap().take() {
                            let _ = tx.send(transfer_id_hdr);
                        }
                        let head = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.android.package-archive\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            payload.len()
                        );
                        let half = payload.len() / 2;
                        let _ = w.write_all(head.as_bytes()).await;
                        let _ = w.write_all(&payload[..half]).await;
                        let _ = w.flush().await;
                        // Inject a 360 ms upstream stall so both server and client profilers detect it.
                        tokio::time::sleep(Duration::from_millis(360)).await;
                        let _ = w.write_all(&payload[half..]).await;
                        let _ = w.flush().await;
                    } else if method == "POST" && path == SERVER_PROFILE_UPLOAD_PATH {
                        let mut body = vec![0u8; content_len];
                        if reader.read_exact(&mut body).await.is_ok()
                            && internal_hdr
                            && let Ok(parsed) = serde_json::from_slice::<TransferProfile>(&body)
                            && let Some(tx) = profile_tx.lock().unwrap().take()
                        {
                            let _ = tx.send((parsed, profile_token_hdr));
                        }
                        let resp = "HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}";
                        let _ = w.write_all(resp.as_bytes()).await;
                    }
                });
            }
        });

        let server = start_quic_server(
            "127.0.0.1:0".parse().unwrap(),
            upstream_addr,
            &cert_dir,
            DEFAULT_ALPN.to_string(),
            RedundancyMode::Auto,
        )
        .expect("start quic server");
        server.set_server_profile_token(Some(expected_profile_token.clone()));

        let mgr = QuicClientManager::spawn(&tokio::runtime::Handle::current());
        let ensured = mgr
            .ensure_tunnel(TunnelEnsureRequest {
                remote_host: "127.0.0.1".into(),
                quic_port: server.ready.port,
                fingerprint_sha256: server.ready.fingerprint_sha256.clone(),
                alpn: None,
                redundancy_mode: Some(RedundancyMode::Auto),
                connect_timeout_ms: Some(3_000),
                direct_fallback_addr: None,
                disabled_classes: None,
                path_silence_fallback_ms: None,
                prefetch_paths: Vec::new(),
            })
            .await
            .expect("ensure tunnel");
        assert!(ensured.bulk_sidecar);

        let mut headers = HashMap::new();
        headers.insert("X-T3-Update-Transfer-Id".to_string(), expected_tid.clone());
        headers.insert("X-T3-Bulk-Compression".to_string(), "raw".to_string());

        let result = mgr
            .download_file_to_path(DirectFileDownloadRequest {
                tunnel_key: Some(ensured.tunnel_key.clone()),
                remote_host: Some("127.0.0.1".into()),
                path: "/api/mobile/android/apk".into(),
                headers,
                dest_path: dest_path.display().to_string(),
                priority: 2,
            })
            .await
            .expect("direct apk download");

        assert_eq!(result.status, 200);
        assert_eq!(result.bytes_written, payload_arc.len() as u64);
        assert_eq!(result.transfer_id.as_deref(), Some(expected_tid.as_str()));

        // Upstream Node mock received the correlated transferId header.
        let upstream_seen_tid = tokio::time::timeout(Duration::from_secs(2), upstream_tid_rx)
            .await
            .expect("upstream tid timeout")
            .unwrap();
        assert_eq!(upstream_seen_tid.as_deref(), Some(expected_tid.as_str()));

        // Verify client profile returned inline AND retrievable via take_transfer_profile.
        let client_profile = result.profile.expect("inline client profile");
        let taken_profile = mgr
            .take_transfer_profile(&expected_tid)
            .expect("take client profile");
        assert_eq!(client_profile.transfer_id, expected_tid);
        assert_eq!(taken_profile.transfer_id, expected_tid);
        assert_eq!(client_profile.role, TransferRole::Client);
        assert_eq!(client_profile.status, TransferStatus::Completed);
        assert_eq!(client_profile.transport, "quic-bulk");
        assert_eq!(client_profile.transferred_bytes, payload_arc.len() as u64);
        assert!(!client_profile.samples.is_empty());
        assert!(
            client_profile.stall_count250ms >= 1 && !client_profile.stalls.is_empty(),
            "expected client profiler to detect >=250ms stall while server stalled on upstream, got stalls={:?}",
            client_profile.stalls
        );
        let client_quinn = client_profile.final_quinn.expect("client quinn stats");
        assert!(client_quinn.primary.is_some());
        let client_bulk_quinn = client_quinn.bulk.expect("client bulk quinn stats");
        assert!(client_bulk_quinn.cwnd > 0);
        assert!(client_bulk_quinn.mtu >= 1200);
        assert!(client_bulk_quinn.sent_packets > 0);
        let client_bulk = client_profile.final_bulk.expect("client bulk snapshot");
        assert_eq!(client_bulk.bulk_ready, Some(true));
        assert!(client_bulk.cc_bw_est_bps.is_some());

        // Verify serverQuic profile posted asynchronously to loopback upstream with profile token.
        let (server_profile, seen_profile_token) =
            tokio::time::timeout(Duration::from_secs(5), server_profile_rx)
                .await
                .expect("server profile POST timeout")
                .expect("server profile received");
        assert_eq!(
            seen_profile_token.as_deref(),
            Some(expected_profile_token.as_str())
        );
        assert_eq!(server_profile.transfer_id, expected_tid);
        assert_eq!(server_profile.role, TransferRole::ServerQuic);
        assert_eq!(server_profile.status, TransferStatus::Completed);
        assert_eq!(server_profile.transport, "quic-bulk");
        assert_eq!(server_profile.transferred_bytes, payload_arc.len() as u64);
        assert!(!server_profile.samples.is_empty());
        assert!(
            server_profile.waits_ms.upstream_read_wait_ms.unwrap_or(0) >= 300,
            "expected server upstream_read_wait_ms >= 300ms, got {:?}",
            server_profile.waits_ms
        );
        assert!(
            server_profile.stall_count250ms >= 1 && !server_profile.stalls.is_empty(),
            "expected server profiler to detect injected >=250ms upstream stall, got stalls={:?}",
            server_profile.stalls
        );
        let srv_quinn = server_profile.final_quinn.expect("server quinn stats");
        assert!(srv_quinn.primary.is_some());
        assert!(srv_quinn.bulk.is_some());

        // Verify client-proxied requests cannot spoof POST /api/mobile/android/update-profile/server.
        let local_port: u16 = ensured
            .local_http_base_url
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let mut spoof = tokio::net::TcpStream::connect(("127.0.0.1", local_port))
            .await
            .unwrap();
        let spoof_req = format!(
            "POST {SERVER_PROFILE_UPLOAD_PATH} HTTP/1.1\r\nHost: 127.0.0.1:{local_port}\r\nX-T3-Quic-Server-Profile: 1\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
        );
        let _ = spoof.write_all(spoof_req.as_bytes()).await;
        let mut spoof_resp = Vec::new();
        let _ = spoof.read_to_end(&mut spoof_resp).await;
        assert!(
            spoof_resp.is_empty(),
            "expected QUIC proxy to reject client spoof to internal server profile route"
        );

        mgr.close_all();
        server.shutdown();
        upstream_task.abort();
        let _ = std::fs::remove_dir_all(&temp_dir);
    }
}
