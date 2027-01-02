//! Semantic traffic classification, QUIC stream priorities, and per-class telemetry for T3 Code.
//!
//! Maps T3's application-level workloads (orchestration control, terminal PTY I/O, live voice
//! audio, headless browser preview video, preview TCP tunnels, structured snapshots/diffs, and
//! discrete file transfers) onto `quinn-flaky` and `quinn-bulk` with explicit priorities.

use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

pub const HEADER_TRANSPORT_CLASS: &str = "x-t3-transport-class";
pub const HEADER_BULK_PRIORITY: &str = "x-t3-bulk-priority";
pub const HEADER_BULK_COMPRESSION: &str = "x-t3-bulk-compression";
pub const HEADER_QUIC_BULK_ACTIVE: &str = "x-t3-quic-bulk";
pub const HEADER_RPC_LANE: &str = "x-t3-rpc-lane";
pub const HEADER_CHANNEL_ID: &str = "x-t3-channel-id";
pub const HEADER_CHANNEL_SCOPE: &str = "x-t3-channel-scope";
pub const HEADER_CHANNEL_PURPOSE: &str = "x-t3-channel-purpose";
pub const HEADER_UPDATE_TRANSFER_ID: &str = "x-t3-update-transfer-id";
pub const HEADER_QUIC_SERVER_PROFILE: &str = "x-t3-quic-server-profile";
pub const HEADER_QUIC_SERVER_PROFILE_TOKEN: &str = "x-t3-quic-server-profile-token";
pub const HEADER_QUIC_PROXY: &str = "x-t3-quic-proxy";

/// Returns true only for Android APK self-update download paths.
pub fn is_android_apk_update_path(path: &str) -> bool {
    let clean = path.split('?').next().unwrap_or(path);
    clean == "/api/mobile/android/apk" || clean == "/android.apk"
}

/// Number of [`TransportClass`] variants; per-class arrays are indexed by `to_wire_byte()`.
pub const TRANSPORT_CLASS_COUNT: usize = 7;

/// Number of [`RpcLane`] variants; per-lane arrays are indexed by `to_wire_byte()`.
pub const RPC_LANE_COUNT: usize = 7;

/// Logical RPC lanes carried on independent QUIC bidirectional streams (`STREAM_KIND_RPC_STREAM`)
/// with RFC 9218 / Quinn priority isolation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RpcLane {
    RpcActions,
    RpcConfig,
    RpcShell,
    RpcThread,
    RpcTerminal,
    #[default]
    RpcReads,
    RpcTelemetry,
}

impl RpcLane {
    pub const ALL: [Self; RPC_LANE_COUNT] = [
        Self::RpcActions,
        Self::RpcConfig,
        Self::RpcShell,
        Self::RpcThread,
        Self::RpcTerminal,
        Self::RpcReads,
        Self::RpcTelemetry,
    ];

    pub fn to_wire_byte(self) -> u8 {
        match self {
            Self::RpcActions => 0,
            Self::RpcConfig => 1,
            Self::RpcShell => 2,
            Self::RpcThread => 3,
            Self::RpcTerminal => 4,
            Self::RpcReads => 5,
            Self::RpcTelemetry => 6,
        }
    }

    pub fn from_wire_byte(b: u8) -> Self {
        match b {
            0 => Self::RpcActions,
            1 => Self::RpcConfig,
            2 => Self::RpcShell,
            3 => Self::RpcThread,
            4 => Self::RpcTerminal,
            5 => Self::RpcReads,
            6 => Self::RpcTelemetry,
            _ => Self::RpcReads,
        }
    }

    pub fn from_str_name(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "rpc-actions" => Some(Self::RpcActions),
            "rpc-config" => Some(Self::RpcConfig),
            "rpc-shell" => Some(Self::RpcShell),
            "rpc-thread" => Some(Self::RpcThread),
            "rpc-terminal" => Some(Self::RpcTerminal),
            "rpc-reads" => Some(Self::RpcReads),
            "rpc-telemetry" => Some(Self::RpcTelemetry),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::RpcActions => "rpc-actions",
            Self::RpcConfig => "rpc-config",
            Self::RpcShell => "rpc-shell",
            Self::RpcThread => "rpc-thread",
            Self::RpcTerminal => "rpc-terminal",
            Self::RpcReads => "rpc-reads",
            Self::RpcTelemetry => "rpc-telemetry",
        }
    }

    /// Quinn stream send priority (`higher = scheduled first` in RFC 9218 / Quinn).
    pub fn quic_stream_priority(self) -> i32 {
        match self {
            Self::RpcActions => 115,
            Self::RpcConfig => 100,
            Self::RpcShell => 95,
            Self::RpcThread => 90,
            Self::RpcTerminal => 85,
            Self::RpcReads => 60,
            Self::RpcTelemetry => 35,
        }
    }

    /// Aggregate traffic class bucket for throughput graphs and total byte counters.
    pub fn to_transport_class(self) -> TransportClass {
        match self {
            Self::RpcTerminal => TransportClass::Terminal,
            _ => TransportClass::Control,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TransportClass {
    #[default]
    Control,
    Terminal,
    RealtimeAudio,
    RealtimeMedia,
    PreviewTunnel,
    BulkSnapshot,
    BulkFile,
}

impl TransportClass {
    pub fn to_wire_byte(self) -> u8 {
        match self {
            Self::Control => 0,
            Self::Terminal => 1,
            Self::RealtimeAudio => 2,
            Self::RealtimeMedia => 3,
            Self::PreviewTunnel => 4,
            Self::BulkSnapshot => 5,
            Self::BulkFile => 6,
        }
    }

    pub fn from_wire_byte(b: u8) -> Self {
        match b {
            1 => Self::Terminal,
            2 => Self::RealtimeAudio,
            3 => Self::RealtimeMedia,
            4 => Self::PreviewTunnel,
            5 => Self::BulkSnapshot,
            6 => Self::BulkFile,
            _ => Self::Control,
        }
    }

    pub fn from_header_value(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "control" => Some(Self::Control),
            "terminal" => Some(Self::Terminal),
            "realtime-audio" => Some(Self::RealtimeAudio),
            "realtime-media" => Some(Self::RealtimeMedia),
            "preview-tunnel" => Some(Self::PreviewTunnel),
            "bulk-snapshot" => Some(Self::BulkSnapshot),
            "bulk-file" => Some(Self::BulkFile),
            _ => None,
        }
    }

    /// Fallback semantic classification by T3 HTTP/WS route path when explicit header is absent.
    pub fn classify_path(path: &str) -> Self {
        let clean = path.split('?').next().unwrap_or(path);
        if clean == "/api/terminals/ws" {
            return Self::Terminal;
        }
        if clean.starts_with("/api/terminals/") && clean.ends_with("/history") {
            return Self::BulkSnapshot;
        }
        if clean == "/api/voice/stream"
            || clean == "/ws/voice"
            || (clean.starts_with("/api/voice/synthesis/") && clean.ends_with("/stream"))
        {
            return Self::RealtimeAudio;
        }
        if clean == "/api/preview-stream/ws" {
            return Self::RealtimeMedia;
        }
        if clean == "/api/preview-stream/download" || clean == "/api/preview-stream/upload" {
            return Self::BulkFile;
        }
        if clean == "/api/preview/tunnel" {
            return Self::PreviewTunnel;
        }
        if clean.starts_with("/api/assets/")
            || clean.starts_with("/api/attachments/upload/")
            || clean == "/api/mobile/android/apk"
            || clean == "/android.apk"
        {
            return Self::BulkFile;
        }
        if clean == "/api/orchestration/shell"
            || clean == "/api/pull-requests/diff"
            || (clean.starts_with("/api/orchestration/threads/")
                && (clean.ends_with("/bounded")
                    || clean.ends_with("/snapshot")
                    || clean.ends_with("/history")
                    || clean.ends_with("/diff")
                    || clean.ends_with("/transcript")))
        {
            return Self::BulkSnapshot;
        }
        Self::Control
    }

    /// Quinn stream send priority (`higher = scheduled first` in RFC 9218 / Quinn).
    pub fn quic_stream_priority(self) -> i32 {
        match self {
            Self::Control => 100,
            Self::Terminal => 85,
            Self::RealtimeAudio => 80,
            Self::RealtimeMedia => 30,
            Self::PreviewTunnel => 25,
            Self::BulkSnapshot => 10,
            Self::BulkFile => 0,
        }
    }

    pub fn is_bulk(self) -> bool {
        matches!(self, Self::BulkSnapshot | Self::BulkFile)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Control => "control",
            Self::Terminal => "terminal",
            Self::RealtimeAudio => "realtime-audio",
            Self::RealtimeMedia => "realtime-media",
            Self::PreviewTunnel => "preview-tunnel",
            Self::BulkSnapshot => "bulk-snapshot",
            Self::BulkFile => "bulk-file",
        }
    }

    pub const ALL: [Self; 7] = [
        Self::Control,
        Self::Terminal,
        Self::RealtimeAudio,
        Self::RealtimeMedia,
        Self::PreviewTunnel,
        Self::BulkSnapshot,
        Self::BulkFile,
    ];

    /// Default bulk priority when `X-T3-Bulk-Priority` is omitted.
    pub fn default_bulk_priority(self) -> BulkPriority {
        match self {
            Self::BulkSnapshot => BulkPriority::CRITICAL,
            Self::BulkFile => BulkPriority::INTERACTIVE,
            _ => BulkPriority::INTERACTIVE,
        }
    }
}

/// Lock-free bitmask of semantic traffic classes whose QUIC transport has been turned off by the
/// user. When a class is disabled, `t3-quic-core` bypasses QUIC and forwards that class directly
/// over the configured HTTPS/TCP fallback (or disables its QUIC bulk/datagram path if no fallback
/// is configured).
#[derive(Default)]
pub struct DisabledClassesAtomic {
    mask: AtomicU8,
}

impl DisabledClassesAtomic {
    pub fn is_disabled(&self, class: TransportClass) -> bool {
        let bit = 1u8 << class.to_wire_byte();
        (self.mask.load(Ordering::Relaxed) & bit) != 0
    }

    pub fn set_from_names<S: AsRef<str>>(&self, names: &[S]) {
        let mut bits = 0u8;
        for name in names {
            if let Some(class) = TransportClass::from_header_value(name.as_ref()) {
                bits |= 1u8 << class.to_wire_byte();
            }
        }
        self.mask.store(bits, Ordering::Relaxed);
    }

    pub fn as_names(&self) -> Vec<String> {
        let bits = self.mask.load(Ordering::Relaxed);
        TransportClass::ALL
            .iter()
            .filter(|c| (bits & (1u8 << c.to_wire_byte())) != 0)
            .map(|c| c.as_str().to_string())
            .collect()
    }
}

/// Semantic bulk transfer priority (`0` = critical paint, `1` = interactive, `2` = background).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct BulkPriority(pub u8);

impl BulkPriority {
    pub const CRITICAL: Self = Self(0);
    pub const INTERACTIVE: Self = Self(1);
    pub const BACKGROUND: Self = Self(2);

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "0" | "critical" => Some(Self::CRITICAL),
            "1" | "interactive" => Some(Self::INTERACTIVE),
            "2" | "background" => Some(Self::BACKGROUND),
            _ => None,
        }
    }

    pub fn as_u32(self) -> u32 {
        u32::from(self.0.min(2))
    }

    pub fn is_express(self) -> bool {
        self.0 == 0
    }
}

impl Default for BulkPriority {
    fn default() -> Self {
        Self::INTERACTIVE
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BulkCompressionHint {
    #[default]
    Auto,
    Zstd,
    Raw,
}

impl BulkCompressionHint {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "zstd" => Some(Self::Zstd),
            "raw" => Some(Self::Raw),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SemanticMetricsSnapshot {
    pub streams_control: u64,
    pub streams_terminal: u64,
    pub streams_realtime_audio: u64,
    pub streams_realtime_media: u64,
    pub streams_preview_tunnel: u64,
    /// Loopback connections served over the direct HTTPS/TCP origin path because the QUIC
    /// session was down (not counting connections bypassed by a disabled class).
    pub direct_fallback_connections: u64,
    /// Application bytes sent towards the server over QUIC by the loopback proxy.
    pub bytes_up: u64,
    /// Application bytes received from the server over QUIC by the loopback proxy.
    pub bytes_down: u64,
    /// Application bytes (both directions) carried over QUIC, per traffic class.
    pub bytes_control: u64,
    pub bytes_terminal: u64,
    pub bytes_realtime_audio: u64,
    pub bytes_realtime_media: u64,
    pub bytes_preview_tunnel: u64,
    pub bytes_bulk_snapshot: u64,
    pub bytes_bulk_file: u64,
    /// Per-RPC-lane total streams opened, indexed by `RpcLane::to_wire_byte()`.
    pub rpc_lane_streams: [u64; RPC_LANE_COUNT],
    /// Per-RPC-lane total application bytes (up + down), indexed by `RpcLane::to_wire_byte()`.
    pub rpc_lane_bytes: [u64; RPC_LANE_COUNT],
    /// Per-RPC-lane currently active streams, indexed by `RpcLane::to_wire_byte()`.
    pub rpc_lane_active_streams: [u64; RPC_LANE_COUNT],
}

impl SemanticMetricsSnapshot {
    /// Per-class byte totals indexed by `TransportClass::to_wire_byte()`.
    pub fn class_bytes(&self) -> [u64; TRANSPORT_CLASS_COUNT] {
        [
            self.bytes_control,
            self.bytes_terminal,
            self.bytes_realtime_audio,
            self.bytes_realtime_media,
            self.bytes_preview_tunnel,
            self.bytes_bulk_snapshot,
            self.bytes_bulk_file,
        ]
    }
}

#[derive(Default)]
pub struct SemanticMetricsAtomic {
    streams_control: AtomicU64,
    streams_terminal: AtomicU64,
    streams_realtime_audio: AtomicU64,
    streams_realtime_media: AtomicU64,
    streams_preview_tunnel: AtomicU64,
    direct_fallback_connections: AtomicU64,
    bytes_up: AtomicU64,
    bytes_down: AtomicU64,
    class_bytes: [AtomicU64; TRANSPORT_CLASS_COUNT],
    rpc_lane_streams: [AtomicU64; RPC_LANE_COUNT],
    rpc_lane_bytes: [AtomicU64; RPC_LANE_COUNT],
    rpc_lane_active_streams: [AtomicU64; RPC_LANE_COUNT],
}

impl SemanticMetricsAtomic {
    pub fn record_direct_fallback(&self) {
        self.direct_fallback_connections
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_stream(&self, class: TransportClass) {
        match class {
            TransportClass::Control => {
                self.streams_control.fetch_add(1, Ordering::Relaxed);
            }
            TransportClass::Terminal => {
                self.streams_terminal.fetch_add(1, Ordering::Relaxed);
            }
            TransportClass::RealtimeAudio => {
                self.streams_realtime_audio.fetch_add(1, Ordering::Relaxed);
            }
            TransportClass::RealtimeMedia => {
                self.streams_realtime_media.fetch_add(1, Ordering::Relaxed);
            }
            TransportClass::PreviewTunnel => {
                self.streams_preview_tunnel.fetch_add(1, Ordering::Relaxed);
            }
            TransportClass::BulkSnapshot | TransportClass::BulkFile => {}
        }
    }

    /// Account application bytes carried over QUIC for `class` (`up` = towards the server).
    pub fn record_bytes(&self, class: TransportClass, up: u64, down: u64) {
        let total = up + down;
        if total == 0 {
            return;
        }
        self.class_bytes[usize::from(class.to_wire_byte())].fetch_add(total, Ordering::Relaxed);
        if up > 0 {
            self.bytes_up.fetch_add(up, Ordering::Relaxed);
        }
        if down > 0 {
            self.bytes_down.fetch_add(down, Ordering::Relaxed);
        }
    }

    pub fn record_rpc_stream_open(&self, lane: RpcLane) {
        let idx = usize::from(lane.to_wire_byte());
        self.rpc_lane_streams[idx].fetch_add(1, Ordering::Relaxed);
        self.rpc_lane_active_streams[idx].fetch_add(1, Ordering::Relaxed);
        self.record_stream(lane.to_transport_class());
    }

    pub fn record_rpc_stream_close(&self, lane: RpcLane) {
        let idx = usize::from(lane.to_wire_byte());
        let counter = &self.rpc_lane_active_streams[idx];
        let mut current = counter.load(Ordering::Relaxed);
        while current > 0 {
            match counter.compare_exchange_weak(
                current,
                current - 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
    }

    pub fn record_rpc_bytes(&self, lane: RpcLane, up: u64, down: u64) {
        let total = up + down;
        if total == 0 {
            return;
        }
        let idx = usize::from(lane.to_wire_byte());
        self.rpc_lane_bytes[idx].fetch_add(total, Ordering::Relaxed);
        self.record_bytes(lane.to_transport_class(), up, down);
    }

    pub fn snapshot(&self) -> SemanticMetricsSnapshot {
        let class = |c: TransportClass| {
            self.class_bytes[usize::from(c.to_wire_byte())].load(Ordering::Relaxed)
        };
        let mut rpc_lane_streams = [0u64; RPC_LANE_COUNT];
        let mut rpc_lane_bytes = [0u64; RPC_LANE_COUNT];
        let mut rpc_lane_active_streams = [0u64; RPC_LANE_COUNT];
        for i in 0..RPC_LANE_COUNT {
            rpc_lane_streams[i] = self.rpc_lane_streams[i].load(Ordering::Relaxed);
            rpc_lane_bytes[i] = self.rpc_lane_bytes[i].load(Ordering::Relaxed);
            rpc_lane_active_streams[i] = self.rpc_lane_active_streams[i].load(Ordering::Relaxed);
        }
        SemanticMetricsSnapshot {
            bytes_up: self.bytes_up.load(Ordering::Relaxed),
            bytes_down: self.bytes_down.load(Ordering::Relaxed),
            bytes_control: class(TransportClass::Control),
            bytes_terminal: class(TransportClass::Terminal),
            bytes_realtime_audio: class(TransportClass::RealtimeAudio),
            bytes_realtime_media: class(TransportClass::RealtimeMedia),
            bytes_preview_tunnel: class(TransportClass::PreviewTunnel),
            bytes_bulk_snapshot: class(TransportClass::BulkSnapshot),
            bytes_bulk_file: class(TransportClass::BulkFile),
            streams_control: self.streams_control.load(Ordering::Relaxed),
            streams_terminal: self.streams_terminal.load(Ordering::Relaxed),
            streams_realtime_audio: self.streams_realtime_audio.load(Ordering::Relaxed),
            streams_realtime_media: self.streams_realtime_media.load(Ordering::Relaxed),
            streams_preview_tunnel: self.streams_preview_tunnel.load(Ordering::Relaxed),
            direct_fallback_connections: self.direct_fallback_connections.load(Ordering::Relaxed),
            rpc_lane_streams,
            rpc_lane_bytes,
            rpc_lane_active_streams,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_t3_routes_semantically() {
        assert_eq!(
            TransportClass::classify_path("/ws"),
            TransportClass::Control
        );
        assert_eq!(
            TransportClass::classify_path("/api/terminals/ws?threadId=1"),
            TransportClass::Terminal
        );
        assert_eq!(
            TransportClass::classify_path("/api/terminals/t1/term-1/history"),
            TransportClass::BulkSnapshot
        );
        assert_eq!(
            TransportClass::classify_path("/api/voice/stream"),
            TransportClass::RealtimeAudio
        );
        assert_eq!(
            TransportClass::classify_path("/api/preview-stream/ws?tabId=1"),
            TransportClass::RealtimeMedia
        );
        assert_eq!(
            TransportClass::classify_path("/api/preview/tunnel?port=3000"),
            TransportClass::PreviewTunnel
        );
        assert_eq!(
            TransportClass::classify_path("/api/assets/abc"),
            TransportClass::BulkFile
        );
        assert_eq!(
            TransportClass::classify_path("/api/orchestration/threads/t1/diff?toTurnCount=3"),
            TransportClass::BulkSnapshot
        );
        assert_eq!(
            TransportClass::classify_path("/api/orchestration/threads/t1/snapshot"),
            TransportClass::BulkSnapshot
        );
        assert!(
            TransportClass::Control.quic_stream_priority()
                > TransportClass::Terminal.quic_stream_priority()
        );
        assert!(
            TransportClass::Terminal.quic_stream_priority()
                > TransportClass::RealtimeMedia.quic_stream_priority()
        );
    }
}
