//! Pipelined `quinn-bulk` + `oxbulk-core` semantic parallel bulk transfer plane for T3 Code.
//!
//! Features:
//! - Up to 8 concurrent bidirectional transfers over QUIC DATAGRAMs with reactive GF(2^8) MDS
//!   FEC, seekable Zstd frames (with automatic incompressible raw bypass), and BLAKE3 verification.
//! - Priority-aware lane scheduler reserving express lanes for Priority 0 transfers (shell
//!   snapshot, active bounded thread, terminal scrollback) so background file transfers or APK
//!   updates cannot starve critical UI paint.
//! - Multi-object DAG batch transfers (`BatchBulkSender` + `MultiObjectSpooledSink`) with
//!   explicit per-object priorities and dependency edges.
//! - Direct-to-disk `FileBulkSender` / `FileBulkReceiver` transfers with zero intermediate copies.

use std::collections::BTreeMap;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use oxbulk_core::{MemoryBudget, ObjectCompression, PathKind};
use quinn_bulk::{
    BatchBulkSender, BulkConfig, BulkSidecarDriver, BulkSink, BulkSource, CcTelemetryBridge,
    CcTelemetrySnapshot, DelayTargetMode, FileBulkReceiver, FileBulkSender, TransferStats,
};
use serde::Serialize;
use tempfile::SpooledTempFile;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::semantic::BulkPriority;
use crate::transport::DEFAULT_BULK_MEMORY_BYTES;
use crate::update_profile::{ProfilerHandle, STALL_THRESHOLD_MS, TransferPhase, WaitKind};

/// Maximum concurrent pipelined bulk transfers negotiated per bulk sidecar.
pub const DEFAULT_BULK_PIPELINE_DEPTH: usize = 8;

/// Fallback HTTP body threshold (bytes) when no explicit `X-T3-Transport-Class` is declared.
pub const DEFAULT_BULK_THRESHOLD_BYTES: u64 = 64 * 1024;

/// Lower threshold (bytes) when T3 explicitly declares `bulk-snapshot` or `bulk-file`.
pub const EXPLICIT_SEMANTIC_BULK_THRESHOLD_BYTES: u64 = 16 * 1024;

/// Keep spooled bulk payloads up to 2 MiB in RAM; spill larger payloads to an unlinked temp file.
pub const BULK_SPOOL_RAM_THRESHOLD: usize = 2 * 1024 * 1024;

/// Hard safety ceiling for a single bulk HTTP payload (1 GiB).
pub const MAX_BULK_OBJECT_BYTES: u64 = 1024 * 1024 * 1024;

/// Per-transfer deadline on the bulk sidecar so a dead path never wedges a lane forever.
pub const BULK_TRANSFER_TIMEOUT: Duration = Duration::from_secs(300);

/// Extended deadline for large direct-to-disk transfers (e.g. 116 MB Android APK over cellular).
pub const DIRECT_FILE_TRANSFER_TIMEOUT: Duration = Duration::from_secs(1_200);

const LARGE_BULK_TIMEOUT_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024;

fn transfer_timeout_for_len(total_len: u64) -> Duration {
    if total_len > LARGE_BULK_TIMEOUT_THRESHOLD_BYTES {
        DIRECT_FILE_TRANSFER_TIMEOUT
    } else {
        BULK_TRANSFER_TIMEOUT
    }
}

const BIND_REQ_MAGIC: [u8; 4] = *b"T3B1";
const BIND_ACK_MAGIC: [u8; 4] = *b"T3BA";

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BulkMetricsSnapshot {
    pub bulk_ready: bool,
    pub bulk_pipeline_depth: u32,
    pub bulk_transfers_sent: u64,
    pub bulk_transfers_received: u64,
    pub bulk_bytes_sent: u64,
    pub bulk_bytes_received: u64,
    pub bulk_mds_parities_sent: u64,
    pub bulk_retransmits: u64,
    pub bulk_active_transfers: u64,
    pub bulk_goodput_mbps: f64,
    pub bulk_priority_0_transfers: u64,
    pub bulk_batch_transfers: u64,
    pub direct_file_transfers: u64,
    pub bulk_file_transfers: u64,
}

#[derive(Default)]
pub struct BulkMetricsAtomic {
    transfers_sent: AtomicU64,
    transfers_received: AtomicU64,
    bytes_sent: AtomicU64,
    bytes_received: AtomicU64,
    mds_parities_sent: AtomicU64,
    retransmits: AtomicU64,
    active_transfers: AtomicU64,
    last_goodput_kbps: AtomicU64,
    priority_0_transfers: AtomicU64,
    batch_transfers: AtomicU64,
    direct_file_transfers: AtomicU64,
    file_transfers: AtomicU64,
}

impl BulkMetricsAtomic {
    pub fn record_send(&self, stats: &TransferStats, priority: BulkPriority) {
        self.transfers_sent.fetch_add(1, Ordering::Relaxed);
        self.bytes_sent
            .fetch_add(stats.bytes_transferred, Ordering::Relaxed);
        self.mds_parities_sent
            .fetch_add(stats.mds_parities_sent, Ordering::Relaxed);
        self.retransmits
            .fetch_add(stats.retransmits, Ordering::Relaxed);
        if priority.is_express() {
            self.priority_0_transfers.fetch_add(1, Ordering::Relaxed);
        }
        let kbps = (stats.goodput_bps / 1_000.0).max(0.0) as u64;
        if kbps > 0 {
            self.last_goodput_kbps.store(kbps, Ordering::Relaxed);
        }
    }

    pub fn record_receive(&self, stats: &TransferStats) {
        self.record_receive_with_priority(stats, BulkPriority::INTERACTIVE);
    }

    pub fn record_receive_with_priority(&self, stats: &TransferStats, priority: BulkPriority) {
        self.transfers_received.fetch_add(1, Ordering::Relaxed);
        self.bytes_received
            .fetch_add(stats.bytes_transferred, Ordering::Relaxed);
        if priority.is_express() {
            self.priority_0_transfers.fetch_add(1, Ordering::Relaxed);
        }
        let kbps = (stats.goodput_bps / 1_000.0).max(0.0) as u64;
        if kbps > 0 {
            self.last_goodput_kbps.store(kbps, Ordering::Relaxed);
        }
    }

    pub fn record_batch(&self) {
        self.batch_transfers.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_direct_file(&self) {
        self.direct_file_transfers.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_file_transfer(&self) {
        self.file_transfers.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self, ready: bool, pipeline_depth: usize) -> BulkMetricsSnapshot {
        BulkMetricsSnapshot {
            bulk_ready: ready,
            bulk_pipeline_depth: if ready { pipeline_depth as u32 } else { 0 },
            bulk_transfers_sent: self.transfers_sent.load(Ordering::Relaxed),
            bulk_transfers_received: self.transfers_received.load(Ordering::Relaxed),
            bulk_bytes_sent: self.bytes_sent.load(Ordering::Relaxed),
            bulk_bytes_received: self.bytes_received.load(Ordering::Relaxed),
            bulk_mds_parities_sent: self.mds_parities_sent.load(Ordering::Relaxed),
            bulk_retransmits: self.retransmits.load(Ordering::Relaxed),
            bulk_active_transfers: self.active_transfers.load(Ordering::Relaxed),
            bulk_goodput_mbps: (self.last_goodput_kbps.load(Ordering::Relaxed) as f64) / 1_000.0,
            bulk_priority_0_transfers: self.priority_0_transfers.load(Ordering::Relaxed),
            bulk_batch_transfers: self.batch_transfers.load(Ordering::Relaxed),
            direct_file_transfers: self.direct_file_transfers.load(Ordering::Relaxed),
            bulk_file_transfers: self.file_transfers.load(Ordering::Relaxed),
        }
    }
}

struct ActiveTransferGuard(Arc<BulkMetricsAtomic>);

impl ActiveTransferGuard {
    fn enter(metrics: &Arc<BulkMetricsAtomic>) -> Self {
        metrics.active_transfers.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(metrics))
    }
}

impl Drop for ActiveTransferGuard {
    fn drop(&mut self) {
        self.0.active_transfers.fetch_sub(1, Ordering::Relaxed);
    }
}

/// [`BulkSource`] backed by a [`SpooledTempFile`] with semantic priority and optional DAG deps.
pub struct SpooledBulkSource {
    object_id: u32,
    file: SpooledTempFile,
    total_len: u64,
    priority: u32,
    deps: Vec<u32>,
}

impl SpooledBulkSource {
    pub fn new(object_id: u32, file: SpooledTempFile, total_len: u64) -> Self {
        Self {
            object_id,
            file,
            total_len,
            priority: BulkPriority::INTERACTIVE.as_u32(),
            deps: Vec::new(),
        }
    }

    pub fn with_priority(mut self, priority: BulkPriority) -> Self {
        self.priority = priority.as_u32();
        self
    }

    pub fn with_deps(mut self, deps: Vec<u32>) -> Self {
        self.deps = deps;
        self
    }
}

impl BulkSource for SpooledBulkSource {
    fn object_id(&self) -> u32 {
        self.object_id
    }

    fn total_len(&self) -> u64 {
        self.total_len
    }

    fn priority(&self) -> u32 {
        self.priority
    }

    fn deps(&self) -> &[u32] {
        &self.deps
    }

    fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Bytes> {
        self.file.seek(SeekFrom::Start(offset))?;
        let avail = self.total_len.saturating_sub(offset) as usize;
        let to_read = len.min(avail);
        let mut buf = vec![0u8; to_read];
        self.file.read_exact(&mut buf)?;
        Ok(Bytes::from(buf))
    }
}

/// [`BulkSink`] writing out-of-order frames into a [`SpooledTempFile`] with whole-object BLAKE3
/// integrity verification and hard byte limit enforcement.
pub struct SpooledBulkSink {
    expected_object_id: u32,
    max_bytes: u64,
    file: SpooledTempFile,
    highest_end: u64,
    verified_blake3: Option<[u8; 32]>,
}

impl SpooledBulkSink {
    pub fn new(expected_object_id: u32, max_bytes: u64) -> Self {
        Self {
            expected_object_id,
            max_bytes: max_bytes.min(MAX_BULK_OBJECT_BYTES),
            file: tempfile::spooled_tempfile(BULK_SPOOL_RAM_THRESHOLD),
            highest_end: 0,
            verified_blake3: None,
        }
    }

    pub fn into_rewound_file(mut self) -> io::Result<(SpooledTempFile, u64)> {
        self.file.flush()?;
        self.file.seek(SeekFrom::Start(0))?;
        Ok((self.file, self.highest_end))
    }

    fn check_object(&self, object_id: u32) -> io::Result<()> {
        if self.verified_blake3.is_some() || object_id != self.expected_object_id {
            return Err(io::Error::other("unexpected bulk object id"));
        }
        Ok(())
    }
}

impl BulkSink for SpooledBulkSink {
    fn write_at(&mut self, object_id: u32, offset: u64, data: &[u8]) -> io::Result<()> {
        self.check_object(object_id)?;
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| io::Error::other("bulk sink offset overflow"))?;
        if end > self.max_bytes {
            return Err(io::Error::other("bulk sink byte limit exceeded"));
        }
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.write_all(data)?;
        if end > self.highest_end {
            self.highest_end = end;
        }
        Ok(())
    }

    fn verify_blake3(&mut self, object_id: u32) -> io::Result<Option<[u8; 32]>> {
        self.check_object(object_id)?;
        self.file.flush()?;
        self.file.seek(SeekFrom::Start(0))?;
        let mut hasher = blake3::Hasher::new();
        let mut buf = [0u8; 64 * 1024];
        let mut remaining = self.highest_end;
        while remaining > 0 {
            let chunk = (remaining as usize).min(buf.len());
            let n = self.file.read(&mut buf[..chunk])?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            remaining -= n as u64;
        }
        Ok(Some(*hasher.finalize().as_bytes()))
    }

    fn finish_object(
        &mut self,
        object_id: u32,
        verified_blake3: [u8; 32],
        total_bytes: u64,
    ) -> io::Result<()> {
        self.check_object(object_id)?;
        if total_bytes > self.max_bytes || self.highest_end != total_bytes {
            return Err(io::Error::other("bulk object length mismatch"));
        }
        if self.verify_blake3(object_id)? != Some(verified_blake3) {
            return Err(io::Error::other("bulk object blake3 mismatch"));
        }
        self.verified_blake3 = Some(verified_blake3);
        Ok(())
    }
}

/// Multi-object [`BulkSink`] collecting all objects of a [`BatchBulkSender`] DAG transfer into
/// independent [`SpooledTempFile`]s with per-object BLAKE3 verification.
pub struct MultiObjectSpooledSink {
    max_per_object: u64,
    entries: BTreeMap<u32, SpooledBulkSink>,
}

impl MultiObjectSpooledSink {
    pub fn new(expected_ids: &[u32], max_per_object: u64) -> Self {
        let mut entries = BTreeMap::new();
        for &id in expected_ids {
            entries.insert(id, SpooledBulkSink::new(id, max_per_object));
        }
        Self {
            max_per_object,
            entries,
        }
    }

    pub fn into_files(self) -> io::Result<BTreeMap<u32, (SpooledTempFile, u64)>> {
        let mut out = BTreeMap::new();
        for (id, sink) in self.entries {
            out.insert(id, sink.into_rewound_file()?);
        }
        Ok(out)
    }
}

impl BulkSink for MultiObjectSpooledSink {
    fn write_at(&mut self, object_id: u32, offset: u64, data: &[u8]) -> io::Result<()> {
        let sink = self
            .entries
            .get_mut(&object_id)
            .ok_or_else(|| io::Error::other(format!("unexpected batch object id {object_id}")))?;
        let _ = self.max_per_object;
        sink.write_at(object_id, offset, data)
    }

    fn verify_blake3(&mut self, object_id: u32) -> io::Result<Option<[u8; 32]>> {
        let sink = self
            .entries
            .get_mut(&object_id)
            .ok_or_else(|| io::Error::other(format!("unexpected batch object id {object_id}")))?;
        sink.verify_blake3(object_id)
    }

    fn finish_object(
        &mut self,
        object_id: u32,
        verified_blake3: [u8; 32],
        total_bytes: u64,
    ) -> io::Result<()> {
        let sink = self
            .entries
            .get_mut(&object_id)
            .ok_or_else(|| io::Error::other(format!("unexpected batch object id {object_id}")))?;
        sink.finish_object(object_id, verified_blake3, total_bytes)
    }
}

/// Pipelined bulk sidecar controller with priority express lanes, DAG batching, and direct disk I/O.
pub struct BulkPlane {
    conn: quinn::Connection,
    driver: BulkSidecarDriver,
    cc_bridge: Option<Arc<CcTelemetryBridge>>,
    pipeline_depth: usize,
    regular_permits: Arc<Semaphore>,
    express_permits: Arc<Semaphore>,
    next_transfer_id: AtomicU32,
    metrics: Arc<BulkMetricsAtomic>,
}

impl BulkPlane {
    fn build_bulk_config(rtt_hint: Duration) -> BulkConfig {
        BulkConfig {
            budget: MemoryBudget::new(DEFAULT_BULK_MEMORY_BYTES, DEFAULT_BULK_MEMORY_BYTES),
            chunk_size: 1088,
            // Independent seekable 256 KiB zstd frames with automatic incompressible raw bypass.
            compression: ObjectCompression::ZstdFrames {
                frame_raw_bytes: 256 * 1024,
            },
            delay_target_mode: DelayTargetMode::InteractiveCoexistence,
            fallback_uni_streams: 4,
            rtt_hint: rtt_hint.max(Duration::from_millis(5)),
            path_kind: PathKind::DirectUdp,
            max_decompressed_frame_bytes: 1024 * 1024,
        }
    }

    /// Create a client-side pipelined bulk plane (allocates odd transfer IDs: 1, 3, 5, ...).
    pub fn new_client(
        conn: quinn::Connection,
        cc_bridge: Option<Arc<CcTelemetryBridge>>,
        rtt_hint: Duration,
        requested_depth: usize,
        metrics: Arc<BulkMetricsAtomic>,
    ) -> Self {
        Self::new_inner(
            conn,
            cc_bridge.clone(),
            cc_bridge,
            rtt_hint,
            requested_depth,
            true,
            metrics,
        )
    }

    /// Create a server-side pipelined bulk plane (allocates even transfer IDs: 2, 4, 6, ...).
    pub fn new_server(
        conn: quinn::Connection,
        rtt_hint: Duration,
        requested_depth: usize,
        metrics: Arc<BulkMetricsAtomic>,
    ) -> Self {
        Self::new_inner(conn, None, None, rtt_hint, requested_depth, false, metrics)
    }

    /// Create a server-side pipelined bulk plane with an optional read-only CC telemetry handle.
    pub fn new_server_with_telemetry(
        conn: quinn::Connection,
        telemetry_cc_bridge: Option<Arc<CcTelemetryBridge>>,
        rtt_hint: Duration,
        requested_depth: usize,
        metrics: Arc<BulkMetricsAtomic>,
    ) -> Self {
        Self::new_inner(
            conn,
            None,
            telemetry_cc_bridge,
            rtt_hint,
            requested_depth,
            false,
            metrics,
        )
    }

    fn new_inner(
        conn: quinn::Connection,
        driver_cc_bridge: Option<Arc<CcTelemetryBridge>>,
        telemetry_cc_bridge: Option<Arc<CcTelemetryBridge>>,
        rtt_hint: Duration,
        requested_depth: usize,
        is_client: bool,
        metrics: Arc<BulkMetricsAtomic>,
    ) -> Self {
        let cfg = Self::build_bulk_config(rtt_hint);
        let mut driver = BulkSidecarDriver::from_single(conn.clone(), cfg);
        if let Some(bridge) = driver_cc_bridge {
            driver = driver.with_cc_bridges(vec![Some(bridge)]);
        }
        let target_depth = requested_depth.clamp(1, DEFAULT_BULK_PIPELINE_DEPTH);
        let driver = if target_depth > 1 && driver.supports_pipeline() {
            driver.pipeline(target_depth)
        } else {
            driver
        };
        let actual_depth = driver.pipeline_depth();
        // Reserve 2 lanes for reverse-direction traffic when depth >= 4, and split our send lanes
        // into regular + express (Priority 0) so critical UI paint never starves behind background bulk.
        let total_send = if actual_depth >= 4 {
            actual_depth - 2
        } else {
            actual_depth
        };
        let (regular, express) = if total_send >= 4 {
            (total_send - 2, 2)
        } else if total_send >= 2 {
            (total_send - 1, 1)
        } else {
            (1, 0)
        };
        let start_id = if is_client { 1 } else { 2 };
        Self {
            conn,
            driver,
            cc_bridge: telemetry_cc_bridge,
            pipeline_depth: actual_depth,
            regular_permits: Arc::new(Semaphore::new(regular)),
            express_permits: Arc::new(Semaphore::new(express)),
            next_transfer_id: AtomicU32::new(start_id),
            metrics,
        }
    }

    pub fn cc_telemetry(&self) -> Option<CcTelemetrySnapshot> {
        self.cc_bridge.as_ref().map(|b| b.snapshot())
    }

    pub fn will_use_uni_fallback(&self) -> bool {
        self.driver.will_use_uni_fallback()
    }

    pub fn is_alive(&self) -> bool {
        self.conn.close_reason().is_none()
    }

    pub fn pipeline_depth(&self) -> usize {
        self.pipeline_depth
    }

    pub fn connection(&self) -> &quinn::Connection {
        &self.conn
    }

    pub fn metrics(&self) -> BulkMetricsSnapshot {
        self.metrics.snapshot(self.is_alive(), self.pipeline_depth)
    }

    /// Priority-aware non-blocking lane reservation:
    /// - Priority 1/2 use `regular_permits`.
    /// - Priority 0 (critical UI snapshots/terminal scrollback) tries `regular_permits` first
    ///   and falls through to the reserved `express_permits` so it never blocks behind files/APKs.
    pub fn try_reserve_send(&self, priority: BulkPriority) -> Option<(u32, OwnedSemaphorePermit)> {
        if !self.is_alive() {
            return None;
        }
        let permit = Arc::clone(&self.regular_permits)
            .try_acquire_owned()
            .ok()
            .or_else(|| {
                if priority.is_express() {
                    Arc::clone(&self.express_permits).try_acquire_owned().ok()
                } else {
                    None
                }
            })?;
        let id = self.allocate_transfer_id();
        Some((id, permit))
    }

    /// Await a send lane for high-level operations (direct file / DAG batch) with priority.
    pub async fn acquire_send(
        &self,
        priority: BulkPriority,
    ) -> Result<(u32, OwnedSemaphorePermit), String> {
        if !self.is_alive() {
            return Err("bulk sidecar closed".to_string());
        }
        if let Some(reserved) = self.try_reserve_send(priority) {
            return Ok(reserved);
        }
        let permit = if priority.is_express() {
            tokio::select! {
                p = Arc::clone(&self.express_permits).acquire_owned() => p,
                p = Arc::clone(&self.regular_permits).acquire_owned() => p,
            }
        } else {
            Arc::clone(&self.regular_permits).acquire_owned().await
        }
        .map_err(|_| "bulk semaphore closed".to_string())?;
        Ok((self.allocate_transfer_id(), permit))
    }

    fn allocate_transfer_id(&self) -> u32 {
        loop {
            let cur = self.next_transfer_id.fetch_add(2, Ordering::Relaxed);
            if cur != 0 {
                return cur;
            }
        }
    }

    /// Send a single spooled object over `quinn-bulk` with explicit semantic priority.
    pub async fn send_spooled(
        &self,
        transfer_id: u32,
        file: SpooledTempFile,
        total_len: u64,
        priority: BulkPriority,
    ) -> Result<TransferStats, String> {
        self.send_spooled_profiled(transfer_id, file, total_len, priority, None)
            .await
    }

    /// Send a single spooled object over `quinn-bulk` with optional transfer profiling.
    pub async fn send_spooled_profiled(
        &self,
        transfer_id: u32,
        file: SpooledTempFile,
        total_len: u64,
        priority: BulkPriority,
        profiler: Option<ProfilerHandle>,
    ) -> Result<TransferStats, String> {
        let _active = ActiveTransferGuard::enter(&self.metrics);
        let source = SpooledBulkSource::new(transfer_id, file, total_len).with_priority(priority);
        let send_fut = async {
            if let Some(ref handle) = profiler {
                let wrapped = ProfiledBulkSource::new(source, handle.clone());
                self.driver.send_object(transfer_id, wrapped).await
            } else {
                self.driver.send_object(transfer_id, source).await
            }
        };
        let send_started = Instant::now();
        let stats = tokio::time::timeout(transfer_timeout_for_len(total_len), send_fut)
            .await
            .map_err(|_| format!("bulk send transfer {transfer_id} timed out"))?
            .map_err(|e| format!("bulk send transfer {transfer_id} failed: {e}"))?;
        if let Some(ref handle) = profiler {
            let prep_ms = {
                let mut done_ms = None;
                handle.update_milestones(|m| {
                    done_ms = m.bulk_prep_done_ms;
                });
                done_ms
            };
            let quic_phase_dur = match prep_ms {
                Some(prep_done) => Duration::from_millis(handle.elapsed_ms().saturating_sub(prep_done)),
                None => send_started.elapsed(),
            };
            handle.add_wait(WaitKind::QuicWrite, quic_phase_dur);
            handle.set_bytes(stats.bytes_transferred);
        }
        self.metrics.record_send(&stats, priority);
        Ok(stats)
    }

    /// Send a single spooled object and optionally attribute it to the bulk-file counter.
    pub async fn send_spooled_classified(
        &self,
        transfer_id: u32,
        file: SpooledTempFile,
        total_len: u64,
        priority: BulkPriority,
        is_file: bool,
    ) -> Result<TransferStats, String> {
        let stats = self
            .send_spooled(transfer_id, file, total_len, priority)
            .await?;
        if is_file {
            self.metrics.record_file_transfer();
        }
        Ok(stats)
    }

    /// Send multiple objects in ONE coordinated [`BatchBulkSender`] DAG transfer with explicit
    /// priorities and dependency edges.
    pub async fn send_batch_spooled(
        &self,
        transfer_id: u32,
        objects: Vec<SpooledBulkSource>,
    ) -> Result<TransferStats, String> {
        let _active = ActiveTransferGuard::enter(&self.metrics);
        let mut batch = BatchBulkSender::new();
        let mut highest_priority = BulkPriority::BACKGROUND;
        for obj in objects {
            if obj.priority() == 0 {
                highest_priority = BulkPriority::CRITICAL;
            } else if obj.priority() == 1 && highest_priority > BulkPriority::INTERACTIVE {
                highest_priority = BulkPriority::INTERACTIVE;
            }
            batch.push(obj);
        }
        let stats = tokio::time::timeout(
            BULK_TRANSFER_TIMEOUT,
            batch.send(&self.driver, transfer_id),
        )
        .await
        .map_err(|_| format!("bulk DAG batch transfer {transfer_id} timed out"))?
        .map_err(|e| format!("bulk DAG batch transfer {transfer_id} failed: {e}"))?;
        self.metrics.record_send(&stats, highest_priority);
        self.metrics.record_batch();
        Ok(stats)
    }

    /// Receive multiple objects of a coordinated DAG batch transfer into independent spooled files.
    pub async fn receive_batch_spooled(
        &self,
        transfer_id: u32,
        expected_object_ids: &[u32],
        max_per_object: u64,
    ) -> Result<(BTreeMap<u32, (SpooledTempFile, u64)>, TransferStats), String> {
        self.receive_batch_spooled_with_priority(
            transfer_id,
            expected_object_ids,
            max_per_object,
            BulkPriority::INTERACTIVE,
        )
        .await
    }

    /// Receive multiple objects of a coordinated DAG batch transfer with semantic priority accounting.
    pub async fn receive_batch_spooled_with_priority(
        &self,
        transfer_id: u32,
        expected_object_ids: &[u32],
        max_per_object: u64,
        priority: BulkPriority,
    ) -> Result<(BTreeMap<u32, (SpooledTempFile, u64)>, TransferStats), String> {
        let _active = ActiveTransferGuard::enter(&self.metrics);
        let mut sink = MultiObjectSpooledSink::new(expected_object_ids, max_per_object);
        let fut = async {
            if self.pipeline_depth > 1 {
                self.driver
                    .receive_transfer_into_sink(transfer_id, &mut sink)
                    .await
            } else {
                self.driver.receive_into_sink(&mut sink).await
            }
        };
        let stats = tokio::time::timeout(BULK_TRANSFER_TIMEOUT, fut)
            .await
            .map_err(|_| format!("bulk DAG batch receive {transfer_id} timed out"))?
            .map_err(|e| format!("bulk DAG batch receive {transfer_id} failed: {e}"))?;
        let files = sink
            .into_files()
            .map_err(|e| format!("bulk DAG batch rewind failed: {e}"))?;
        self.metrics.record_receive_with_priority(&stats, priority);
        self.metrics.record_batch();
        Ok((files, stats))
    }

    /// Receive a single spooled object by transfer ID.
    pub async fn receive_spooled(
        &self,
        transfer_id: u32,
        max_bytes: u64,
    ) -> Result<(SpooledTempFile, u64, TransferStats), String> {
        self.receive_spooled_classified(transfer_id, max_bytes, BulkPriority::INTERACTIVE, false)
            .await
    }

    /// Receive a single spooled object by transfer ID with semantic priority & file accounting.
    pub async fn receive_spooled_classified(
        &self,
        transfer_id: u32,
        max_bytes: u64,
        priority: BulkPriority,
        is_file: bool,
    ) -> Result<(SpooledTempFile, u64, TransferStats), String> {
        self.receive_spooled_profiled(transfer_id, max_bytes, priority, is_file, None)
            .await
    }

    /// Receive a single spooled object by transfer ID with optional transfer profiling.
    pub async fn receive_spooled_profiled(
        &self,
        transfer_id: u32,
        max_bytes: u64,
        priority: BulkPriority,
        is_file: bool,
        profiler: Option<ProfilerHandle>,
    ) -> Result<(SpooledTempFile, u64, TransferStats), String> {
        let _active = ActiveTransferGuard::enter(&self.metrics);
        let mut sink = ProfiledSpooledBulkSink {
            inner: SpooledBulkSink::new(transfer_id, max_bytes),
            profiler: profiler.clone(),
            last_write_done: Instant::now(),
            bytes_written: 0,
        };
        if let Some(ref handle) = profiler {
            handle.set_phase(TransferPhase::QuicRead);
        }
        let fut = async {
            if self.pipeline_depth > 1 {
                self.driver
                    .receive_transfer_into_sink(transfer_id, &mut sink)
                    .await
            } else {
                self.driver.receive_into_sink(&mut sink).await
            }
        };
        let stats = tokio::time::timeout(transfer_timeout_for_len(max_bytes), fut)
            .await
            .map_err(|_| format!("bulk receive transfer {transfer_id} timed out"))?
            .map_err(|e| format!("bulk receive transfer {transfer_id} failed: {e}"))?;
        let (file, len) = sink
            .inner
            .into_rewound_file()
            .map_err(|e| format!("bulk receive spool rewind failed: {e}"))?;
        self.metrics.record_receive_with_priority(&stats, priority);
        if is_file {
            self.metrics.record_file_transfer();
        }
        Ok((file, len, stats))
    }

    /// Direct-from-disk upload via [`FileBulkSender`] (zero intermediate loopback buffering).
    pub async fn send_file_path(
        &self,
        transfer_id: u32,
        src_path: &Path,
        priority: BulkPriority,
    ) -> Result<TransferStats, String> {
        let _active = ActiveTransferGuard::enter(&self.metrics);
        let sender = FileBulkSender::open(transfer_id, src_path)
            .map_err(|e| format!("failed to open source file {}: {e}", src_path.display()))?
            .with_priority(priority.as_u32());
        let stats = tokio::time::timeout(
            DIRECT_FILE_TRANSFER_TIMEOUT,
            sender.send(&self.driver, transfer_id),
        )
        .await
        .map_err(|_| format!("direct file send {transfer_id} timed out"))?
        .map_err(|e| format!("direct file send {transfer_id} failed: {e}"))?;
        self.metrics.record_send(&stats, priority);
        self.metrics.record_direct_file();
        self.metrics.record_file_transfer();
        Ok(stats)
    }

    /// Direct-to-disk download via [`FileBulkReceiver`] (zero intermediate RAM/HTTP copies).
    pub async fn receive_file_path(
        &self,
        transfer_id: u32,
        dest_path: &Path,
    ) -> Result<(TransferStats, [u8; 32]), String> {
        self.receive_file_path_with_priority_and_progress(
            transfer_id,
            dest_path,
            BulkPriority::INTERACTIVE,
            None,
        )
        .await
    }

    /// Direct-to-disk download via [`FileBulkReceiver`] with live written-byte progress updates.
    pub async fn receive_file_path_with_progress(
        &self,
        transfer_id: u32,
        dest_path: &Path,
        progress_bytes: Option<Arc<AtomicU64>>,
    ) -> Result<(TransferStats, [u8; 32]), String> {
        self.receive_file_path_with_priority_and_progress(
            transfer_id,
            dest_path,
            BulkPriority::INTERACTIVE,
            progress_bytes,
        )
        .await
    }

    /// Direct-to-disk download via [`FileBulkReceiver`] with priority accounting and progress updates.
    pub async fn receive_file_path_with_priority_and_progress(
        &self,
        transfer_id: u32,
        dest_path: &Path,
        priority: BulkPriority,
        progress_bytes: Option<Arc<AtomicU64>>,
    ) -> Result<(TransferStats, [u8; 32]), String> {
        self.receive_file_path_profiled(transfer_id, dest_path, priority, progress_bytes, None)
            .await
    }

    /// Direct-to-disk download via [`FileBulkReceiver`] with priority, live progress, and profiler.
    pub async fn receive_file_path_profiled(
        &self,
        transfer_id: u32,
        dest_path: &Path,
        priority: BulkPriority,
        progress_bytes: Option<Arc<AtomicU64>>,
        profiler: Option<ProfilerHandle>,
    ) -> Result<(TransferStats, [u8; 32]), String> {
        let _active = ActiveTransferGuard::enter(&self.metrics);
        if let Some(parent) = dest_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let inner = FileBulkReceiver::create(dest_path)
            .map_err(|e| format!("failed to create dest file {}: {e}", dest_path.display()))?;
        if let Some(ref handle) = profiler {
            handle.set_phase(TransferPhase::QuicRead);
        }
        let mut receiver = ProgressFileBulkReceiver {
            inner,
            progress_bytes,
            profiler,
            last_write_done: Instant::now(),
            bytes_written: 0,
        };
        let fut = async {
            if self.pipeline_depth > 1 {
                self.driver
                    .receive_transfer_into_sink(transfer_id, &mut receiver)
                    .await
            } else {
                self.driver.receive_into_sink(&mut receiver).await
            }
        };
        let stats = tokio::time::timeout(DIRECT_FILE_TRANSFER_TIMEOUT, fut)
            .await
            .map_err(|_| format!("direct file receive {transfer_id} timed out"))?
            .map_err(|e| format!("direct file receive {transfer_id} failed: {e}"))?;
        let blake3_hash = receiver
            .inner
            .verified_blake3()
            .ok_or_else(|| "direct file receiver missing verified blake3 digest".to_string())?;
        self.metrics.record_receive_with_priority(&stats, priority);
        self.metrics.record_direct_file();
        self.metrics.record_file_transfer();
        Ok((stats, blake3_hash))
    }
}

struct ProfiledBulkSource {
    inner: SpooledBulkSource,
    profiler: ProfilerHandle,
    started: bool,
    last_read_done: Option<Instant>,
    bytes_read: u64,
}

impl ProfiledBulkSource {
    fn new(inner: SpooledBulkSource, profiler: ProfilerHandle) -> Self {
        Self {
            inner,
            profiler,
            started: false,
            last_read_done: None,
            bytes_read: 0,
        }
    }
}

impl BulkSource for ProfiledBulkSource {
    fn object_id(&self) -> u32 {
        self.inner.object_id()
    }

    fn total_len(&self) -> u64 {
        self.inner.total_len()
    }

    fn priority(&self) -> u32 {
        self.inner.priority()
    }

    fn deps(&self) -> &[u32] {
        self.inner.deps()
    }

    fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Bytes> {
        let entry = Instant::now();
        if !self.started {
            self.started = true;
            let now_ms = self.profiler.elapsed_ms();
            self.profiler.set_phase(TransferPhase::FecEncode);
            self.profiler.update_milestones(|m| {
                m.bulk_prep_start_ms = Some(now_ms);
            });
        } else if let Some(prev) = self.last_read_done {
            self.profiler
                .add_wait(WaitKind::FecEncode, entry.saturating_duration_since(prev));
        }
        let start_ms = self.profiler.elapsed_ms();
        let bytes_before = self.bytes_read;
        let out = self.inner.read_at(offset, len)?;
        let elapsed = entry.elapsed();
        self.profiler.add_wait(WaitKind::DiskRead, elapsed);
        self.bytes_read = self.bytes_read.saturating_add(out.len() as u64);
        self.profiler.add_prep_bytes(out.len() as u64);
        if elapsed.as_millis() as u64 >= STALL_THRESHOLD_MS {
            self.profiler.record_blocking_stall(
                TransferPhase::DiskRead,
                start_ms,
                self.profiler.elapsed_ms(),
                bytes_before,
                self.bytes_read,
                Some("bulk source spool read_at stall".to_string()),
            );
        }
        self.last_read_done = Some(Instant::now());
        Ok(out)
    }
}

impl Drop for ProfiledBulkSource {
    fn drop(&mut self) {
        if let Some(prev) = self.last_read_done {
            self.profiler
                .add_wait(WaitKind::FecEncode, prev.elapsed());
        }
        let now_ms = self.profiler.elapsed_ms();
        self.profiler.update_milestones(|m| {
            m.bulk_prep_done_ms = Some(now_ms);
            if m.first_quic_write_ms.is_none() {
                m.first_quic_write_ms = Some(now_ms);
            }
        });
        self.profiler.set_phase(TransferPhase::QuicWrite);
    }
}

struct ProfiledSpooledBulkSink {
    inner: SpooledBulkSink,
    profiler: Option<ProfilerHandle>,
    last_write_done: Instant,
    bytes_written: u64,
}

impl BulkSink for ProfiledSpooledBulkSink {
    fn write_at(&mut self, object_id: u32, offset: u64, data: &[u8]) -> io::Result<()> {
        let entry = Instant::now();
        let start_ms = self.profiler.as_ref().map(ProfilerHandle::elapsed_ms);
        if let Some(ref p) = self.profiler {
            p.add_wait(
                WaitKind::QuicRead,
                entry.saturating_duration_since(self.last_write_done),
            );
            p.set_phase(TransferPhase::DiskWrite);
        }
        let bytes_before = self.bytes_written;
        self.inner.write_at(object_id, offset, data)?;
        let elapsed = entry.elapsed();
        self.bytes_written = self.bytes_written.saturating_add(data.len() as u64);
        if let Some(ref p) = self.profiler {
            p.add_wait(WaitKind::DiskWrite, elapsed);
            p.add_bytes(data.len() as u64);
            if elapsed.as_millis() as u64 >= STALL_THRESHOLD_MS
                && let Some(s_ms) = start_ms
            {
                p.record_blocking_stall(
                    TransferPhase::DiskWrite,
                    s_ms,
                    p.elapsed_ms(),
                    bytes_before,
                    self.bytes_written,
                    Some("bulk spooled sink write_at stall".to_string()),
                );
            }
            p.set_phase(TransferPhase::QuicRead);
        }
        self.last_write_done = Instant::now();
        Ok(())
    }

    fn verify_blake3(&mut self, object_id: u32) -> io::Result<Option<[u8; 32]>> {
        self.inner.verify_blake3(object_id)
    }

    fn finish_object(
        &mut self,
        object_id: u32,
        verified_blake3: [u8; 32],
        total_bytes: u64,
    ) -> io::Result<()> {
        let entry = Instant::now();
        if let Some(ref p) = self.profiler {
            p.set_phase(TransferPhase::Verifying);
        }
        let res = self
            .inner
            .finish_object(object_id, verified_blake3, total_bytes);
        if let Some(ref p) = self.profiler {
            p.add_wait(WaitKind::VerifyHash, entry.elapsed());
            p.set_bytes(total_bytes);
            p.set_phase(TransferPhase::Finishing);
        }
        res
    }
}

struct ProgressFileBulkReceiver {
    inner: FileBulkReceiver,
    progress_bytes: Option<Arc<AtomicU64>>,
    profiler: Option<ProfilerHandle>,
    last_write_done: Instant,
    bytes_written: u64,
}

impl BulkSink for ProgressFileBulkReceiver {
    fn write_at(&mut self, object_id: u32, offset: u64, data: &[u8]) -> io::Result<()> {
        let entry = Instant::now();
        let start_ms = self.profiler.as_ref().map(ProfilerHandle::elapsed_ms);
        if let Some(ref p) = self.profiler {
            p.add_wait(
                WaitKind::QuicRead,
                entry.saturating_duration_since(self.last_write_done),
            );
            p.set_phase(TransferPhase::DiskWrite);
        }
        let bytes_before = self.bytes_written;
        self.inner.write_at(object_id, offset, data)?;
        let elapsed = entry.elapsed();
        self.bytes_written = self.bytes_written.saturating_add(data.len() as u64);
        if let Some(counter) = &self.progress_bytes {
            counter.fetch_add(data.len() as u64, Ordering::Relaxed);
        }
        if let Some(ref p) = self.profiler {
            p.add_wait(WaitKind::DiskWrite, elapsed);
            p.add_bytes(data.len() as u64);
            if elapsed.as_millis() as u64 >= STALL_THRESHOLD_MS
                && let Some(s_ms) = start_ms
            {
                p.record_blocking_stall(
                    TransferPhase::DiskWrite,
                    s_ms,
                    p.elapsed_ms(),
                    bytes_before,
                    self.bytes_written,
                    Some("file bulk receiver write_at stall".to_string()),
                );
            }
            p.set_phase(TransferPhase::QuicRead);
        }
        self.last_write_done = Instant::now();
        Ok(())
    }

    fn verify_blake3(&mut self, object_id: u32) -> io::Result<Option<[u8; 32]>> {
        self.inner.verify_blake3(object_id)
    }

    fn finish_object(
        &mut self,
        object_id: u32,
        verified_blake3: [u8; 32],
        total_bytes: u64,
    ) -> io::Result<()> {
        let entry = Instant::now();
        let start_ms = self.profiler.as_ref().map(ProfilerHandle::elapsed_ms);
        if let Some(ref p) = self.profiler {
            p.set_phase(TransferPhase::Verifying);
        }
        let res = self
            .inner
            .finish_object(object_id, verified_blake3, total_bytes);
        let elapsed = entry.elapsed();
        if let Some(ref p) = self.profiler {
            p.add_wait(WaitKind::VerifyHash, elapsed);
            if elapsed.as_millis() as u64 >= STALL_THRESHOLD_MS
                && let Some(s_ms) = start_ms
            {
                p.record_blocking_stall(
                    TransferPhase::Verifying,
                    s_ms,
                    p.elapsed_ms(),
                    total_bytes,
                    total_bytes,
                    Some("file bulk receiver blake3 verify stall".to_string()),
                );
            }
            p.set_bytes(total_bytes);
            p.set_phase(TransferPhase::Finishing);
        }
        res?;
        if let Some(counter) = &self.progress_bytes {
            counter.store(total_bytes, Ordering::Relaxed);
        }
        Ok(())
    }
}

/// Send the client bulk sidecar bind request over a unidirectional stream (safe in 0-RTT because
/// binding an ephemeral `session_id` is idempotent and non-mutating).
pub async fn client_send_bulk_bind_req(
    bulk_conn: &quinn::Connection,
    session_id: [u8; 16],
    requested_depth: u8,
) -> Result<(), String> {
    let mut uni_tx = bulk_conn
        .open_uni()
        .await
        .map_err(|e| format!("open bulk bind uni-stream failed: {e}"))?;
    let mut frame = [0u8; 21];
    frame[..4].copy_from_slice(&BIND_REQ_MAGIC);
    frame[4..20].copy_from_slice(&session_id);
    frame[20] = requested_depth;
    uni_tx
        .write_all(&frame)
        .await
        .map_err(|e| format!("write bulk bind header failed: {e}"))?;
    uni_tx
        .finish()
        .map_err(|e| format!("finish bulk bind header failed: {e}"))?;
    Ok(())
}

/// Await the server's bulk sidecar bind acknowledgement.
pub async fn client_recv_bulk_bind_ack(bulk_conn: &quinn::Connection) -> Result<usize, String> {
    let mut uni_rx = tokio::time::timeout(Duration::from_secs(5), bulk_conn.accept_uni())
        .await
        .map_err(|_| "timed out waiting for bulk bind ack".to_string())?
        .map_err(|e| format!("accept bulk bind ack stream failed: {e}"))?;
    let mut ack = [0u8; 5];
    uni_rx
        .read_exact(&mut ack)
        .await
        .map_err(|e| format!("read bulk bind ack failed: {e}"))?;
    if ack[..4] != BIND_ACK_MAGIC {
        return Err("invalid bulk bind ack magic".to_string());
    }
    Ok(usize::from(ack[4]).clamp(1, DEFAULT_BULK_PIPELINE_DEPTH))
}

/// Client-side bulk sidecar session binding over ONE unidirectional stream prior to starting
/// [`BulkSidecarDriver::pipeline`].
pub async fn client_bind_bulk_sidecar(
    bulk_conn: &quinn::Connection,
    session_id: [u8; 16],
    requested_depth: u8,
) -> Result<usize, String> {
    client_send_bulk_bind_req(bulk_conn, session_id, requested_depth).await?;
    client_recv_bulk_bind_ack(bulk_conn).await
}

/// Server-side bulk sidecar session binding over ONE unidirectional stream prior to starting
/// [`BulkSidecarDriver::pipeline`].
pub async fn server_accept_bulk_bind(
    bulk_conn: &quinn::Connection,
) -> Result<([u8; 16], usize), String> {
    let mut uni_rx = tokio::time::timeout(Duration::from_secs(5), bulk_conn.accept_uni())
        .await
        .map_err(|_| "timed out waiting for client bulk bind header".to_string())?
        .map_err(|e| format!("accept bulk bind stream failed: {e}"))?;
    let mut frame = [0u8; 21];
    uni_rx
        .read_exact(&mut frame)
        .await
        .map_err(|e| format!("read bulk bind header failed: {e}"))?;
    if frame[..4] != BIND_REQ_MAGIC {
        return Err("invalid bulk bind magic".to_string());
    }
    let mut session_id = [0u8; 16];
    session_id.copy_from_slice(&frame[4..20]);
    let requested = usize::from(frame[20]).clamp(1, DEFAULT_BULK_PIPELINE_DEPTH);
    Ok((session_id, requested))
}

pub async fn server_send_bulk_bind_ack(
    bulk_conn: &quinn::Connection,
    effective_depth: usize,
) -> Result<(), String> {
    let mut uni_tx = bulk_conn
        .open_uni()
        .await
        .map_err(|e| format!("open bulk bind ack stream failed: {e}"))?;
    let mut ack = [0u8; 5];
    ack[..4].copy_from_slice(&BIND_ACK_MAGIC);
    ack[4] = effective_depth.clamp(1, DEFAULT_BULK_PIPELINE_DEPTH) as u8;
    uni_tx
        .write_all(&ack)
        .await
        .map_err(|e| format!("write bulk bind ack failed: {e}"))?;
    uni_tx
        .finish()
        .map_err(|e| format!("finish bulk bind ack failed: {e}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spooled_sink_handles_out_of_order_writes_and_verifies_blake3() {
        let mut expected = vec![0u8; 3 * 1024 * 1024 + 123];
        for (i, b) in expected.iter_mut().enumerate() {
            *b = ((i * 31 + 17) & 0xff) as u8;
        }
        let hash = *blake3::hash(&expected).as_bytes();

        let mut sink = SpooledBulkSink::new(7, 10 * 1024 * 1024);
        let third = expected.len() / 3;
        sink.write_at(7, (2 * third) as u64, &expected[2 * third..])
            .unwrap();
        sink.write_at(7, third as u64, &expected[third..2 * third])
            .unwrap();
        sink.write_at(7, 0, &expected[..third]).unwrap();
        assert_eq!(sink.verify_blake3(7).unwrap(), Some(hash));
        sink.finish_object(7, hash, expected.len() as u64).unwrap();

        let (mut file, len) = sink.into_rewound_file().unwrap();
        assert_eq!(len as usize, expected.len());
        let mut read_back = Vec::new();
        file.read_to_end(&mut read_back).unwrap();
        assert_eq!(read_back, expected);
    }

    #[test]
    fn multi_object_spooled_sink_verifies_independent_objects() {
        let a = vec![0x11u8; 4096];
        let b = vec![0x22u8; 8192];
        let ha = *blake3::hash(&a).as_bytes();
        let hb = *blake3::hash(&b).as_bytes();

        let mut sink = MultiObjectSpooledSink::new(&[10, 20], 64 * 1024);
        sink.write_at(20, 0, &b).unwrap();
        sink.write_at(10, 0, &a).unwrap();
        sink.finish_object(10, ha, a.len() as u64).unwrap();
        sink.finish_object(20, hb, b.len() as u64).unwrap();

        let files = sink.into_files().unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(files[&10].1, 4096);
        assert_eq!(files[&20].1, 8192);
    }

    #[test]
    fn progress_file_bulk_receiver_tracks_bytes_and_verifies_blake3() {
        let temp_dir =
            std::env::temp_dir().join(format!("t3-bulk-progress-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let dest = temp_dir.join("sample.apk");

        let payload: Vec<u8> = (0..(128 * 1024))
            .map(|i| ((i * 29 + 11) & 0xff) as u8)
            .collect();
        let expected_hash = *blake3::hash(&payload).as_bytes();
        let counter = Arc::new(AtomicU64::new(0));
        let inner = FileBulkReceiver::create(&dest).unwrap();
        let mut sink = ProgressFileBulkReceiver {
            inner,
            progress_bytes: Some(Arc::clone(&counter)),
            profiler: None,
            last_write_done: Instant::now(),
            bytes_written: 0,
        };

        let half = payload.len() / 2;
        sink.write_at(1, half as u64, &payload[half..]).unwrap();
        assert_eq!(
            counter.load(Ordering::Relaxed),
            (payload.len() - half) as u64
        );
        sink.write_at(1, 0, &payload[..half]).unwrap();
        assert_eq!(counter.load(Ordering::Relaxed), payload.len() as u64);
        sink.finish_object(1, expected_hash, payload.len() as u64)
            .unwrap();
        assert_eq!(sink.inner.verified_blake3(), Some(expected_hash));
        assert_eq!(std::fs::read(&dest).unwrap(), payload);

        let _ = std::fs::remove_dir_all(&temp_dir);
    }
}
