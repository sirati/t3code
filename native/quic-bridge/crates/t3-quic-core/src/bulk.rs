//! Pipelined `quinn-bulk` + `oxbulk-core` parallel bulk transfer plane for T3 Code.
//!
//! Supports up to 8 concurrent bidirectional object transfers over QUIC DATAGRAMs with
//! reactive GF(2^8) MDS FEC, seekable Zstd frames (with incompressible raw bypass),
//! BLAKE3 whole-object verification, and bounded memory via `SpooledTempFile`.

use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use oxbulk_core::{MemoryBudget, ObjectCompression, PathKind};
use quinn_bulk::{
    BulkConfig, BulkSidecarDriver, BulkSink, BulkSource, CcTelemetryBridge, DelayTargetMode,
    TransferStats,
};
use serde::Serialize;
use tempfile::SpooledTempFile;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::transport::DEFAULT_BULK_MEMORY_BYTES;

/// Maximum concurrent pipelined bulk transfers negotiated per bulk sidecar.
pub const DEFAULT_BULK_PIPELINE_DEPTH: usize = 8;

/// HTTP body size threshold (bytes) at or above which transfers are promoted onto `quinn-bulk`.
pub const DEFAULT_BULK_THRESHOLD_BYTES: u64 = 64 * 1024;

/// Keep spooled bulk payloads up to 2 MiB in RAM; spill larger payloads (e.g. 108 MB APK or
/// large video attachments) to an unlinked temp file so memory usage stays bounded.
pub const BULK_SPOOL_RAM_THRESHOLD: usize = 2 * 1024 * 1024;

/// Hard safety ceiling for a single bulk HTTP payload (1 GiB).
pub const MAX_BULK_OBJECT_BYTES: u64 = 1024 * 1024 * 1024;

/// Per-transfer deadline on the bulk sidecar so a dead path never wedges a lane forever.
pub const BULK_TRANSFER_TIMEOUT: Duration = Duration::from_secs(300);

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
}

impl BulkMetricsAtomic {
    pub fn record_send(&self, stats: &TransferStats) {
        self.transfers_sent.fetch_add(1, Ordering::Relaxed);
        self.bytes_sent
            .fetch_add(stats.bytes_transferred, Ordering::Relaxed);
        self.mds_parities_sent
            .fetch_add(stats.mds_parities_sent, Ordering::Relaxed);
        self.retransmits
            .fetch_add(stats.retransmits, Ordering::Relaxed);
        let kbps = (stats.goodput_bps / 1_000.0).max(0.0) as u64;
        if kbps > 0 {
            self.last_goodput_kbps.store(kbps, Ordering::Relaxed);
        }
    }

    pub fn record_receive(&self, stats: &TransferStats) {
        self.transfers_received.fetch_add(1, Ordering::Relaxed);
        self.bytes_received
            .fetch_add(stats.bytes_transferred, Ordering::Relaxed);
        let kbps = (stats.goodput_bps / 1_000.0).max(0.0) as u64;
        if kbps > 0 {
            self.last_goodput_kbps.store(kbps, Ordering::Relaxed);
        }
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

/// [`BulkSource`] backed by a [`SpooledTempFile`] (in-RAM up to 2 MiB, disk-spilled above).
pub struct SpooledBulkSource {
    object_id: u32,
    file: SpooledTempFile,
    total_len: u64,
}

impl SpooledBulkSource {
    pub fn new(object_id: u32, file: SpooledTempFile, total_len: u64) -> Self {
        Self {
            object_id,
            file,
            total_len,
        }
    }
}

impl BulkSource for SpooledBulkSource {
    fn object_id(&self) -> u32 {
        self.object_id
    }

    fn total_len(&self) -> u64 {
        self.total_len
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

/// Pipelined bulk sidecar controller attached to one T3 QUIC session.
pub struct BulkPlane {
    conn: quinn::Connection,
    driver: BulkSidecarDriver,
    pipeline_depth: usize,
    send_permits: Arc<Semaphore>,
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
        Self::new_inner(conn, cc_bridge, rtt_hint, requested_depth, true, metrics)
    }

    /// Create a server-side pipelined bulk plane (allocates even transfer IDs: 2, 4, 6, ...).
    pub fn new_server(
        conn: quinn::Connection,
        rtt_hint: Duration,
        requested_depth: usize,
        metrics: Arc<BulkMetricsAtomic>,
    ) -> Self {
        Self::new_inner(conn, None, rtt_hint, requested_depth, false, metrics)
    }

    fn new_inner(
        conn: quinn::Connection,
        cc_bridge: Option<Arc<CcTelemetryBridge>>,
        rtt_hint: Duration,
        requested_depth: usize,
        is_client: bool,
        metrics: Arc<BulkMetricsAtomic>,
    ) -> Self {
        let cfg = Self::build_bulk_config(rtt_hint);
        let mut driver = BulkSidecarDriver::from_single(conn.clone(), cfg);
        if let Some(bridge) = cc_bridge {
            driver = driver.with_cc_bridges(vec![Some(bridge)]);
        }
        let target_depth = requested_depth.clamp(1, DEFAULT_BULK_PIPELINE_DEPTH);
        let driver = if target_depth > 1 && driver.supports_pipeline() {
            driver.pipeline(target_depth)
        } else {
            driver
        };
        let actual_depth = driver.pipeline_depth();
        // Reserve 2 lanes for reverse-direction traffic when depth >= 4 so simultaneous
        // downloads and uploads never contend for the last pipeline slot.
        let send_limit = if actual_depth >= 4 {
            actual_depth - 2
        } else {
            actual_depth
        };
        // Client allocates odd IDs (1, 3, 5, ...); server allocates even IDs (2, 4, 6, ...).
        let start_id = if is_client { 1 } else { 2 };
        Self {
            conn,
            driver,
            pipeline_depth: actual_depth,
            send_permits: Arc::new(Semaphore::new(send_limit)),
            next_transfer_id: AtomicU32::new(start_id),
            metrics,
        }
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

    /// Non-blocking attempt to reserve a bulk send lane and allocate a unique transfer ID.
    pub fn try_reserve_send(&self) -> Option<(u32, OwnedSemaphorePermit)> {
        if !self.is_alive() {
            return None;
        }
        let permit = Arc::clone(&self.send_permits).try_acquire_owned().ok()?;
        let id = self.allocate_transfer_id();
        Some((id, permit))
    }

    fn allocate_transfer_id(&self) -> u32 {
        loop {
            let cur = self.next_transfer_id.fetch_add(2, Ordering::Relaxed);
            // Avoid 0 and wrap cleanly while preserving parity (odd vs even).
            if cur != 0 {
                return cur;
            }
        }
    }

    /// Send a spooled object over `quinn-bulk` with BLAKE3 end-to-end commit verification.
    pub async fn send_spooled(
        &self,
        transfer_id: u32,
        file: SpooledTempFile,
        total_len: u64,
    ) -> Result<TransferStats, String> {
        let _active = ActiveTransferGuard::enter(&self.metrics);
        let source = SpooledBulkSource::new(transfer_id, file, total_len);
        let stats = tokio::time::timeout(
            BULK_TRANSFER_TIMEOUT,
            self.driver.send_object(transfer_id, source),
        )
        .await
        .map_err(|_| format!("bulk send transfer {transfer_id} timed out"))?
        .map_err(|e| format!("bulk send transfer {transfer_id} failed: {e}"))?;
        self.metrics.record_send(&stats);
        Ok(stats)
    }

    /// Receive a specific transfer ID into a [`SpooledTempFile`] and verify its BLAKE3 hash.
    pub async fn receive_spooled(
        &self,
        transfer_id: u32,
        max_bytes: u64,
    ) -> Result<(SpooledTempFile, u64, TransferStats), String> {
        let _active = ActiveTransferGuard::enter(&self.metrics);
        let mut sink = SpooledBulkSink::new(transfer_id, max_bytes);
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
            .map_err(|_| format!("bulk receive transfer {transfer_id} timed out"))?
            .map_err(|e| format!("bulk receive transfer {transfer_id} failed: {e}"))?;
        let (file, len) = sink
            .into_rewound_file()
            .map_err(|e| format!("bulk receive spool rewind failed: {e}"))?;
        self.metrics.record_receive(&stats);
        Ok((file, len, stats))
    }
}

/// Client-side bulk sidecar session binding over ONE unidirectional stream prior to starting
/// [`BulkSidecarDriver::pipeline`].
pub async fn client_bind_bulk_sidecar(
    bulk_conn: &quinn::Connection,
    session_id: [u8; 16],
    requested_depth: u8,
) -> Result<usize, String> {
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
        // Write tail first, then middle, then head (out of order across RAM -> disk spill!).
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
}
