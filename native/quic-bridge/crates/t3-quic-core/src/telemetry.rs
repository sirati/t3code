//! Rolling 5-minute (2s cadence) and 1-hour (30s rollup) connection telemetry ring buffers
//! stored per QUIC tunnel in `t3-quic-core`.
//!
//! Sampling runs continuously in the background while a tunnel is active so opening Settings ->
//! Labs immediately displays full historical graphs instead of starting empty.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::semantic::TRANSPORT_CLASS_COUNT;

/// 150 points at 2-second cadence = 5 minutes.
pub const TELEMETRY_5M_CAPACITY: usize = 150;
/// 120 points at 30-second rollup = 1 hour.
pub const TELEMETRY_1H_CAPACITY: usize = 120;
/// Number of 2-second samples rolled up into each 30-second 1-hour bucket.
pub const TELEMETRY_1H_ROLLUP_SAMPLES: usize = 15;

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TelemetrySample {
    pub ts_ms: u64,
    pub connected: bool,
    pub rtt_ms: f64,
    pub loss_pct: f64,
    pub redundancy_factor: u32,
    pub bulk_goodput_mbps: f64,
    pub bulk_bytes_per_sec: u64,
    pub video_fps: f64,
    pub video_drop_pct: f64,
    pub delta_control: u64,
    pub delta_terminal: u64,
    pub delta_realtime_audio: u64,
    pub delta_realtime_media: u64,
    pub delta_preview_tunnel: u64,
    pub delta_bulk_transfers: u64,
    pub delta_video_delivered: u64,
    pub delta_video_dropped: u64,
    pub delta_video_fec_recovered: u64,
    /// Application bytes per second sent towards the server over QUIC.
    pub up_bytes_per_sec: u64,
    /// Application bytes per second received from the server over QUIC.
    pub down_bytes_per_sec: u64,
    /// Application bytes per second (both directions) per traffic class, indexed by
    /// `TransportClass::to_wire_byte()`.
    pub class_bytes_per_sec: [u64; TRANSPORT_CLASS_COUNT],
}

#[derive(Debug, Clone, Default)]
pub struct TelemetryRawCounters {
    pub connected: bool,
    pub rtt_ms: f64,
    pub loss_pct: f64,
    pub redundancy_factor: u32,
    pub bulk_goodput_mbps: f64,
    pub bulk_bytes_total: u64,
    pub bulk_transfers_total: u64,
    pub streams_control: u64,
    pub streams_terminal: u64,
    pub streams_realtime_audio: u64,
    pub streams_realtime_media: u64,
    pub streams_preview_tunnel: u64,
    pub video_frames_delivered: u64,
    pub video_frames_dropped: u64,
    pub video_fec_recovered: u64,
    pub bytes_up_total: u64,
    pub bytes_down_total: u64,
    pub class_bytes_total: [u64; TRANSPORT_CLASS_COUNT],
}

#[derive(Default)]
struct RollupAccumulator {
    count: usize,
    last_ts_ms: u64,
    any_connected: bool,
    rtt_sum: f64,
    loss_sum: f64,
    max_redundancy: u32,
    goodput_max: f64,
    bulk_bytes_per_sec_sum: u64,
    video_fps_sum: f64,
    delta_control: u64,
    delta_terminal: u64,
    delta_realtime_audio: u64,
    delta_realtime_media: u64,
    delta_preview_tunnel: u64,
    delta_bulk_transfers: u64,
    delta_video_delivered: u64,
    delta_video_dropped: u64,
    delta_video_fec_recovered: u64,
    up_bytes_per_sec_sum: u64,
    down_bytes_per_sec_sum: u64,
    class_bytes_per_sec_sum: [u64; TRANSPORT_CLASS_COUNT],
}

impl RollupAccumulator {
    fn push(&mut self, s: &TelemetrySample) {
        self.count += 1;
        self.last_ts_ms = s.ts_ms;
        self.any_connected |= s.connected;
        self.rtt_sum += s.rtt_ms;
        self.loss_sum += s.loss_pct;
        self.max_redundancy = self.max_redundancy.max(s.redundancy_factor);
        self.goodput_max = self.goodput_max.max(s.bulk_goodput_mbps);
        self.bulk_bytes_per_sec_sum = self
            .bulk_bytes_per_sec_sum
            .saturating_add(s.bulk_bytes_per_sec);
        self.video_fps_sum += s.video_fps;
        self.delta_control = self.delta_control.saturating_add(s.delta_control);
        self.delta_terminal = self.delta_terminal.saturating_add(s.delta_terminal);
        self.delta_realtime_audio = self
            .delta_realtime_audio
            .saturating_add(s.delta_realtime_audio);
        self.delta_realtime_media = self
            .delta_realtime_media
            .saturating_add(s.delta_realtime_media);
        self.delta_preview_tunnel = self
            .delta_preview_tunnel
            .saturating_add(s.delta_preview_tunnel);
        self.delta_bulk_transfers = self
            .delta_bulk_transfers
            .saturating_add(s.delta_bulk_transfers);
        self.delta_video_delivered = self
            .delta_video_delivered
            .saturating_add(s.delta_video_delivered);
        self.delta_video_dropped = self
            .delta_video_dropped
            .saturating_add(s.delta_video_dropped);
        self.delta_video_fec_recovered = self
            .delta_video_fec_recovered
            .saturating_add(s.delta_video_fec_recovered);
        self.up_bytes_per_sec_sum = self.up_bytes_per_sec_sum.saturating_add(s.up_bytes_per_sec);
        self.down_bytes_per_sec_sum = self
            .down_bytes_per_sec_sum
            .saturating_add(s.down_bytes_per_sec);
        for (acc, v) in self
            .class_bytes_per_sec_sum
            .iter_mut()
            .zip(s.class_bytes_per_sec)
        {
            *acc = acc.saturating_add(v);
        }
    }

    fn finish(&mut self) -> TelemetrySample {
        let n = self.count.max(1) as f64;
        let count = self.count.max(1) as u64;
        let total_video = self.delta_video_delivered + self.delta_video_dropped;
        let video_drop_pct = if total_video > 0 {
            (self.delta_video_dropped as f64 / total_video as f64) * 100.0
        } else {
            0.0
        };
        let sample = TelemetrySample {
            ts_ms: self.last_ts_ms,
            connected: self.any_connected,
            rtt_ms: (self.rtt_sum / n * 10.0).round() / 10.0,
            loss_pct: (self.loss_sum / n * 100.0).round() / 100.0,
            redundancy_factor: self.max_redundancy.max(1),
            bulk_goodput_mbps: (self.goodput_max * 100.0).round() / 100.0,
            bulk_bytes_per_sec: self.bulk_bytes_per_sec_sum / (self.count.max(1) as u64),
            video_fps: (self.video_fps_sum / n * 10.0).round() / 10.0,
            video_drop_pct: (video_drop_pct * 10.0).round() / 10.0,
            delta_control: self.delta_control,
            delta_terminal: self.delta_terminal,
            delta_realtime_audio: self.delta_realtime_audio,
            delta_realtime_media: self.delta_realtime_media,
            delta_preview_tunnel: self.delta_preview_tunnel,
            delta_bulk_transfers: self.delta_bulk_transfers,
            delta_video_delivered: self.delta_video_delivered,
            delta_video_dropped: self.delta_video_dropped,
            delta_video_fec_recovered: self.delta_video_fec_recovered,
            up_bytes_per_sec: self.up_bytes_per_sec_sum / count,
            down_bytes_per_sec: self.down_bytes_per_sec_sum / count,
            class_bytes_per_sec: self.class_bytes_per_sec_sum.map(|v| v / count),
        };
        *self = Self::default();
        sample
    }
}

struct HistoryInner {
    samples_5m: VecDeque<TelemetrySample>,
    samples_1h: VecDeque<TelemetrySample>,
    rollup: RollupAccumulator,
    prev: Option<TelemetryRawCounters>,
    prev_ts_ms: u64,
}

/// Thread-safe 5-minute + 1-hour connection telemetry ring buffer.
pub struct TunnelTelemetryHistory {
    inner: Mutex<HistoryInner>,
}

impl Default for TunnelTelemetryHistory {
    fn default() -> Self {
        Self::new()
    }
}

impl TunnelTelemetryHistory {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(HistoryInner {
                samples_5m: VecDeque::with_capacity(TELEMETRY_5M_CAPACITY),
                samples_1h: VecDeque::with_capacity(TELEMETRY_1H_CAPACITY),
                rollup: RollupAccumulator::default(),
                prev: None,
                prev_ts_ms: 0,
            }),
        }
    }

    pub fn record(&self, raw: TelemetryRawCounters) {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        self.record_at(now_ms, raw);
    }

    pub fn record_at(&self, now_ms: u64, raw: TelemetryRawCounters) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let elapsed_secs = if guard.prev_ts_ms > 0 && now_ms > guard.prev_ts_ms {
            ((now_ms - guard.prev_ts_ms) as f64 / 1000.0).max(0.5)
        } else {
            2.0
        };

        let (
            delta_bulk_bytes,
            delta_bulk_transfers,
            delta_control,
            delta_terminal,
            delta_realtime_audio,
            delta_realtime_media,
            delta_preview_tunnel,
            delta_video_delivered,
            delta_video_dropped,
            delta_video_fec_recovered,
        ) = match guard.prev.as_ref() {
            Some(prev) => (
                raw.bulk_bytes_total.saturating_sub(prev.bulk_bytes_total),
                raw.bulk_transfers_total
                    .saturating_sub(prev.bulk_transfers_total),
                raw.streams_control.saturating_sub(prev.streams_control),
                raw.streams_terminal.saturating_sub(prev.streams_terminal),
                raw.streams_realtime_audio
                    .saturating_sub(prev.streams_realtime_audio),
                raw.streams_realtime_media
                    .saturating_sub(prev.streams_realtime_media),
                raw.streams_preview_tunnel
                    .saturating_sub(prev.streams_preview_tunnel),
                raw.video_frames_delivered
                    .saturating_sub(prev.video_frames_delivered),
                raw.video_frames_dropped
                    .saturating_sub(prev.video_frames_dropped),
                raw.video_fec_recovered
                    .saturating_sub(prev.video_fec_recovered),
            ),
            None => (0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
        };

        let per_sec = |delta: u64| (delta as f64 / elapsed_secs).round() as u64;
        let (up_bytes_per_sec, down_bytes_per_sec, class_bytes_per_sec) = match guard.prev.as_ref() {
            Some(prev) => (
                per_sec(raw.bytes_up_total.saturating_sub(prev.bytes_up_total)),
                per_sec(raw.bytes_down_total.saturating_sub(prev.bytes_down_total)),
                std::array::from_fn(|i| {
                    per_sec(raw.class_bytes_total[i].saturating_sub(prev.class_bytes_total[i]))
                }),
            ),
            None => (0, 0, [0; TRANSPORT_CLASS_COUNT]),
        };

        let total_video = delta_video_delivered + delta_video_dropped;
        let video_drop_pct = if total_video > 0 {
            (delta_video_dropped as f64 / total_video as f64) * 100.0
        } else {
            0.0
        };
        let video_fps = (delta_video_delivered as f64 / elapsed_secs * 10.0).round() / 10.0;
        let bulk_bytes_per_sec = (delta_bulk_bytes as f64 / elapsed_secs).round() as u64;
        // Derive instantaneous goodput from delta bytes if active, otherwise report last measured.
        let instant_mbps = if delta_bulk_bytes > 0 {
            ((delta_bulk_bytes as f64 * 8.0) / (elapsed_secs * 1_000_000.0) * 100.0).round() / 100.0
        } else {
            (raw.bulk_goodput_mbps * 100.0).round() / 100.0
        };

        let sample = TelemetrySample {
            ts_ms: now_ms,
            connected: raw.connected,
            rtt_ms: (raw.rtt_ms * 10.0).round() / 10.0,
            loss_pct: (raw.loss_pct * 100.0).round() / 100.0,
            redundancy_factor: raw.redundancy_factor.max(1),
            bulk_goodput_mbps: instant_mbps,
            bulk_bytes_per_sec,
            video_fps,
            video_drop_pct: (video_drop_pct * 10.0).round() / 10.0,
            delta_control,
            delta_terminal,
            delta_realtime_audio,
            delta_realtime_media,
            delta_preview_tunnel,
            delta_bulk_transfers,
            delta_video_delivered,
            delta_video_dropped,
            delta_video_fec_recovered,
            up_bytes_per_sec,
            down_bytes_per_sec,
            class_bytes_per_sec,
        };

        if guard.samples_5m.len() >= TELEMETRY_5M_CAPACITY {
            guard.samples_5m.pop_front();
        }
        guard.samples_5m.push_back(sample.clone());

        guard.rollup.push(&sample);
        if guard.rollup.count >= TELEMETRY_1H_ROLLUP_SAMPLES {
            let bucket = guard.rollup.finish();
            if guard.samples_1h.len() >= TELEMETRY_1H_CAPACITY {
                guard.samples_1h.pop_front();
            }
            guard.samples_1h.push_back(bucket);
        }

        guard.prev = Some(raw);
        guard.prev_ts_ms = now_ms;
    }

    pub fn snapshot(&self) -> (Vec<TelemetrySample>, Vec<TelemetrySample>) {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let samples_5m = guard.samples_5m.iter().cloned().collect();
        let mut samples_1h: Vec<TelemetrySample> = guard.samples_1h.iter().cloned().collect();
        // Include the partial in-progress 30s bucket so the 1-hour graph reflects live data
        // immediately even during the first 30 seconds after connecting.
        if guard.rollup.count > 0 {
            let mut partial = RollupAccumulator {
                count: guard.rollup.count,
                last_ts_ms: guard.rollup.last_ts_ms,
                any_connected: guard.rollup.any_connected,
                rtt_sum: guard.rollup.rtt_sum,
                loss_sum: guard.rollup.loss_sum,
                max_redundancy: guard.rollup.max_redundancy,
                goodput_max: guard.rollup.goodput_max,
                bulk_bytes_per_sec_sum: guard.rollup.bulk_bytes_per_sec_sum,
                video_fps_sum: guard.rollup.video_fps_sum,
                delta_control: guard.rollup.delta_control,
                delta_terminal: guard.rollup.delta_terminal,
                delta_realtime_audio: guard.rollup.delta_realtime_audio,
                delta_realtime_media: guard.rollup.delta_realtime_media,
                delta_preview_tunnel: guard.rollup.delta_preview_tunnel,
                delta_bulk_transfers: guard.rollup.delta_bulk_transfers,
                delta_video_delivered: guard.rollup.delta_video_delivered,
                delta_video_dropped: guard.rollup.delta_video_dropped,
                delta_video_fec_recovered: guard.rollup.delta_video_fec_recovered,
                up_bytes_per_sec_sum: guard.rollup.up_bytes_per_sec_sum,
                down_bytes_per_sec_sum: guard.rollup.down_bytes_per_sec_sum,
                class_bytes_per_sec_sum: guard.rollup.class_bytes_per_sec_sum,
            };
            samples_1h.push(partial.finish());
        }
        (samples_5m, samples_1h)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telemetry_rolls_up_5m_and_1h_ring_buffers() {
        let history = TunnelTelemetryHistory::new();
        for i in 0..40u64 {
            history.record_at(
                1_700_000_000_000 + i * 2_000,
                TelemetryRawCounters {
                    connected: true,
                    rtt_ms: 20.0 + (i % 5) as f64,
                    loss_pct: 1.5,
                    redundancy_factor: if i % 10 == 0 { 2 } else { 1 },
                    bulk_goodput_mbps: 12.5,
                    bulk_bytes_total: i * 100_000,
                    bulk_transfers_total: i,
                    streams_control: i * 2,
                    streams_terminal: i,
                    streams_realtime_audio: 0,
                    streams_realtime_media: 1,
                    streams_preview_tunnel: 0,
                    video_frames_delivered: i * 10,
                    video_frames_dropped: i,
                    video_fec_recovered: i * 2,
                    bytes_up_total: i * 1_000,
                    bytes_down_total: i * 4_000,
                    class_bytes_total: [i * 5_000, 0, 0, 0, 0, 0, 0],
                },
            );
        }
        let (s5m, s1h) = history.snapshot();
        assert_eq!(s5m.len(), 40);
        // 40 samples = 2 full 15-sample buckets + 1 partial 10-sample live bucket.
        assert_eq!(s1h.len(), 3);
        assert!(s5m.last().unwrap().video_fps > 0.0);
        assert!(s1h[0].redundancy_factor == 2);
        // 1 000 B up / 4 000 B down per 2 s sample.
        assert_eq!(s5m.last().unwrap().up_bytes_per_sec, 500);
        assert_eq!(s5m.last().unwrap().down_bytes_per_sec, 2_000);
        assert_eq!(s5m.last().unwrap().class_bytes_per_sec[0], 2_500);
        assert_eq!(s1h[1].down_bytes_per_sec, 2_000);
    }
}
