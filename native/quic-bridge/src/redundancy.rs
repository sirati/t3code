//! Adaptive flaky-link UDP redundancy framing, O(1) sliding deduplication window,
//! and raw wire packet-loss estimator (adapted from OxSSH's `oxssh-proto` / `oxssh-flaky`).
//!
//! Wire format (5-byte outer header):
//! - Byte 0: `MAGIC_PREFIX | flags`
//!   - Bits 7..5 = `001` (`0x20`). Bit 6 (RFC 9000 QUIC fixed bit) is ALWAYS `0`,
//!     so wrapped packets never collide with valid QUIC v1/v2 packets (bit 6 = `1`).
//!   - Bit 0 (`0x01`): `FLAG_RTT_SENSITIVE`
//!   - Bits 2..1 (`0x06`): `copy_idx` in `0..=2`
//!   - Bits 4..3 (`0x18`): `total_copies` in `1..=3`
//! - Bytes 1..5: `seq: u32` (big-endian monotonic per-sender sequence number)
//! - Bytes 5..: inner QUIC datagram payload

use serde::{Deserialize, Serialize};

pub const MAX_REDUNDANCY_FACTOR: u8 = 3;
pub const REDUNDANCY_HEADER_LEN: usize = 5;
const MAGIC_MASK: u8 = 0xE0;
const MAGIC_VALUE: u8 = 0x20; // binary 001x_xxxx -> bit 6 (QUIC fixed bit) is 0
pub const FLAG_RTT_SENSITIVE: u8 = 0x01;

/// Minimum packet size (bytes) for size-scaled loss threshold interpolation.
pub const LOSS_SCALE_MIN_BYTES: usize = 128;
/// Maximum packet size (bytes) for size-scaled loss threshold interpolation.
pub const LOSS_SCALE_MAX_BYTES: usize = 1200;
/// Loss threshold (ppm) to start 2x duplication for tiny `<= 128B` packets (1.5%).
pub const TINY_PKT_2X_LOSS_PPM: u32 = 15_000;
/// Loss threshold (ppm) to start 2x duplication for full-MTU `>= 1200B` bulk packets (10.0%).
pub const BULK_PKT_2X_LOSS_PPM: u32 = 100_000;
/// Loss threshold (ppm) to start 3x duplication for tiny `<= 128B` packets (8.0%).
pub const TINY_PKT_3X_LOSS_PPM: u32 = 80_000;
/// Loss threshold (ppm) to start 3x duplication for full-MTU `>= 1200B` bulk packets (22.0%).
pub const BULK_PKT_3X_LOSS_PPM: u32 = 220_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RedundancyMode {
    Auto,
    #[serde(rename = "1")]
    Fixed1,
    #[serde(rename = "2")]
    Fixed2,
    #[serde(rename = "3")]
    Fixed3,
    Off,
}

impl RedundancyMode {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "1" | "1x" => Some(Self::Fixed1),
            "2" | "2x" => Some(Self::Fixed2),
            "3" | "3x" => Some(Self::Fixed3),
            "off" | "none" | "disabled" => Some(Self::Off),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FlakyMetrics {
    pub raw_loss_rate: f64,
    pub quic_loss_rate: f64,
    pub srtt_ms: f64,
    pub redundancy_factor: u8,
    pub packets_sent: u64,
    pub duplicates_sent: u64,
    pub duplicates_dropped_rx: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RedundancyHeader {
    pub seq: u32,
    pub copy_idx: u8,
    pub total_copies: u8,
    pub rtt_sensitive: bool,
}

impl RedundancyHeader {
    pub fn encode(self) -> [u8; REDUNDANCY_HEADER_LEN] {
        let total = self.total_copies.clamp(1, MAX_REDUNDANCY_FACTOR);
        let copy = self.copy_idx.min(total - 1);
        let byte0 = MAGIC_VALUE
            | (if self.rtt_sensitive { FLAG_RTT_SENSITIVE } else { 0 })
            | ((copy & 0x03) << 1)
            | ((total & 0x03) << 3);
        let seq_be = self.seq.to_be_bytes();
        [byte0, seq_be[0], seq_be[1], seq_be[2], seq_be[3]]
    }

    /// Returns `Some((header, payload))` if `datagram` carries a redundancy envelope.
    /// Returns `None` for vanilla QUIC packets (which have bit 6 = 1).
    pub fn decode(datagram: &[u8]) -> Option<(Self, &[u8])> {
        if datagram.len() <= REDUNDANCY_HEADER_LEN {
            return None;
        }
        let b0 = datagram[0];
        if (b0 & MAGIC_MASK) != MAGIC_VALUE {
            return None;
        }
        let rtt_sensitive = (b0 & FLAG_RTT_SENSITIVE) != 0;
        let copy_idx = (b0 >> 1) & 0x03;
        let total_copies = (b0 >> 3) & 0x03;
        if total_copies == 0 || total_copies > MAX_REDUNDANCY_FACTOR || copy_idx >= total_copies {
            return None;
        }
        let seq = u32::from_be_bytes([datagram[1], datagram[2], datagram[3], datagram[4]]);
        Some((
            Self {
                seq,
                copy_idx,
                total_copies,
                rtt_sensitive,
            },
            &datagram[REDUNDANCY_HEADER_LEN..],
        ))
    }
}

/// Compute size-dependent packet-loss thresholds `(threshold_2x_ppm, threshold_3x_ppm)`.
#[inline]
pub fn size_scaled_loss_thresholds_ppm(packet_len: usize) -> (u32, u32) {
    let clamped = packet_len.clamp(LOSS_SCALE_MIN_BYTES, LOSS_SCALE_MAX_BYTES);
    let num = (clamped - LOSS_SCALE_MIN_BYTES) as u64;
    let den = (LOSS_SCALE_MAX_BYTES - LOSS_SCALE_MIN_BYTES) as u64;
    let t2 = TINY_PKT_2X_LOSS_PPM as u64
        + (BULK_PKT_2X_LOSS_PPM - TINY_PKT_2X_LOSS_PPM) as u64 * num / den;
    let t3 = TINY_PKT_3X_LOSS_PPM as u64
        + (BULK_PKT_3X_LOSS_PPM - TINY_PKT_3X_LOSS_PPM) as u64 * num / den;
    (t2 as u32, t3 as u32)
}

/// Determine `(copies, rtt_sensitive)` for an outbound datagram.
#[inline]
pub fn redundancy_copies_for_packet(
    payload: &[u8],
    base_factor: u8,
    observed_loss_ppm: u32,
    rtt_size_threshold: usize,
    duplicate_long_headers: bool,
) -> (u8, bool) {
    let clamped_base = base_factor.clamp(1, MAX_REDUNDANCY_FACTOR);
    if duplicate_long_headers && !payload.is_empty() && (payload[0] & 0x80) != 0 {
        return (clamped_base, true);
    }

    let (t2_ppm, t3_ppm) = size_scaled_loss_thresholds_ppm(payload.len());
    let size_loss_factor: u8 = if observed_loss_ppm >= t3_ppm {
        3
    } else if observed_loss_ppm >= t2_ppm {
        2
    } else {
        1
    };

    if payload.len() <= rtt_size_threshold {
        let copies = clamped_base
            .max(size_loss_factor)
            .clamp(1, MAX_REDUNDANCY_FACTOR);
        (copies, true)
    } else {
        let copies = size_loss_factor.clamp(1, MAX_REDUNDANCY_FACTOR);
        (copies, copies > 1)
    }
}

/// Estimates wire-level packet loss and recommends redundancy factor in `{1, 2, 3}` with hysteresis.
#[derive(Debug, Clone)]
pub struct AdaptiveRedundancyController {
    window_copies_received: u64,
    window_copies_expected: u64,
    last_seq: Option<u32>,
    current_factor: u8,
    ema_loss_rate: f64,
}

impl Default for AdaptiveRedundancyController {
    fn default() -> Self {
        Self::new()
    }
}

impl AdaptiveRedundancyController {
    const UP_TO_2X_LOSS: f64 = 0.015;
    const DOWN_TO_1X_LOSS: f64 = 0.005;
    const UP_TO_3X_LOSS: f64 = 0.08;
    const DOWN_TO_2X_LOSS: f64 = 0.04;

    pub fn new() -> Self {
        Self {
            window_copies_received: 0,
            window_copies_expected: 0,
            last_seq: None,
            current_factor: 1,
            ema_loss_rate: 0.0,
        }
    }

    pub fn observe_inbound(&mut self, hdr: RedundancyHeader) {
        self.window_copies_received += 1;
        match self.last_seq {
            None => {
                self.last_seq = Some(hdr.seq);
                self.window_copies_expected += hdr.total_copies as u64;
            }
            Some(prev) => {
                let diff = hdr.seq.wrapping_sub(prev) as i32;
                if diff > 0 {
                    let advance = (diff as u64).min(256);
                    self.window_copies_expected += advance * (hdr.total_copies as u64);
                    self.last_seq = Some(hdr.seq);
                }
            }
        }
        if self.window_copies_expected >= 32 {
            let lost = self
                .window_copies_expected
                .saturating_sub(self.window_copies_received);
            let sample = (lost as f64) / (self.window_copies_expected as f64);
            self.update_loss_sample(sample);
            self.window_copies_received = 0;
            self.window_copies_expected = 0;
        }
    }

    pub fn update_loss_sample(&mut self, sample_loss_rate: f64) {
        let clamped = sample_loss_rate.clamp(0.0, 1.0);
        // Asymmetric EWMA: react fast on loss spikes, decay smoothly on recovery.
        let alpha = if clamped > self.ema_loss_rate { 0.45 } else { 0.15 };
        self.ema_loss_rate = alpha * clamped + (1.0 - alpha) * self.ema_loss_rate;

        self.current_factor = match self.current_factor {
            1 => {
                if self.ema_loss_rate >= Self::UP_TO_3X_LOSS {
                    3
                } else if self.ema_loss_rate >= Self::UP_TO_2X_LOSS {
                    2
                } else {
                    1
                }
            }
            2 => {
                if self.ema_loss_rate >= Self::UP_TO_3X_LOSS {
                    3
                } else if self.ema_loss_rate <= Self::DOWN_TO_1X_LOSS {
                    1
                } else {
                    2
                }
            }
            _ => {
                if self.ema_loss_rate <= Self::DOWN_TO_1X_LOSS {
                    1
                } else if self.ema_loss_rate <= Self::DOWN_TO_2X_LOSS {
                    2
                } else {
                    3
                }
            }
        };
    }

    pub fn factor(&self) -> u8 {
        self.current_factor
    }

    pub fn loss_rate(&self) -> f64 {
        self.ema_loss_rate
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redundancy_header_never_collides_with_quic_fixed_bit() {
        for total in 1..=3u8 {
            for copy in 0..total {
                for rtt in [false, true] {
                    let h = RedundancyHeader {
                        seq: 0x1234_5678,
                        copy_idx: copy,
                        total_copies: total,
                        rtt_sensitive: rtt,
                    };
                    let enc = h.encode();
                    assert_eq!(enc[0] & 0x40, 0);
                    let mut pkt = enc.to_vec();
                    pkt.extend_from_slice(b"hello-quic");
                    let (dec, payload) = RedundancyHeader::decode(&pkt).unwrap();
                    assert_eq!(dec, h);
                    assert_eq!(payload, b"hello-quic");
                }
            }
        }
        assert!(RedundancyHeader::decode(&[0xc0, 0, 0, 0, 1, 9, 9]).is_none());
        assert!(RedundancyHeader::decode(&[0x40, 0, 0, 0, 1, 9, 9]).is_none());
    }

    #[test]
    fn adaptive_controller_scales_1x_2x_3x_with_hysteresis() {
        let mut c = AdaptiveRedundancyController::new();
        assert_eq!(c.factor(), 1);
        for _ in 0..5 {
            c.update_loss_sample(0.03);
        }
        assert_eq!(c.factor(), 2);
        for _ in 0..5 {
            c.update_loss_sample(0.15);
        }
        assert_eq!(c.factor(), 3);
        for _ in 0..30 {
            c.update_loss_sample(0.0);
        }
        assert_eq!(c.factor(), 1);
    }

    #[test]
    fn size_scaled_thresholds_protect_small_packets_before_bulk() {
        let (small_2x, small_3x) = size_scaled_loss_thresholds_ppm(64);
        let (bulk_2x, bulk_3x) = size_scaled_loss_thresholds_ppm(1200);
        assert_eq!((small_2x, small_3x), (15_000, 80_000));
        assert_eq!((bulk_2x, bulk_3x), (100_000, 220_000));
        // At 4% loss: small packets duplicate 2x, large bulk stays 1x.
        assert_eq!(
            redundancy_copies_for_packet(&[0x40; 80], 2, 40_000, 512, true),
            (2, true)
        );
        assert_eq!(
            redundancy_copies_for_packet(&[0x40; 1100], 2, 40_000, 512, true),
            (1, false)
        );
        // Long header packet always duplicates at base factor even when >= 1200 bytes.
        assert_eq!(
            redundancy_copies_for_packet(&[0xc0; 1200], 3, 40_000, 512, true),
            (3, true)
        );
    }
}
