//! Lock-free, zero-unsafe adaptive redundancy UDP socket implementing [`quinn::AsyncUdpSocket`].
//!
//! Adapted from OxSSH's `oxssh-flaky` for T3 Code's QUIC bridge:
//! - Hot path (`try_send` & `poll_recv`): zero locks, zero `unsafe`, stack-buffered 5-byte
//!   `RedundancyHeader`, O(1) linearizable atomic sliding-ring deduplication window per peer.
//! - Control / telemetry path: non-blocking `mpsc::try_send` feeds inbound redundancy headers
//!   and Quinn path-loss deltas into a single-owner background Tokio actor that runs
//!   `AdaptiveRedundancyController` and publishes live [`FlakyMetrics`] via `watch`.
//! - Vanilla QUIC interop: bit 6 (RFC 9000 QUIC fixed bit) is always `0` in `RedundancyHeader`,
//!   so server `per_peer_auto` mode demuxes redundancy-wrapped and vanilla QUIC clients on one port.

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::fmt;
use std::future::Future;
use std::hash::{BuildHasher, Hash, Hasher};
use std::io::{self, IoSliceMut};
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use quinn::udp::{RecvMeta, Transmit, UdpSocketState};
use quinn::{AsyncUdpSocket, UdpPoller};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::io::Interest;
use tokio::sync::{mpsc, watch};

use crate::redundancy::{
    AdaptiveRedundancyController, FlakyMetrics, MAX_REDUNDANCY_FACTOR, REDUNDANCY_HEADER_LEN,
    RedundancyHeader, RedundancyMode, redundancy_copies_for_packet,
};

pub const DEFAULT_RTT_SIZE_THRESHOLD: usize = 512;
pub const DEFAULT_TELEMETRY_CAPACITY: usize = 2048;
pub const DEFAULT_PEER_TABLE_CAPACITY: usize = 256;
const STACK_TX_BUF_LEN: usize = 2048;
const PEER_IDLE_RECLAIM_MS: u64 = 120_000;
const RECLAIMING_HASH: u64 = u64::MAX;
const MAX_TELEMETRY_PEERS: usize = 1024;

#[derive(Debug, Clone, Copy)]
pub struct RedundancyConfig {
    pub enabled: bool,
    pub per_peer_auto: bool,
    pub initial_factor: u8,
    /// When `Some(f)`, locks redundancy factor to `f` (`1..=3`) instead of adapting automatically.
    pub forced_factor: Option<u8>,
    pub rtt_size_threshold: usize,
    pub duplicate_long_headers: bool,
    pub telemetry_channel_capacity: usize,
    pub peer_table_capacity: usize,
}

impl RedundancyConfig {
    pub fn client(mode: RedundancyMode) -> Self {
        let (enabled, initial_factor, forced_factor) = match mode {
            RedundancyMode::Auto => (true, 1, None),
            RedundancyMode::Fixed1 => (true, 1, Some(1)),
            RedundancyMode::Fixed2 => (true, 2, Some(2)),
            RedundancyMode::Fixed3 => (true, 3, Some(3)),
            RedundancyMode::Off => (false, 1, Some(1)),
        };
        Self {
            enabled,
            per_peer_auto: false,
            initial_factor,
            forced_factor,
            rtt_size_threshold: DEFAULT_RTT_SIZE_THRESHOLD,
            duplicate_long_headers: true,
            telemetry_channel_capacity: DEFAULT_TELEMETRY_CAPACITY,
            peer_table_capacity: 16,
        }
    }

    pub fn server(mode: RedundancyMode) -> Self {
        let (enabled, initial_factor, forced_factor) = match mode {
            RedundancyMode::Auto => (true, 1, None),
            RedundancyMode::Fixed1 => (true, 1, Some(1)),
            RedundancyMode::Fixed2 => (true, 2, Some(2)),
            RedundancyMode::Fixed3 => (true, 3, Some(3)),
            RedundancyMode::Off => (false, 1, Some(1)),
        };
        Self {
            enabled,
            per_peer_auto: true,
            initial_factor,
            forced_factor,
            rtt_size_threshold: DEFAULT_RTT_SIZE_THRESHOLD,
            duplicate_long_headers: true,
            telemetry_channel_capacity: DEFAULT_TELEMETRY_CAPACITY,
            peer_table_capacity: DEFAULT_PEER_TABLE_CAPACITY,
        }
    }
}

#[inline]
pub(crate) fn canonical_addr(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V6(v6) => {
            if let Some(v4) = v6.ip().to_ipv4_mapped() {
                SocketAddr::new(IpAddr::V4(v4), v6.port())
            } else {
                addr
            }
        }
        SocketAddr::V4(_) => addr,
    }
}

/// 100% safe, lock-free, linearizable O(1) sliding-ring deduplication window for `u32` sequence numbers.
pub struct AtomicDedupWindow<const N: usize> {
    highest: AtomicU64,
    slots: Box<[AtomicU64; N]>,
}

impl<const N: usize> fmt::Debug for AtomicDedupWindow<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AtomicDedupWindow")
            .field("window_size", &N)
            .finish_non_exhaustive()
    }
}

impl<const N: usize> AtomicDedupWindow<N> {
    const PRESENT_BIT: u64 = 1u64 << 32;

    pub fn new() -> Self {
        assert!(
            N.is_power_of_two() && N <= (u32::MAX as usize / 2),
            "AtomicDedupWindow size N must be a power of two"
        );
        let vec: Vec<AtomicU64> = (0..N).map(|_| AtomicU64::new(0)).collect();
        let boxed: Box<[AtomicU64; N]> = vec
            .into_boxed_slice()
            .try_into()
            .ok()
            .expect("exact length N");
        Self {
            highest: AtomicU64::new(0),
            slots: boxed,
        }
    }

    #[inline]
    fn encode_tag(seq: u32) -> u64 {
        Self::PRESENT_BIT | (seq as u64)
    }

    pub fn reset(&self) {
        self.highest.store(0, Ordering::Release);
        for slot in self.slots.iter() {
            slot.store(0, Ordering::Relaxed);
        }
    }

    pub fn check_and_insert(&self, seq: u32) -> bool {
        let tag = Self::encode_tag(seq);
        let window_size = N as u32;

        loop {
            let cur = self.highest.load(Ordering::Acquire);
            if cur == 0 {
                if self
                    .highest
                    .compare_exchange_weak(0, tag, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    break;
                }
                continue;
            }
            let cur_seq = cur as u32;
            let diff = seq.wrapping_sub(cur_seq) as i32;
            if diff > 0 {
                if self
                    .highest
                    .compare_exchange_weak(cur, tag, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    break;
                }
            } else {
                let age = diff.unsigned_abs();
                if age >= window_size {
                    return false;
                }
                break;
            }
        }

        let idx = (seq as usize) & (N - 1);
        let slot = &self.slots[idx];
        loop {
            let prev = slot.load(Ordering::Acquire);
            if prev == tag {
                return false;
            }
            if prev != 0 {
                let prev_seq = prev as u32;
                let diff = seq.wrapping_sub(prev_seq) as i32;
                if diff <= 0 {
                    return false;
                }
            }
            if slot
                .compare_exchange_weak(prev, tag, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
        }
    }
}

struct AtomicPeerSlot {
    addr_hash: AtomicU64,
    redundancy_capable: AtomicBool,
    redundancy_factor: AtomicU8,
    observed_loss_ppm: AtomicU32,
    tx_seq: AtomicU32,
    last_seen_ms: AtomicU64,
    dedup: AtomicDedupWindow<512>,
}

impl AtomicPeerSlot {
    fn new() -> Self {
        Self {
            addr_hash: AtomicU64::new(0),
            redundancy_capable: AtomicBool::new(false),
            redundancy_factor: AtomicU8::new(0),
            observed_loss_ppm: AtomicU32::new(0),
            tx_seq: AtomicU32::new(0),
            last_seen_ms: AtomicU64::new(0),
            dedup: AtomicDedupWindow::new(),
        }
    }

    fn reset_fields(&self, now_ms: u64) {
        self.redundancy_capable.store(false, Ordering::Relaxed);
        self.redundancy_factor.store(0, Ordering::Relaxed);
        self.observed_loss_ppm.store(0, Ordering::Relaxed);
        self.tx_seq.store(0, Ordering::Relaxed);
        self.last_seen_ms.store(now_ms, Ordering::Relaxed);
        self.dedup.reset();
    }
}

struct AtomicPeerTable {
    hasher: RandomState,
    slots: Box<[AtomicPeerSlot]>,
    mask: usize,
    max_probe: usize,
}

impl fmt::Debug for AtomicPeerTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AtomicPeerTable")
            .field("capacity", &self.slots.len())
            .finish_non_exhaustive()
    }
}

impl AtomicPeerTable {
    fn new(requested_capacity: usize) -> Self {
        let cap = requested_capacity.max(8).next_power_of_two();
        let slots: Vec<AtomicPeerSlot> = (0..cap).map(|_| AtomicPeerSlot::new()).collect();
        Self {
            hasher: RandomState::new(),
            slots: slots.into_boxed_slice(),
            mask: cap - 1,
            max_probe: cap.min(32),
        }
    }

    #[inline]
    fn hash_addr(&self, addr: SocketAddr) -> u64 {
        let canon = canonical_addr(addr);
        let mut h = self.hasher.build_hasher();
        canon.hash(&mut h);
        let raw = h.finish();
        if raw == 0 || raw == RECLAIMING_HASH {
            1
        } else {
            raw
        }
    }

    fn get(&self, addr: SocketAddr) -> Option<&AtomicPeerSlot> {
        let key = self.hash_addr(addr);
        let start = (key as usize) & self.mask;
        for step in 0..self.max_probe {
            let slot = &self.slots[(start + step) & self.mask];
            let cur = slot.addr_hash.load(Ordering::Acquire);
            if cur == key {
                return Some(slot);
            }
            if cur == 0 {
                return None;
            }
        }
        None
    }

    fn get_or_insert(&self, addr: SocketAddr, now_ms: u64) -> Option<&AtomicPeerSlot> {
        let key = self.hash_addr(addr);
        let start = (key as usize) & self.mask;
        let mut reclaim_candidate: Option<(usize, u64)> = None;

        for step in 0..self.max_probe {
            let idx = (start + step) & self.mask;
            let slot = &self.slots[idx];
            let cur = slot.addr_hash.load(Ordering::Acquire);
            if cur == key {
                slot.last_seen_ms.store(now_ms, Ordering::Relaxed);
                return Some(slot);
            }
            if cur == 0 {
                match slot.addr_hash.compare_exchange(
                    0,
                    key,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        slot.last_seen_ms.store(now_ms, Ordering::Relaxed);
                        return Some(slot);
                    }
                    Err(actual) if actual == key => {
                        slot.last_seen_ms.store(now_ms, Ordering::Relaxed);
                        return Some(slot);
                    }
                    Err(_) => continue,
                }
            }
            if cur != RECLAIMING_HASH && reclaim_candidate.is_none() {
                let last = slot.last_seen_ms.load(Ordering::Relaxed);
                if now_ms.saturating_sub(last) >= PEER_IDLE_RECLAIM_MS {
                    reclaim_candidate = Some((idx, cur));
                }
            }
        }

        if let Some((idx, stale_key)) = reclaim_candidate {
            let slot = &self.slots[idx];
            if slot
                .addr_hash
                .compare_exchange(
                    stale_key,
                    RECLAIMING_HASH,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                slot.reset_fields(now_ms);
                slot.addr_hash.store(key, Ordering::Release);
                return Some(slot);
            }
        }

        None
    }
}

#[derive(Debug)]
struct SocketSharedState {
    redundancy_factor: AtomicU8,
    /// `0` = automatic adaptation; `1..=3` = fixed forced factor.
    forced_factor: AtomicU8,
    observed_loss_ppm: AtomicU32,
    tx_seq: AtomicU32,
    peers: AtomicPeerTable,
    packets_sent: AtomicU64,
    duplicates_sent: AtomicU64,
    duplicates_dropped_rx: AtomicU64,
    raw_packets_received: AtomicU64,
    wrapped_packets_received: AtomicU64,
}

#[derive(Debug, Clone, Copy)]
enum TelemetryEvent {
    RxRedundancyHeader {
        peer: SocketAddr,
        header: RedundancyHeader,
    },
    QuicPathSample {
        peer: Option<SocketAddr>,
        loss_rate: f64,
        srtt_ms: f64,
    },
    QuicSrtt {
        srtt_ms: f64,
    },
    SetMode(RedundancyMode),
}

struct PeerControllerState {
    controller: AdaptiveRedundancyController,
    expected_accum: u64,
    has_measured: bool,
    last_seen: Instant,
}

impl PeerControllerState {
    fn new(now: Instant) -> Self {
        Self {
            controller: AdaptiveRedundancyController::new(),
            expected_accum: 0,
            has_measured: false,
            last_seen: now,
        }
    }
}

async fn run_telemetry_actor(
    shared: Arc<SocketSharedState>,
    per_peer_auto: bool,
    mut rx: mpsc::Receiver<TelemetryEvent>,
    metrics_tx: watch::Sender<FlakyMetrics>,
) {
    let mut peer_controllers: HashMap<SocketAddr, PeerControllerState> = HashMap::new();
    let mut quic_controller = AdaptiveRedundancyController::new();
    let mut has_quic_measurement = false;
    let mut latest_wire_loss: f64 = 0.0;
    let mut latest_quic_loss: f64 = 0.0;
    let mut latest_srtt_ms: f64 = 0.0;

    let mut flush_interval = tokio::time::interval(Duration::from_millis(200));
    flush_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let effective_factor = |adaptive: u8| -> u8 {
        let forced = shared.forced_factor.load(Ordering::Relaxed);
        if forced > 0 {
            forced.clamp(1, MAX_REDUNDANCY_FACTOR)
        } else {
            adaptive.clamp(1, MAX_REDUNDANCY_FACTOR)
        }
    };

    let publish = |tx: &watch::Sender<FlakyMetrics>,
                   wire_loss: f64,
                   quic_loss: f64,
                   srtt_ms: f64| {
        let snapshot = FlakyMetrics {
            raw_loss_rate: wire_loss,
            quic_loss_rate: quic_loss,
            srtt_ms,
            redundancy_factor: shared.redundancy_factor.load(Ordering::Relaxed),
            packets_sent: shared.packets_sent.load(Ordering::Relaxed),
            duplicates_sent: shared.duplicates_sent.load(Ordering::Relaxed),
            duplicates_dropped_rx: shared.duplicates_dropped_rx.load(Ordering::Relaxed),
        };
        let _ = tx.send(snapshot);
    };

    loop {
        tokio::select! {
            maybe_event = rx.recv() => {
                let Some(event) = maybe_event else {
                    break;
                };
                match event {
                    TelemetryEvent::RxRedundancyHeader { peer, header } => {
                        let peer = canonical_addr(peer);
                        let now = Instant::now();
                        if !peer_controllers.contains_key(&peer)
                            && peer_controllers.len() >= MAX_TELEMETRY_PEERS
                            && let Some(oldest) = peer_controllers
                                .iter()
                                .min_by_key(|(_, st)| st.last_seen)
                                .map(|(addr, _)| *addr)
                        {
                            peer_controllers.remove(&oldest);
                        }

                        let state = peer_controllers
                            .entry(peer)
                            .or_insert_with(|| PeerControllerState::new(now));
                        state.last_seen = now;
                        let prev_factor = state.controller.factor();
                        let prev_loss = state.controller.loss_rate();
                        state.controller.observe_inbound(header);
                        state.expected_accum =
                            state.expected_accum.saturating_add(header.total_copies as u64);

                        let completed_window = state.expected_accum >= 32
                            || state.controller.factor() != prev_factor
                            || (state.controller.loss_rate() - prev_loss).abs() > f64::EPSILON;

                        if completed_window {
                            state.has_measured = true;
                            if state.expected_accum >= 32 {
                                state.expected_accum = 0;
                            }
                            let wire_factor = state.controller.factor();
                            latest_wire_loss = state.controller.loss_rate();

                            let adaptive = if has_quic_measurement {
                                wire_factor.max(quic_controller.factor())
                            } else {
                                wire_factor
                            };
                            let combined = effective_factor(adaptive);

                            let combined_loss = latest_wire_loss.max(if has_quic_measurement {
                                latest_quic_loss
                            } else {
                                0.0
                            });
                            let loss_ppm = (combined_loss.clamp(0.0, 1.0) * 1_000_000.0) as u32;

                            if let Some(slot) = shared.peers.get(peer) {
                                slot.redundancy_factor.store(combined, Ordering::Relaxed);
                                slot.observed_loss_ppm.store(loss_ppm, Ordering::Relaxed);
                            }
                            if !per_peer_auto {
                                shared.redundancy_factor.store(combined, Ordering::Relaxed);
                                shared.observed_loss_ppm.store(loss_ppm, Ordering::Relaxed);
                            } else {
                                shared.observed_loss_ppm.store(loss_ppm, Ordering::Relaxed);
                                let max_factor = peer_controllers
                                    .values()
                                    .filter(|p| p.has_measured)
                                    .map(|p| p.controller.factor())
                                    .max()
                                    .unwrap_or(adaptive)
                                    .max(if has_quic_measurement {
                                        quic_controller.factor()
                                    } else {
                                        1
                                    });
                                shared
                                    .redundancy_factor
                                    .store(effective_factor(max_factor), Ordering::Relaxed);
                            }
                            publish(&metrics_tx, latest_wire_loss, latest_quic_loss, latest_srtt_ms);
                        }
                    }
                    TelemetryEvent::QuicPathSample {
                        peer,
                        loss_rate,
                        srtt_ms,
                    } => {
                        quic_controller.update_loss_sample(loss_rate);
                        has_quic_measurement = true;
                        latest_quic_loss = quic_controller.loss_rate();
                        if srtt_ms > 0.0 {
                            latest_srtt_ms = srtt_ms;
                        }
                        let quic_factor = quic_controller.factor();

                        let wire_factor = if let Some(addr) = peer.map(canonical_addr) {
                            peer_controllers
                                .get(&addr)
                                .filter(|p| p.has_measured)
                                .map(|p| p.controller.factor())
                                .unwrap_or(1)
                        } else {
                            peer_controllers
                                .values()
                                .filter(|p| p.has_measured)
                                .map(|p| p.controller.factor())
                                .max()
                                .unwrap_or(1)
                        };

                        let combined = effective_factor(wire_factor.max(quic_factor));
                        let combined_loss = latest_quic_loss.max(latest_wire_loss);
                        let loss_ppm = (combined_loss.clamp(0.0, 1.0) * 1_000_000.0) as u32;

                        if let Some(addr) = peer.map(canonical_addr)
                            && let Some(slot) = shared.peers.get(addr)
                        {
                            slot.redundancy_factor.store(combined, Ordering::Relaxed);
                            slot.observed_loss_ppm.store(loss_ppm, Ordering::Relaxed);
                        }
                        shared.redundancy_factor.store(combined, Ordering::Relaxed);
                        shared.observed_loss_ppm.store(loss_ppm, Ordering::Relaxed);
                        publish(&metrics_tx, latest_wire_loss, latest_quic_loss, latest_srtt_ms);
                    }
                    TelemetryEvent::QuicSrtt { srtt_ms } => {
                        if srtt_ms > 0.0 {
                            latest_srtt_ms = srtt_ms;
                            publish(&metrics_tx, latest_wire_loss, latest_quic_loss, latest_srtt_ms);
                        }
                    }
                    TelemetryEvent::SetMode(mode) => {
                        let (forced, factor) = match mode {
                            RedundancyMode::Auto => {
                                let adaptive = if has_quic_measurement {
                                    quic_controller.factor()
                                } else {
                                    1
                                };
                                (0u8, adaptive)
                            }
                            RedundancyMode::Fixed1 | RedundancyMode::Off => (1u8, 1u8),
                            RedundancyMode::Fixed2 => (2u8, 2u8),
                            RedundancyMode::Fixed3 => (3u8, 3u8),
                        };
                        shared.forced_factor.store(forced, Ordering::Relaxed);
                        shared.redundancy_factor.store(factor, Ordering::Relaxed);
                        publish(&metrics_tx, latest_wire_loss, latest_quic_loss, latest_srtt_ms);
                    }
                }
            }
            _ = flush_interval.tick() => {
                publish(&metrics_tx, latest_wire_loss, latest_quic_loss, latest_srtt_ms);
            }
        }
    }
}

pub struct AdaptiveRedundancySocket {
    io: tokio::net::UdpSocket,
    inner: UdpSocketState,
    config: RedundancyConfig,
    enabled: AtomicBool,
    shared: Arc<SocketSharedState>,
    telemetry_tx: mpsc::Sender<TelemetryEvent>,
    metrics_rx: watch::Receiver<FlakyMetrics>,
    start_instant: Instant,
}

impl fmt::Debug for AdaptiveRedundancySocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdaptiveRedundancySocket")
            .field("local_addr", &self.io.local_addr())
            .field("enabled", &self.enabled.load(Ordering::Relaxed))
            .field(
                "redundancy_factor",
                &self.shared.redundancy_factor.load(Ordering::Relaxed),
            )
            .finish_non_exhaustive()
    }
}

impl AdaptiveRedundancySocket {
    pub fn new(std_socket: std::net::UdpSocket, config: RedundancyConfig) -> io::Result<Arc<Self>> {
        std_socket.set_nonblocking(true)?;
        let inner = UdpSocketState::new((&std_socket).into())?;
        let io = tokio::net::UdpSocket::from_std(std_socket)?;
        Ok(Self::from_parts(io, inner, config))
    }

    pub fn bind(addr: SocketAddr, config: RedundancyConfig) -> io::Result<Arc<Self>> {
        let sock = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
        if addr.is_ipv6() {
            let _ = sock.set_only_v6(false);
        }
        sock.bind(&addr.into())?;
        let _ = sock.set_recv_buffer_size(2 * 1024 * 1024);
        let _ = sock.set_send_buffer_size(2 * 1024 * 1024);
        sock.set_nonblocking(true)?;
        let std_sock: std::net::UdpSocket = sock.into();
        Self::new(std_sock, config)
    }

    fn from_parts(
        io: tokio::net::UdpSocket,
        inner: UdpSocketState,
        config: RedundancyConfig,
    ) -> Arc<Self> {
        let initial_factor = config.initial_factor.clamp(1, MAX_REDUNDANCY_FACTOR);
        let forced_factor = config
            .forced_factor
            .map(|f| f.clamp(1, MAX_REDUNDANCY_FACTOR))
            .unwrap_or(0);
        let shared = Arc::new(SocketSharedState {
            redundancy_factor: AtomicU8::new(initial_factor),
            forced_factor: AtomicU8::new(forced_factor),
            observed_loss_ppm: AtomicU32::new(0),
            tx_seq: AtomicU32::new(0),
            peers: AtomicPeerTable::new(config.peer_table_capacity),
            packets_sent: AtomicU64::new(0),
            duplicates_sent: AtomicU64::new(0),
            duplicates_dropped_rx: AtomicU64::new(0),
            raw_packets_received: AtomicU64::new(0),
            wrapped_packets_received: AtomicU64::new(0),
        });

        let (telemetry_tx, telemetry_rx) =
            mpsc::channel(config.telemetry_channel_capacity.max(64));
        let initial_metrics = FlakyMetrics {
            redundancy_factor: initial_factor,
            ..FlakyMetrics::default()
        };
        let (metrics_tx, metrics_rx) = watch::channel(initial_metrics);

        let actor_shared = Arc::clone(&shared);
        let per_peer_auto = config.per_peer_auto;
        tokio::spawn(run_telemetry_actor(
            actor_shared,
            per_peer_auto,
            telemetry_rx,
            metrics_tx,
        ));

        Arc::new(Self {
            io,
            inner,
            config,
            enabled: AtomicBool::new(config.enabled),
            shared,
            telemetry_tx,
            metrics_rx,
            start_instant: Instant::now(),
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.io.local_addr()
    }

    pub fn config(&self) -> RedundancyConfig {
        let mut cfg = self.config;
        cfg.enabled = self.enabled.load(Ordering::Relaxed);
        cfg.initial_factor = self.redundancy_factor();
        let forced = self.shared.forced_factor.load(Ordering::Relaxed);
        cfg.forced_factor = if forced > 0 { Some(forced) } else { None };
        cfg
    }

    pub fn redundancy_factor(&self) -> u8 {
        self.shared
            .redundancy_factor
            .load(Ordering::Relaxed)
            .clamp(1, MAX_REDUNDANCY_FACTOR)
    }

    pub fn set_mode(&self, mode: RedundancyMode) {
        let enabled = !matches!(mode, RedundancyMode::Off);
        self.enabled.store(enabled, Ordering::Relaxed);
        let (forced, immediate_factor) = match mode {
            RedundancyMode::Auto => (0, self.redundancy_factor()),
            RedundancyMode::Fixed1 | RedundancyMode::Off => (1, 1),
            RedundancyMode::Fixed2 => (2, 2),
            RedundancyMode::Fixed3 => (3, 3),
        };
        self.shared.forced_factor.store(forced, Ordering::Relaxed);
        self.shared
            .redundancy_factor
            .store(immediate_factor, Ordering::Relaxed);
        let _ = self.telemetry_tx.try_send(TelemetryEvent::SetMode(mode));
    }

    pub fn feed_quic_path_sample(&self, peer: Option<SocketAddr>, loss_rate: f64, srtt_ms: f64) {
        let _ = self.telemetry_tx.try_send(TelemetryEvent::QuicPathSample {
            peer,
            loss_rate: loss_rate.clamp(0.0, 1.0),
            srtt_ms,
        });
    }

    pub fn feed_quic_srtt(&self, srtt_ms: f64) {
        let _ = self
            .telemetry_tx
            .try_send(TelemetryEvent::QuicSrtt { srtt_ms });
    }

    pub fn metrics(&self) -> FlakyMetrics {
        let mut m = *self.metrics_rx.borrow();
        m.redundancy_factor = self.redundancy_factor();
        m.packets_sent = self.shared.packets_sent.load(Ordering::Relaxed);
        m.duplicates_sent = self.shared.duplicates_sent.load(Ordering::Relaxed);
        m.duplicates_dropped_rx = self.shared.duplicates_dropped_rx.load(Ordering::Relaxed);
        m
    }

    #[inline]
    fn elapsed_ms(&self) -> u64 {
        self.start_instant.elapsed().as_millis() as u64
    }

    fn resolve_outbound_mode(&self, destination: SocketAddr) -> (bool, u8, Option<&AtomicPeerSlot>) {
        if !self.enabled.load(Ordering::Relaxed) {
            return (false, 1, None);
        }

        let forced = self.shared.forced_factor.load(Ordering::Relaxed);
        if self.config.per_peer_auto {
            if let Some(slot) = self.shared.peers.get(destination)
                && slot.redundancy_capable.load(Ordering::Relaxed)
            {
                let factor = if forced > 0 {
                    forced
                } else {
                    let peer_factor = slot.redundancy_factor.load(Ordering::Relaxed);
                    if peer_factor > 0 {
                        peer_factor
                    } else {
                        self.shared.redundancy_factor.load(Ordering::Relaxed)
                    }
                }
                .clamp(1, MAX_REDUNDANCY_FACTOR);
                return (true, factor, Some(slot));
            }
            return (false, 1, None);
        }

        let factor = if forced > 0 {
            forced
        } else {
            self.shared.redundancy_factor.load(Ordering::Relaxed)
        }
        .clamp(1, MAX_REDUNDANCY_FACTOR);
        (true, factor, None)
    }

    fn send_wrapped_datagram(
        &self,
        transmit: &Transmit<'_>,
        payload: &[u8],
        factor: u8,
        peer_slot: Option<&AtomicPeerSlot>,
    ) -> io::Result<()> {
        let observed_loss_ppm = match peer_slot {
            Some(slot) => slot
                .observed_loss_ppm
                .load(Ordering::Relaxed)
                .max(self.shared.observed_loss_ppm.load(Ordering::Relaxed)),
            None => self.shared.observed_loss_ppm.load(Ordering::Relaxed),
        };
        let (copies, rtt_sensitive) = redundancy_copies_for_packet(
            payload,
            factor,
            observed_loss_ppm,
            self.config.rtt_size_threshold,
            self.config.duplicate_long_headers,
        );

        let seq = match peer_slot {
            Some(slot) => slot.tx_seq.fetch_add(1, Ordering::Relaxed),
            None => self.shared.tx_seq.fetch_add(1, Ordering::Relaxed),
        };

        let total_len = REDUNDANCY_HEADER_LEN + payload.len();
        let mut stack_buf = [0u8; STACK_TX_BUF_LEN];
        let mut heap_buf: Vec<u8>;
        let buf: &mut [u8] = if total_len <= STACK_TX_BUF_LEN {
            &mut stack_buf[..total_len]
        } else {
            heap_buf = vec![0u8; total_len];
            &mut heap_buf[..total_len]
        };

        buf[REDUNDANCY_HEADER_LEN..].copy_from_slice(payload);

        for copy_idx in 0..copies {
            let hdr = RedundancyHeader {
                seq,
                copy_idx,
                total_copies: copies,
                rtt_sensitive,
            };
            buf[..REDUNDANCY_HEADER_LEN].copy_from_slice(&hdr.encode());

            let wrapped = Transmit {
                destination: transmit.destination,
                ecn: transmit.ecn,
                contents: buf,
                segment_size: None,
                src_ip: transmit.src_ip,
            };

            let send_res = self
                .io
                .try_io(Interest::WRITABLE, || self.inner.send((&self.io).into(), &wrapped));

            match send_res {
                Ok(()) => {
                    if copy_idx == 0 {
                        self.shared.packets_sent.fetch_add(1, Ordering::Relaxed);
                    } else {
                        self.shared.duplicates_sent.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err(e) => {
                    if copy_idx == 0 {
                        return Err(e);
                    }
                    break;
                }
            }
        }

        Ok(())
    }

    fn handle_wrapped_rx(&self, peer: SocketAddr, header: RedundancyHeader, now_ms: u64) -> bool {
        let _ = self
            .telemetry_tx
            .try_send(TelemetryEvent::RxRedundancyHeader { peer, header });

        let fresh = if let Some(slot) = self.shared.peers.get_or_insert(peer, now_ms) {
            slot.redundancy_capable.store(true, Ordering::Relaxed);
            slot.dedup.check_and_insert(header.seq)
        } else {
            true
        };

        if fresh {
            self.shared
                .wrapped_packets_received
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.shared
                .duplicates_dropped_rx
                .fetch_add(1, Ordering::Relaxed);
        }
        fresh
    }

    fn process_rx_batch(
        &self,
        count: usize,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> usize {
        let mut write_idx = 0usize;
        let now_ms = self.elapsed_ms();

        for read_idx in 0..count {
            let orig_meta = meta[read_idx];
            let orig_len = orig_meta.len.min(bufs[read_idx].len());
            if orig_len == 0 {
                continue;
            }
            let orig_stride = if orig_meta.stride == 0 {
                orig_len
            } else {
                orig_meta.stride
            };

            if orig_len <= orig_stride {
                let decoded = RedundancyHeader::decode(&bufs[read_idx][..orig_len]).map(|(h, _)| h);
                match decoded {
                    Some(hdr) => {
                        if !self.handle_wrapped_rx(orig_meta.addr, hdr, now_ms) {
                            continue;
                        }
                        let new_len = orig_len - REDUNDANCY_HEADER_LEN;
                        if write_idx == read_idx {
                            bufs[read_idx].copy_within(REDUNDANCY_HEADER_LEN..orig_len, 0);
                        } else {
                            let (left, right) = bufs.split_at_mut(read_idx);
                            left[write_idx][..new_len]
                                .copy_from_slice(&right[0][REDUNDANCY_HEADER_LEN..orig_len]);
                        }
                        let mut updated = orig_meta;
                        updated.len = new_len;
                        updated.stride = new_len;
                        meta[write_idx] = updated;
                        write_idx += 1;
                    }
                    None => {
                        self.shared
                            .raw_packets_received
                            .fetch_add(1, Ordering::Relaxed);
                        if write_idx != read_idx {
                            let (left, right) = bufs.split_at_mut(read_idx);
                            left[write_idx][..orig_len].copy_from_slice(&right[0][..orig_len]);
                        }
                        let mut updated = orig_meta;
                        updated.len = orig_len;
                        updated.stride = orig_len;
                        meta[write_idx] = updated;
                        write_idx += 1;
                    }
                }
            } else {
                let (new_len, new_stride) = self.process_gro_slot(
                    &mut bufs[read_idx][..orig_len],
                    orig_stride,
                    orig_meta.addr,
                    now_ms,
                );
                if new_len == 0 {
                    continue;
                }
                if write_idx != read_idx {
                    let (left, right) = bufs.split_at_mut(read_idx);
                    left[write_idx][..new_len].copy_from_slice(&right[0][..new_len]);
                }
                let mut updated = orig_meta;
                updated.len = new_len;
                updated.stride = new_stride;
                meta[write_idx] = updated;
                write_idx += 1;
            }
        }

        write_idx
    }

    fn process_gro_slot(
        &self,
        buf: &mut [u8],
        orig_stride: usize,
        peer: SocketAddr,
        now_ms: u64,
    ) -> (usize, usize) {
        let total = buf.len();
        let mut src_off = 0usize;
        let mut dst_off = 0usize;
        let mut out_stride: Option<usize> = None;
        let mut prev_was_short = false;

        while src_off < total {
            let end = (src_off + orig_stride).min(total);
            let chunk_len = end - src_off;
            let decoded = RedundancyHeader::decode(&buf[src_off..end]).map(|(h, _)| h);

            let (payload_start, payload_len, expected_stride) = match decoded {
                Some(hdr) => {
                    if !self.handle_wrapped_rx(peer, hdr, now_ms) {
                        src_off = end;
                        continue;
                    }
                    (
                        src_off + REDUNDANCY_HEADER_LEN,
                        chunk_len - REDUNDANCY_HEADER_LEN,
                        orig_stride.saturating_sub(REDUNDANCY_HEADER_LEN),
                    )
                }
                None => {
                    self.shared
                        .raw_packets_received
                        .fetch_add(1, Ordering::Relaxed);
                    (src_off, chunk_len, orig_stride)
                }
            };

            if payload_len == 0 {
                src_off = end;
                continue;
            }

            if let Some(s) = out_stride {
                if prev_was_short || payload_len > s || expected_stride != s {
                    src_off = end;
                    continue;
                }
            } else {
                out_stride = Some(if payload_len == expected_stride {
                    expected_stride
                } else {
                    payload_len
                });
            }

            if dst_off != payload_start {
                buf.copy_within(payload_start..(payload_start + payload_len), dst_off);
            }
            dst_off += payload_len;
            if let Some(s) = out_stride
                && payload_len < s
            {
                prev_was_short = true;
            }
            src_off = end;
        }

        let final_stride = out_stride.unwrap_or(dst_off).min(dst_off);
        (dst_off, final_stride)
    }
}

type WritableFut = Pin<Box<dyn Future<Output = io::Result<()>> + Send + Sync + 'static>>;

struct WritablePoller {
    socket: Arc<AdaptiveRedundancySocket>,
    fut: Option<WritableFut>,
}

impl fmt::Debug for WritablePoller {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WritablePoller").finish_non_exhaustive()
    }
}

impl UdpPoller for WritablePoller {
    fn poll_writable(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        let fut = this.fut.get_or_insert_with(|| {
            let socket = Arc::clone(&this.socket);
            Box::pin(async move { socket.io.writable().await })
        });
        let res = fut.as_mut().poll(cx);
        if res.is_ready() {
            this.fut = None;
        }
        res
    }
}

impl AsyncUdpSocket for AdaptiveRedundancySocket {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> {
        Box::pin(WritablePoller {
            socket: self,
            fut: None,
        })
    }

    fn try_send(&self, transmit: &Transmit<'_>) -> io::Result<()> {
        let (wrap, factor, peer_slot) = self.resolve_outbound_mode(transmit.destination);
        if !wrap {
            self.io
                .try_io(Interest::WRITABLE, || self.inner.send((&self.io).into(), transmit))?;
            let datagrams = match transmit.segment_size {
                Some(seg) if seg > 0 && seg < transmit.contents.len() => {
                    transmit.contents.len().div_ceil(seg) as u64
                }
                _ => 1,
            };
            self.shared
                .packets_sent
                .fetch_add(datagrams, Ordering::Relaxed);
            return Ok(());
        }

        match transmit.segment_size {
            Some(seg) if seg > 0 && seg < transmit.contents.len() => {
                for (idx, chunk) in transmit.contents.chunks(seg).enumerate() {
                    if let Err(e) = self.send_wrapped_datagram(transmit, chunk, factor, peer_slot) {
                        if idx == 0 {
                            return Err(e);
                        }
                        break;
                    }
                }
                Ok(())
            }
            _ => self.send_wrapped_datagram(transmit, transmit.contents, factor, peer_slot),
        }
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        loop {
            ready!(self.io.poll_recv_ready(cx))?;
            let count = match self.io.try_io(Interest::READABLE, || {
                self.inner.recv((&self.io).into(), bufs, meta)
            }) {
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => return Poll::Ready(Err(e)),
            };
            let kept = self.process_rx_batch(count, bufs, meta);
            if kept > 0 {
                return Poll::Ready(Ok(kept));
            }
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.io.local_addr()
    }

    fn may_fragment(&self) -> bool {
        self.inner.may_fragment()
    }

    fn max_transmit_segments(&self) -> usize {
        if self.enabled.load(Ordering::Relaxed) {
            1
        } else {
            self.inner.max_gso_segments()
        }
    }

    fn max_receive_segments(&self) -> usize {
        self.inner.gro_segments()
    }
}
