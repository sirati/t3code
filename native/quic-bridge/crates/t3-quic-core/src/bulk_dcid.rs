//! Lock-free, zero-unsafe short-header DCID observer for `t3-quic-bulk/1` sidecar connections.
//!
//! Registers each bulk sidecar connection's active 8-byte short-header DCID into
//! [`quinn_flaky::AdaptiveRedundancySocket::bulk_dcid_table`] so bulk datagrams bypass
//! interactive 1x-3x packet duplication on the shared UDP socket and rely solely on
//! `oxbulk-core`'s reactive GF(2^8) MDS FEC and loss-tolerant BBRv2 pacing.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use quinn_flaky::{AdaptiveRedundancySocket, AtomicBulkDcidTable};
use quinn_proto::{
    ConnectError, ConnectionId, Side, TransportError,
    crypto::{self, HeaderKey, KeyPair, Keys, PacketKey, Session},
    transport_parameters::TransportParameters,
};

use crate::transport::BULK_ALPN;

pub struct BulkDcidRegistration {
    enabled: AtomicBool,
    current: AtomicU64,
    table: Arc<AtomicBulkDcidTable>,
}

impl BulkDcidRegistration {
    pub fn new(socket: &AdaptiveRedundancySocket) -> Arc<Self> {
        Self::from_table(socket.bulk_dcid_table())
    }

    pub fn from_table(table: Arc<AtomicBulkDcidTable>) -> Arc<Self> {
        Arc::new(Self {
            enabled: AtomicBool::new(true),
            current: AtomicU64::new(0),
            table,
        })
    }

    fn observe(&self, dcid: [u8; 8]) {
        let next = u64::from_be_bytes(dcid);
        if next == 0 || self.current.load(Ordering::Relaxed) == next {
            return;
        }
        self.remove();
        self.table.register(dcid);
        self.current.store(next, Ordering::Release);
    }

    fn remove(&self) {
        let old = self.current.swap(0, Ordering::AcqRel);
        if old != 0 {
            self.table.unregister(old.to_be_bytes());
        }
    }
}

impl Drop for BulkDcidRegistration {
    fn drop(&mut self) {
        self.remove();
    }
}

struct ObservedHeader(Box<dyn HeaderKey>, Arc<BulkDcidRegistration>);

impl HeaderKey for ObservedHeader {
    fn encrypt(&self, pn_offset: usize, packet: &mut [u8]) {
        self.0.encrypt(pn_offset, packet);
        // Only register default 8-byte short-header DCIDs, never coalesced long headers.
        if pn_offset == 9
            && packet[0] & 0x80 == 0
            && self.1.enabled.load(Ordering::Acquire)
            && let Ok(dcid) = packet[1..9].try_into()
        {
            self.1.observe(dcid);
        }
    }

    fn decrypt(&self, pn_offset: usize, packet: &mut [u8]) {
        self.0.decrypt(pn_offset, packet);
    }

    fn sample_size(&self) -> usize {
        self.0.sample_size()
    }
}

pub struct ObservedClientConfig(
    pub Arc<dyn crypto::ClientConfig>,
    pub Arc<BulkDcidRegistration>,
);

impl crypto::ClientConfig for ObservedClientConfig {
    fn start_session(
        self: Arc<Self>,
        version: u32,
        name: &str,
        params: &TransportParameters,
    ) -> Result<Box<dyn Session>, ConnectError> {
        let session = self.0.clone().start_session(version, name, params)?;
        Ok(Box::new(ObservedSession(session, self.1.clone())))
    }
}

pub struct ObservedServerConfig(
    pub Arc<dyn crypto::ServerConfig>,
    pub Arc<AtomicBulkDcidTable>,
);

impl crypto::ServerConfig for ObservedServerConfig {
    fn initial_keys(
        &self,
        version: u32,
        cid: &ConnectionId,
    ) -> Result<Keys, crypto::UnsupportedVersion> {
        self.0.initial_keys(version, cid)
    }

    fn retry_tag(&self, version: u32, cid: &ConnectionId, packet: &[u8]) -> [u8; 16] {
        self.0.retry_tag(version, cid, packet)
    }

    fn start_session(
        self: Arc<Self>,
        version: u32,
        params: &TransportParameters,
    ) -> Box<dyn Session> {
        // Each client bulk sidecar gets its own DCID registration so multiple clients
        // (e.g. Desktop + Mobile simultaneously) never evict each other's DCID entries.
        let registration = BulkDcidRegistration::from_table(Arc::clone(&self.1));
        Box::new(ObservedSession(
            self.0.clone().start_session(version, params),
            registration,
        ))
    }
}

struct ObservedSession(Box<dyn Session>, Arc<BulkDcidRegistration>);

impl Session for ObservedSession {
    fn initial_keys(&self, cid: &ConnectionId, side: Side) -> Keys {
        self.0.initial_keys(cid, side)
    }

    fn handshake_data(&self) -> Option<Box<dyn Any>> {
        self.0.handshake_data()
    }

    fn peer_identity(&self) -> Option<Box<dyn Any>> {
        self.0.peer_identity()
    }

    fn early_crypto(&self) -> Option<(Box<dyn HeaderKey>, Box<dyn PacketKey>)> {
        self.0.early_crypto()
    }

    fn early_data_accepted(&self) -> Option<bool> {
        self.0.early_data_accepted()
    }

    fn is_handshaking(&self) -> bool {
        self.0.is_handshaking()
    }

    fn read_handshake(&mut self, data: &[u8]) -> Result<bool, TransportError> {
        self.0.read_handshake(data)
    }

    fn transport_parameters(&self) -> Result<Option<TransportParameters>, TransportError> {
        self.0.transport_parameters()
    }

    fn write_handshake(&mut self, buf: &mut Vec<u8>) -> Option<Keys> {
        let mut keys = self.0.write_handshake(buf)?;
        if self
            .0
            .handshake_data()
            .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
            .and_then(|h| h.protocol)
            .as_deref()
            == Some(BULK_ALPN.as_bytes())
        {
            keys.header.local = Box::new(ObservedHeader(keys.header.local, self.1.clone()));
        }
        Some(keys)
    }

    fn next_1rtt_keys(&mut self) -> Option<KeyPair<Box<dyn PacketKey>>> {
        self.0.next_1rtt_keys()
    }

    fn is_valid_retry(&self, cid: &ConnectionId, header: &[u8], payload: &[u8]) -> bool {
        self.0.is_valid_retry(cid, header, payload)
    }

    fn export_keying_material(
        &self,
        output: &mut [u8],
        label: &[u8],
        context: &[u8],
    ) -> Result<(), crypto::ExportKeyingMaterialError> {
        self.0.export_keying_material(output, label, context)
    }
}
