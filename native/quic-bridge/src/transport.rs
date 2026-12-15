//! QUIC transport, endpoint, client, and server configuration tuned for flaky networks.
//!
//! Techniques adapted from OxSSH's `oxssh-flaky`:
//! - BBR congestion control (avoids Cubic collapse on random Wi-Fi/cellular packet loss).
//! - Tight loss recovery (`packet_threshold(3)`, `time_threshold(1.125)`, aggressive ACK frequency).
//! - Fixed QUIC bit preserved (`grease_quic_bit(false)`) for zero-cost outer redundancy demuxing.
//! - Conservative MTU discovery (`1200..=1440`) leaving headroom for the 5-byte redundancy header.
//! - 0-RTT early data + active QUIC connection migration.

use std::sync::Arc;
use std::time::Duration;

use quinn::congestion::BbrConfig;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{
    AckFrequencyConfig, ClientConfig, EndpointConfig, IdleTimeout, MtuDiscoveryConfig,
    ServerConfig, TransportConfig, VarInt,
};
use rustls::client::ClientSessionMemoryCache;
use rustls::crypto::CryptoProvider;

use crate::tls::{PinnedFingerprintVerifier, ServerTlsIdentity};

pub const DEFAULT_ALPN: &str = "t3-quic/1";
pub const DEFAULT_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(5);
pub const DEFAULT_MAX_IDLE_TIMEOUT: Duration = Duration::from_secs(120);
pub const DEFAULT_INITIAL_RTT: Duration = Duration::from_millis(100);
pub const DEFAULT_INITIAL_MTU: u16 = 1200;
pub const DEFAULT_UPPER_MTU: u16 = 1440;
pub const DEFAULT_MAX_ACK_DELAY: Duration = Duration::from_millis(15);

#[allow(deprecated)]
pub fn ring_crypto_provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

pub fn build_flaky_transport_config() -> TransportConfig {
    let mut cfg = TransportConfig::default();

    cfg.congestion_controller_factory(Arc::new(BbrConfig::default()));

    // Tight loss recovery for rapid detection on lossy Wi-Fi / hotspot links.
    cfg.packet_threshold(3);
    cfg.time_threshold(1.125);
    cfg.initial_rtt(DEFAULT_INITIAL_RTT);
    cfg.persistent_congestion_threshold(3);

    let mut ack_cfg = AckFrequencyConfig::default();
    ack_cfg.ack_eliciting_threshold(VarInt::from_u32(1));
    ack_cfg.max_ack_delay(Some(DEFAULT_MAX_ACK_DELAY));
    ack_cfg.reordering_threshold(VarInt::from_u32(1));
    cfg.ack_frequency_config(Some(ack_cfg));

    cfg.initial_mtu(DEFAULT_INITIAL_MTU);
    let mut mtu_cfg = MtuDiscoveryConfig::default();
    mtu_cfg.upper_bound(DEFAULT_UPPER_MTU);
    cfg.mtu_discovery_config(Some(mtu_cfg));

    cfg.keep_alive_interval(Some(DEFAULT_KEEP_ALIVE_INTERVAL));
    if let Ok(idle) = IdleTimeout::try_from(DEFAULT_MAX_IDLE_TIMEOUT) {
        cfg.max_idle_timeout(Some(idle));
    }

    // Generous stream concurrency for multiplexed HTTP API + WebSocket + asset fetches.
    cfg.max_concurrent_bidi_streams(VarInt::from_u32(512));
    cfg.max_concurrent_uni_streams(VarInt::from_u32(64));

    cfg
}

pub fn build_endpoint_config() -> EndpointConfig {
    let mut cfg = EndpointConfig::default();
    cfg.grease_quic_bit(false);
    cfg
}

pub fn build_server_config(
    identity: &ServerTlsIdentity,
    alpn: &str,
) -> Result<ServerConfig, String> {
    let provider = ring_crypto_provider();
    let mut tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| format!("TLS13 server config error: {e}"))?
        .with_no_client_auth()
        .with_single_cert(vec![identity.cert_der.clone()], identity.key_der.clone_key())
        .map_err(|e| format!("server cert error: {e}"))?;

    tls.alpn_protocols = vec![alpn.as_bytes().to_vec()];
    tls.max_early_data_size = u32::MAX;

    let quic_crypto = QuicServerConfig::try_from(tls)
        .map_err(|e| format!("QUIC server crypto config error: {e}"))?;
    let mut server_cfg = ServerConfig::with_crypto(Arc::new(quic_crypto));
    server_cfg.transport_config(Arc::new(build_flaky_transport_config()));
    server_cfg.migration(true);
    Ok(server_cfg)
}

pub fn build_client_config(
    expected_fingerprint: [u8; 32],
    alpn: &str,
) -> Result<ClientConfig, String> {
    let provider = ring_crypto_provider();
    let verifier = Arc::new(PinnedFingerprintVerifier::new(
        expected_fingerprint,
        Arc::clone(&provider),
    ));

    let mut tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| format!("TLS13 client config error: {e}"))?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();

    tls.alpn_protocols = vec![alpn.as_bytes().to_vec()];
    tls.enable_early_data = true;
    tls.resumption = rustls::client::Resumption::store(Arc::new(ClientSessionMemoryCache::new(64)));

    let quic_crypto = QuicClientConfig::try_from(tls)
        .map_err(|e| format!("QUIC client crypto config error: {e}"))?;
    let mut client_cfg = ClientConfig::new(Arc::new(quic_crypto));
    client_cfg.transport_config(Arc::new(build_flaky_transport_config()));
    Ok(client_cfg)
}
