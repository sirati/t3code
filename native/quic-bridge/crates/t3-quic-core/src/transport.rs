//! QUIC transport and TLS configuration builders backed by `quinn-flaky` and `quinn-bulk`.
//!
//! - Interactive connections (`t3-quic/2`, with `t3-quic/1` legacy fallback) use
//!   `quinn_flaky::flaky_transport_config` paired with `quinn_bulk::LossTolerantBbrFactory`
//!   (`InteractiveCoexistence` 25 ms delay target, 0-RTT, active migration).
//! - Bulk sidecar connections (`t3-quic-bulk/1`) share the SAME UDP port and endpoint via
//!   initial DCID prefix routing (`BULK_DCID_MAGIC`) and use `quinn_bulk::BulkTransportConfig`
//!   (`LossTolerantBbrFactory`, `DelayTargetMode::InteractiveCoexistence`, 8 MiB DATAGRAM buffers)
//!   with short-header DCID bypass registration on `AdaptiveRedundancySocket`.

use std::sync::Arc;
use std::time::Duration;

use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{ClientConfig, EndpointConfig, ServerConfig, TransportConfig};
use quinn_bulk::{
    BulkTransportConfig, CcTelemetryBridge, DelayTargetMode, LossTolerantBbrFactory, MemoryBudget,
    PathKind,
};
use quinn_flaky::{
    AdaptiveRedundancySocket, build_server_config as flaky_build_server_config,
    flaky_endpoint_config, flaky_transport_config,
};
use quinn_proto::ConnectionId;
use rand::RngCore;
use rustls::crypto::CryptoProvider;

use crate::bulk_dcid::{BulkDcidRegistration, ObservedClientConfig, ObservedServerConfig};
use crate::tls::{
    AlpnCertResolver, PinnedFingerprintVerifier, ServerTlsIdentity, WebTransportCertManager,
};

/// Primary ALPN supporting interactive streams + HTTP/1.1 parallel bulk offload.
pub const DEFAULT_ALPN: &str = "t3-quic/2";
/// Legacy ALPN kept for backwards compatibility with older T3 QUIC clients (raw TCP pipe).
pub const LEGACY_ALPN: &str = "t3-quic/1";
/// HTTP/3 WebTransport ALPN for plain browser clients on the shared UDP port.
pub const WEBTRANSPORT_ALPN: &str = "h3";
/// Dedicated ALPN for `quinn-bulk` DATAGRAM + GF(2^8) MDS FEC sidecar connections.
pub const BULK_ALPN: &str = "t3-quic-bulk/1";
/// 4-byte initial DCID prefix used to route incoming connections to `BulkTransportConfig`
/// before TLS handshake completion on the shared server UDP port.
pub const BULK_DCID_MAGIC: [u8; 4] = *b"T3BK";

/// Aggregate memory budget for a bulk sidecar (32 MiB = 4 MiB per lane at pipeline depth 8).
pub const DEFAULT_BULK_MEMORY_BYTES: usize = 32 * 1024 * 1024;

pub fn default_crypto_provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

pub fn build_endpoint_config() -> EndpointConfig {
    flaky_endpoint_config()
}

pub fn is_bulk_initial_dcid(cid: &ConnectionId) -> bool {
    cid.len() >= BULK_DCID_MAGIC.len() && &cid[..BULK_DCID_MAGIC.len()] == BULK_DCID_MAGIC
}

pub fn generate_bulk_initial_dcid() -> ConnectionId {
    let mut bytes = [0u8; 16];
    bytes[..4].copy_from_slice(&BULK_DCID_MAGIC);
    rand::rng().fill_bytes(&mut bytes[4..]);
    ConnectionId::new(&bytes)
}

fn build_pinned_client_tls(
    expected_fingerprint: [u8; 32],
    alpns: Vec<Vec<u8>>,
) -> Result<Arc<rustls::ClientConfig>, String> {
    let provider = default_crypto_provider();
    let verifier = Arc::new(PinnedFingerprintVerifier::new(
        expected_fingerprint,
        Arc::clone(&provider),
    ));
    let mut tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| format!("TLS 1.3 client config error: {e}"))?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();
    tls.alpn_protocols = alpns;
    tls.enable_early_data = true;
    Ok(Arc::new(tls))
}

fn build_server_tls(
    identity: &ServerTlsIdentity,
    alpns: Vec<Vec<u8>>,
) -> Result<rustls::ServerConfig, String> {
    let provider = default_crypto_provider();
    let mut tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| format!("TLS 1.3 server config error: {e}"))?
        .with_no_client_auth()
        .with_single_cert(vec![identity.cert_der.clone()], identity.key_der.clone_key())
        .map_err(|e| format!("TLS server certificate error: {e}"))?;
    tls.alpn_protocols = alpns;
    tls.max_early_data_size = u32::MAX;
    Ok(tls)
}

/// Build a reusable interactive TLS 1.3 client config with pinned SHA-256 verification and
/// 0-RTT enabled. Reuse the returned `Arc<rustls::ClientConfig>` across reconnects so rustls's
/// `ClientSessionCommon` verifier/credential weak pointers stay identical and 0-RTT session
/// tickets remain valid.
pub fn build_interactive_client_tls(
    expected_fingerprint: [u8; 32],
    primary_alpn: &str,
) -> Result<Arc<rustls::ClientConfig>, String> {
    let mut alpns = vec![DEFAULT_ALPN.as_bytes().to_vec()];
    for alpn in [primary_alpn, LEGACY_ALPN] {
        if !alpns.iter().any(|a| a == alpn.as_bytes()) {
            alpns.push(alpn.as_bytes().to_vec());
        }
    }
    build_pinned_client_tls(expected_fingerprint, alpns)
}

/// Build a reusable bulk-sidecar TLS 1.3 client config (`t3-quic-bulk/1`) with 0-RTT enabled.
pub fn build_bulk_client_tls(
    expected_fingerprint: [u8; 32],
) -> Result<Arc<rustls::ClientConfig>, String> {
    build_pinned_client_tls(expected_fingerprint, vec![BULK_ALPN.as_bytes().to_vec()])
}

/// Interactive QUIC transport config backed by `quinn_flaky::flaky_transport_config` and
/// `quinn_bulk::LossTolerantBbrFactory` in `InteractiveCoexistence` mode (25 ms delay target).
pub fn build_interactive_transport_config() -> TransportConfig {
    let mut transport = flaky_transport_config(false, 120, 10);
    // `quinn-flaky >= 0.1.2` installs Cubic by default because `quinn-proto`'s experimental
    // `BbrConfig` has an unbounded Startup cwnd bug. Attach `LossTolerantBbrFactory` with the
    // 25 ms interactive delay target so random non-congestive UDP loss does not collapse cwnd.
    transport.congestion_controller_factory(Arc::new(LossTolerantBbrFactory::new(
        Duration::from_millis(100),
        128 * 1024,
        false,
        true,
    )));
    // Enable RFC 9221 unreliable QUIC DATAGRAMs on `t3-quic/2` for live browser preview video.
    transport.datagram_receive_buffer_size(Some(4 * 1024 * 1024));
    transport.datagram_send_buffer_size(4 * 1024 * 1024);
    // Support dozens/hundreds of simultaneous logical RPC streams (actions, reads, threads,
    // terminals, subscriptions) and HTTP/3 control/QPACK unidirectional streams.
    transport.max_concurrent_bidi_streams(1024u32.into());
    transport.max_concurrent_uni_streams(256u32.into());
    transport
}

/// Interactive QUIC client config backed by a reusable `Arc<rustls::ClientConfig>`.
pub fn build_interactive_client_config(
    tls: Arc<rustls::ClientConfig>,
) -> Result<ClientConfig, String> {
    let quic_crypto = QuicClientConfig::try_from(tls)
        .map_err(|e| format!("interactive QUIC client crypto error: {e}"))?;
    let mut cfg = ClientConfig::new(Arc::new(quic_crypto));
    cfg.transport_config(Arc::new(build_interactive_transport_config()));
    Ok(cfg)
}

/// Interactive QUIC server config accepting `primary_alpn` (`t3-quic/2`), `t3-quic/1`,
/// and HTTP/3 WebTransport (`h3`) via ALPN-based certificate selection.
pub fn build_interactive_server_config(
    identity: &ServerTlsIdentity,
    wt_certs: Arc<WebTransportCertManager>,
    primary_alpn: &str,
) -> Result<ServerConfig, String> {
    let mut alpns = vec![primary_alpn.as_bytes().to_vec()];
    for alpn in [LEGACY_ALPN, WEBTRANSPORT_ALPN] {
        if !alpns.iter().any(|a| a == alpn.as_bytes()) {
            alpns.push(alpn.as_bytes().to_vec());
        }
    }
    let provider = default_crypto_provider();
    let resolver = AlpnCertResolver::new(identity, wt_certs, &provider)?;
    let mut tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| format!("TLS 1.3 server config error: {e}"))?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(resolver));
    tls.alpn_protocols = alpns;
    tls.max_early_data_size = u32::MAX;
    flaky_build_server_config(tls, Arc::new(build_interactive_transport_config()))
        .map_err(|e| format!("interactive QUIC server config error: {e}"))
}

/// Bulk sidecar QUIC client config using `quinn_bulk::BulkTransportConfig` and DCID bypass.
pub fn build_bulk_client_config(
    tls: Arc<rustls::ClientConfig>,
    rtt_hint: Duration,
    socket: &AdaptiveRedundancySocket,
) -> Result<(ClientConfig, Arc<CcTelemetryBridge>, Arc<BulkDcidRegistration>), String> {
    let quic_crypto = QuicClientConfig::try_from(tls)
        .map_err(|e| format!("bulk QUIC client crypto error: {e}"))?;
    let registration = BulkDcidRegistration::new(socket);
    let budget = MemoryBudget::new(DEFAULT_BULK_MEMORY_BYTES, DEFAULT_BULK_MEMORY_BYTES);
    let (transport, cc_bridge) = BulkTransportConfig::new(rtt_hint, budget)
        .with_path_kind(PathKind::DirectUdp)
        .with_delay_target(DelayTargetMode::InteractiveCoexistence)
        .build();

    let mut cfg = ClientConfig::new(Arc::new(ObservedClientConfig(
        Arc::new(quic_crypto),
        Arc::clone(&registration),
    )));
    cfg.initial_dst_cid_provider(Arc::new(generate_bulk_initial_dcid));
    cfg.transport_config(Arc::new(transport));
    Ok((cfg, cc_bridge, registration))
}

/// Bulk sidecar QUIC server config using `quinn_bulk::BulkTransportConfig` and DCID bypass.
pub fn build_bulk_server_config(
    identity: &ServerTlsIdentity,
    socket: &AdaptiveRedundancySocket,
) -> Result<(ServerConfig, Arc<CcTelemetryBridge>), String> {
    let tls = build_server_tls(identity, vec![BULK_ALPN.as_bytes().to_vec()])?;
    let quic_crypto = QuicServerConfig::try_from(tls)
        .map_err(|e| format!("bulk QUIC server crypto error: {e}"))?;
    let table = socket.bulk_dcid_table();
    let budget = MemoryBudget::new(DEFAULT_BULK_MEMORY_BYTES, DEFAULT_BULK_MEMORY_BYTES);
    let (transport, cc_bridge) = BulkTransportConfig::new(Duration::from_millis(60), budget)
        .with_path_kind(PathKind::DirectUdp)
        .with_delay_target(DelayTargetMode::InteractiveCoexistence)
        .build();

    let mut cfg = ServerConfig::with_crypto(Arc::new(ObservedServerConfig(
        Arc::new(quic_crypto),
        table,
    )));
    cfg.transport_config(Arc::new(transport));
    cfg.migration(true);
    Ok((cfg, cc_bridge))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interactive_transport_config_uses_flaky_defaults_datagrams_and_loss_tolerant_bbr() {
        let transport = build_interactive_transport_config();
        let dbg = format!("{transport:?}");
        assert!(dbg.contains("initial_mtu: 1200"), "unexpected debug: {dbg}");
        assert!(
            dbg.contains("stream_receive_window: 2097152"),
            "unexpected debug: {dbg}"
        );
        assert!(
            dbg.contains("datagram_receive_buffer_size: Some(4194304)"),
            "unexpected debug: {dbg}"
        );
        assert!(
            dbg.contains("datagram_send_buffer_size: 4194304"),
            "unexpected debug: {dbg}"
        );
        assert!(
            dbg.contains("keep_alive_interval: Some(10s)"),
            "unexpected debug: {dbg}"
        );
        assert!(
            dbg.contains("max_concurrent_bidi_streams: 1024"),
            "unexpected debug: {dbg}"
        );
        assert!(
            dbg.contains("max_concurrent_uni_streams: 256"),
            "unexpected debug: {dbg}"
        );
    }
}
