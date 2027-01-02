//! Runtime-generated Ed25519 self-signed TLS identity for native T3 QUIC clients,
//! short-lived auto-rotating ECDSA P-256 identity for browser WebTransport (`h3`),
//! ALPN-aware server certificate resolver, and SHA-256 fingerprint-pinned verifier.

use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use rcgen::{CertificateParams, KeyPair, PKCS_ECDSA_P256_SHA256, PKCS_ED25519};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls::{DigitallySignedStruct, Error as TlsError, SignatureScheme};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use tokio::sync::watch;

const CERT_FILE_NAME: &str = "quic-cert.der";
const KEY_FILE_NAME: &str = "quic-key.der";

const WT_CERT_FILE_NAME: &str = "webtransport-cert.der";
const WT_KEY_FILE_NAME: &str = "webtransport-key.der";
const WT_EXP_FILE_NAME: &str = "webtransport-exp.txt";
const WT_BACKDATE_SECS: i64 = 3_600;
const WT_LIFETIME_SECS: i64 = 12 * 86_400;
const WT_ROTATE_MARGIN_SECS: i64 = 3 * 86_400;
const WT_MAX_VALIDITY_SECS: i64 = 14 * 86_400;

static TMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

pub struct ServerTlsIdentity {
    pub cert_der: CertificateDer<'static>,
    pub key_der: PrivateKeyDer<'static>,
    pub fingerprint_sha256: String,
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

pub fn decode_fingerprint_hex(hex_str: &str) -> Result<[u8; 32], String> {
    let clean = hex_str.trim().to_ascii_lowercase();
    let clean = clean.strip_prefix("sha256:").unwrap_or(&clean);
    let hex_only: String = clean.chars().filter(|c| *c != ':').collect();
    if hex_only.len() != 64 {
        return Err(format!(
            "expected 64-char SHA-256 hex fingerprint, got {} chars",
            hex_only.len()
        ));
    }
    let mut out = [0u8; 32];
    let (chunks, _) = hex_only.as_bytes().as_chunks::<2>();
    for (idx, chunk) in chunks.iter().enumerate() {
        let s = std::str::from_utf8(chunk).map_err(|_| "invalid utf8 in fingerprint")?;
        out[idx] = u8::from_str_radix(s, 16)
            .map_err(|_| format!("invalid hex byte '{s}' in fingerprint"))?;
    }
    Ok(out)
}

/// Load a persisted Ed25519 certificate from `cert_dir`, or generate and atomically save one.
pub fn load_or_create_server_identity(cert_dir: &Path) -> io::Result<ServerTlsIdentity> {
    fs::create_dir_all(cert_dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(cert_dir, fs::Permissions::from_mode(0o700));
    }

    let cert_path = cert_dir.join(CERT_FILE_NAME);
    let key_path = cert_dir.join(KEY_FILE_NAME);

    if let (Ok(cert_bytes), Ok(key_bytes)) = (fs::read(&cert_path), fs::read(&key_path))
        && !cert_bytes.is_empty()
        && !key_bytes.is_empty()
    {
        let fingerprint_sha256 = sha256_hex(&cert_bytes);
        return Ok(ServerTlsIdentity {
            cert_der: CertificateDer::from(cert_bytes),
            key_der: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_bytes)),
            fingerprint_sha256,
        });
    }

    let mut params = CertificateParams::new(vec!["t3-quic.local".to_string()])
        .map_err(|e| io::Error::other(format!("certificate params error: {e}")))?;
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "T3 Code QUIC Bridge");
    let key_pair = KeyPair::generate_for(&PKCS_ED25519)
        .map_err(|e| io::Error::other(format!("ed25519 keygen error: {e}")))?;
    let cert = params
        .self_signed(&key_pair)
        .map_err(|e| io::Error::other(format!("self-sign error: {e}")))?;

    let cert_bytes = cert.der().to_vec();
    let key_bytes = key_pair.serialize_der();

    write_atomic(&cert_path, &cert_bytes, 0o644)?;
    write_atomic(&key_path, &key_bytes, 0o600)?;

    let fingerprint_sha256 = sha256_hex(&cert_bytes);
    Ok(ServerTlsIdentity {
        cert_der: CertificateDer::from(cert_bytes),
        key_der: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_bytes)),
        fingerprint_sha256,
    })
}

fn write_atomic(path: &Path, bytes: &[u8], mode: u32) -> io::Result<()> {
    let seq = TMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("tmp.{}.{seq}", std::process::id()));
    fs::write(&tmp, bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&tmp, fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    let _ = mode;
    fs::rename(&tmp, path)?;
    Ok(())
}

fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn is_wt_cert_reusable(not_after_unix: i64, now_secs: i64) -> bool {
    not_after_unix > now_secs + WT_ROTATE_MARGIN_SECS
        && not_after_unix <= now_secs + WT_MAX_VALIDITY_SECS
}

struct WebTransportCertState {
    certified_key: Arc<CertifiedKey>,
    fingerprint_sha256: String,
    not_after_unix: i64,
}

fn try_load_persisted_wt_cert(
    cert_dir: &Path,
    provider: &CryptoProvider,
    now_secs: i64,
) -> Option<WebTransportCertState> {
    let exp_raw = fs::read_to_string(cert_dir.join(WT_EXP_FILE_NAME)).ok()?;
    let not_after_unix = exp_raw.trim().parse::<i64>().ok()?;
    if !is_wt_cert_reusable(not_after_unix, now_secs) {
        return None;
    }
    let cert_bytes = fs::read(cert_dir.join(WT_CERT_FILE_NAME)).ok()?;
    let key_bytes = fs::read(cert_dir.join(WT_KEY_FILE_NAME)).ok()?;
    if cert_bytes.is_empty() || key_bytes.is_empty() {
        return None;
    }
    let certified_key = CertifiedKey::from_der(
        vec![CertificateDer::from(cert_bytes.clone())],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_bytes)),
        provider,
    )
    .ok()?;
    Some(WebTransportCertState {
        certified_key: Arc::new(certified_key),
        fingerprint_sha256: sha256_hex(&cert_bytes),
        not_after_unix,
    })
}

fn generate_and_persist_wt_cert(
    cert_dir: &Path,
    provider: &CryptoProvider,
    now_secs: i64,
) -> io::Result<WebTransportCertState> {
    let not_before_secs = now_secs - WT_BACKDATE_SECS;
    let not_after_secs = now_secs + WT_LIFETIME_SECS;
    let not_before = OffsetDateTime::from_unix_timestamp(not_before_secs)
        .map_err(|e| io::Error::other(format!("invalid WebTransport not_before timestamp: {e}")))?;
    let not_after = OffsetDateTime::from_unix_timestamp(not_after_secs)
        .map_err(|e| io::Error::other(format!("invalid WebTransport not_after timestamp: {e}")))?;

    let mut params = CertificateParams::new(vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
        "t3-quic.local".to_string(),
    ])
    .map_err(|e| io::Error::other(format!("WebTransport certificate params error: {e}")))?;
    params.not_before = not_before;
    params.not_after = not_after;
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "T3 Code WebTransport");

    let key_pair = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)
        .map_err(|e| io::Error::other(format!("ECDSA P-256 keygen error: {e}")))?;
    let cert = params
        .self_signed(&key_pair)
        .map_err(|e| io::Error::other(format!("WebTransport self-sign error: {e}")))?;

    let cert_bytes = cert.der().to_vec();
    let key_bytes = key_pair.serialize_der();
    let certified_key = CertifiedKey::from_der(
        vec![CertificateDer::from(cert_bytes.clone())],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_bytes.clone())),
        provider,
    )
    .map_err(|e| io::Error::other(format!("WebTransport certified key error: {e}")))?;

    write_atomic(&cert_dir.join(WT_CERT_FILE_NAME), &cert_bytes, 0o644)?;
    write_atomic(&cert_dir.join(WT_KEY_FILE_NAME), &key_bytes, 0o600)?;
    write_atomic(
        &cert_dir.join(WT_EXP_FILE_NAME),
        not_after_secs.to_string().as_bytes(),
        0o644,
    )?;

    Ok(WebTransportCertState {
        certified_key: Arc::new(certified_key),
        fingerprint_sha256: sha256_hex(&cert_bytes),
        not_after_unix: not_after_secs,
    })
}

/// Manages the short-lived (`<= 14 days`) ECDSA P-256 certificate required by W3C
/// WebTransport `serverCertificateHashes` and publishes live SHA-256 fingerprint updates
/// whenever it rotates.
pub struct WebTransportCertManager {
    cert_dir: PathBuf,
    provider: Arc<CryptoProvider>,
    state: RwLock<WebTransportCertState>,
    fingerprint_tx: watch::Sender<String>,
}

impl fmt::Debug for WebTransportCertManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("WebTransportCertManager")
            .field("cert_dir", &self.cert_dir)
            .field("fingerprint_sha256", &state.fingerprint_sha256)
            .field("not_after_unix", &state.not_after_unix)
            .finish()
    }
}

impl WebTransportCertManager {
    pub fn load_or_create(cert_dir: &Path, provider: Arc<CryptoProvider>) -> io::Result<Arc<Self>> {
        Self::load_or_create_at(cert_dir, provider, unix_now_secs())
    }

    pub(crate) fn load_or_create_at(
        cert_dir: &Path,
        provider: Arc<CryptoProvider>,
        now_secs: i64,
    ) -> io::Result<Arc<Self>> {
        fs::create_dir_all(cert_dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(cert_dir, fs::Permissions::from_mode(0o700));
        }

        let initial = try_load_persisted_wt_cert(cert_dir, &provider, now_secs)
            .map(Ok)
            .unwrap_or_else(|| generate_and_persist_wt_cert(cert_dir, &provider, now_secs))?;
        let (fingerprint_tx, _) = watch::channel(initial.fingerprint_sha256.clone());

        Ok(Arc::new(Self {
            cert_dir: cert_dir.to_path_buf(),
            provider,
            state: RwLock::new(initial),
            fingerprint_tx,
        }))
    }

    pub fn active_certified_key(&self) -> Arc<CertifiedKey> {
        Arc::clone(
            &self
                .state
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .certified_key,
        )
    }

    pub fn current_fingerprint(&self) -> String {
        self.state
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .fingerprint_sha256
            .clone()
    }

    pub fn subscribe_fingerprint(&self) -> watch::Receiver<String> {
        self.fingerprint_tx.subscribe()
    }

    pub fn rotate_if_needed(&self) -> io::Result<Option<String>> {
        self.rotate_if_needed_at(unix_now_secs())
    }

    pub(crate) fn rotate_if_needed_at(&self, now_secs: i64) -> io::Result<Option<String>> {
        {
            let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
            if is_wt_cert_reusable(guard.not_after_unix, now_secs) {
                return Ok(None);
            }
        }

        let mut guard = self.state.write().unwrap_or_else(|e| e.into_inner());
        if is_wt_cert_reusable(guard.not_after_unix, now_secs) {
            return Ok(None);
        }
        let next = generate_and_persist_wt_cert(&self.cert_dir, &self.provider, now_secs)?;
        let new_fp = next.fingerprint_sha256.clone();
        *guard = next;
        let _ = self.fingerprint_tx.send(new_fp.clone());
        Ok(Some(new_fp))
    }
}

/// Selects the short-lived ECDSA P-256 certificate for HTTP/3 WebTransport (`h3`) clients
/// and the long-lived Ed25519 certificate for native T3 QUIC clients.
#[derive(Debug)]
pub struct AlpnCertResolver {
    native_key: Arc<CertifiedKey>,
    wt_certs: Arc<WebTransportCertManager>,
}

impl AlpnCertResolver {
    pub fn new(
        native_identity: &ServerTlsIdentity,
        wt_certs: Arc<WebTransportCertManager>,
        provider: &CryptoProvider,
    ) -> Result<Self, String> {
        let native_key = CertifiedKey::from_der(
            vec![native_identity.cert_der.clone()],
            native_identity.key_der.clone_key(),
            provider,
        )
        .map_err(|e| format!("TLS server certificate error: {e}"))?;
        Ok(Self {
            native_key: Arc::new(native_key),
            wt_certs,
        })
    }
}

impl ResolvesServerCert for AlpnCertResolver {
    fn resolve(&self, client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let wants_h3 = client_hello
            .alpn()
            .is_some_and(|mut alpns| alpns.any(|alpn| alpn == b"h3"));
        if wants_h3 {
            Some(self.wt_certs.active_certified_key())
        } else {
            Some(Arc::clone(&self.native_key))
        }
    }
}

fn ct_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

#[derive(Debug)]
pub struct PinnedFingerprintVerifier {
    expected_sha256: [u8; 32],
    provider: Arc<CryptoProvider>,
}

impl PinnedFingerprintVerifier {
    pub fn new(expected_sha256: [u8; 32], provider: Arc<CryptoProvider>) -> Self {
        Self {
            expected_sha256,
            provider,
        }
    }
}

impl ServerCertVerifier for PinnedFingerprintVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        let actual: [u8; 32] = Sha256::digest(end_entity.as_ref()).into();
        if ct_eq_32(&actual, &self.expected_sha256) {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(TlsError::General(format!(
                "QUIC server certificate fingerprint mismatch (got {})",
                sha256_hex(end_entity.as_ref())
            )))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::default_crypto_provider;

    #[test]
    fn wt_cert_manager_reuses_valid_cert_and_rotates_near_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let provider = default_crypto_provider();
        let t0 = 1_800_000_000i64;

        let mgr = WebTransportCertManager::load_or_create_at(dir.path(), Arc::clone(&provider), t0)
            .unwrap();
        let fp1 = mgr.current_fingerprint();
        assert_eq!(fp1.len(), 64);

        let exp: i64 = fs::read_to_string(dir.path().join(WT_EXP_FILE_NAME))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(exp, t0 + WT_LIFETIME_SECS);
        // Validity span = 12d 1h = 289h, strictly <= 14d (336h).
        assert!(WT_LIFETIME_SECS + WT_BACKDATE_SECS <= WT_MAX_VALIDITY_SECS);

        // Reloading 1 day later reuses the exact same persisted certificate.
        let mgr_reloaded = WebTransportCertManager::load_or_create_at(
            dir.path(),
            Arc::clone(&provider),
            t0 + 86_400,
        )
        .unwrap();
        assert_eq!(mgr_reloaded.current_fingerprint(), fp1);

        // No rotation when >= 3 days remain.
        let mut rx = mgr.subscribe_fingerprint();
        assert_eq!(mgr.rotate_if_needed_at(t0 + 8 * 86_400).unwrap(), None);

        // Rotates once < 3 days remain (9.5 days after creation) and notifies watch subscribers.
        let fp2 = mgr
            .rotate_if_needed_at(t0 + 9 * 86_400 + 43_200)
            .unwrap()
            .expect("expected rotation");
        assert_eq!(fp2.len(), 64);
        assert_ne!(fp2, fp1);
        assert_eq!(mgr.current_fingerprint(), fp2);
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), fp2);
    }

    #[test]
    fn wt_cert_manager_regenerates_corrupt_or_overlong_persisted_cert() {
        let dir = tempfile::tempdir().unwrap();
        let provider = default_crypto_provider();
        let t0 = 1_800_000_000i64;

        let mgr = WebTransportCertManager::load_or_create_at(dir.path(), Arc::clone(&provider), t0)
            .unwrap();
        let fp1 = mgr.current_fingerprint();

        // Expiry beyond 14 days from now violates W3C serverCertificateHashes and must regenerate.
        fs::write(
            dir.path().join(WT_EXP_FILE_NAME),
            (t0 + 20 * 86_400).to_string(),
        )
        .unwrap();
        let mgr_overlong =
            WebTransportCertManager::load_or_create_at(dir.path(), Arc::clone(&provider), t0)
                .unwrap();
        assert_ne!(mgr_overlong.current_fingerprint(), fp1);

        // Corrupt DER must also regenerate cleanly.
        let fp2 = mgr_overlong.current_fingerprint();
        fs::write(dir.path().join(WT_CERT_FILE_NAME), b"not-valid-der").unwrap();
        let mgr_corrupt =
            WebTransportCertManager::load_or_create_at(dir.path(), Arc::clone(&provider), t0)
                .unwrap();
        assert_ne!(mgr_corrupt.current_fingerprint(), fp2);
    }
}
