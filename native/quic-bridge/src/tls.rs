//! Persistent Ed25519 self-signed TLS identity for T3 QUIC servers and
//! SHA-256 fingerprint-pinned TLS 1.3 verifier for T3 QUIC clients.

use std::fs;
use std::io;
use std::path::Path;
use std::sync::Arc;

use rcgen::{CertificateParams, KeyPair, PKCS_ED25519};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, Error as TlsError, SignatureScheme};
use sha2::{Digest, Sha256};

const CERT_FILE_NAME: &str = "quic-cert.der";
const KEY_FILE_NAME: &str = "quic-key.der";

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
    for (idx, chunk) in hex_only.as_bytes().chunks_exact(2).enumerate() {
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
    params.distinguished_name.push(rcgen::DnType::CommonName, "T3 Code QUIC Bridge");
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
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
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

/// Constant-time 32-byte digest comparison.
fn ct_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

/// Verifies a QUIC server exclusively by its pinned SHA-256 leaf certificate digest
/// plus full TLS 1.3/1.2 cryptographic handshake signature verification via `ring`.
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
