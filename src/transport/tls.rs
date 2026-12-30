//! TLS 1.2/1.3 server and client configuration using `rustls`, `tokio-rustls`, `aws-lc-rs`,
//! and pure-Rust `p12-keystore` for modern PBES2/AES-256 PKCS#12 (`.jks` and `.p12`)
//! keystores and truststores without PEM sidecars.
//!
//! Mirrors:
//! - `org.apache.celeborn.common.network.ssl.SSLFactory`
//! - `org.apache.celeborn.common.network.ssl.SSLUtils`
//! - `org.apache.celeborn.common.network.ssl.ReloadingX509TrustManager`

use std::fmt;
use std::fs;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::common::error::CelebornError;
use crate::common::transport_conf::{SslSettings, TransportConf};
use aws_lc_rs::rand::{SecureRandom, SystemRandom};
use aws_lc_rs::signature::{EcdsaKeyPair, KeyPair, ECDSA_P256_SHA256_ASN1_SIGNING};
use p12_keystore::{
    Certificate as P12Certificate, EncryptionAlgorithm, KeyStore as P12KeyStore, KeyStoreEntry,
    MacAlgorithm, Pkcs12ImportPolicy, PrivateKey as P12PrivateKey, PrivateKeyChain,
};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::verify_server_cert_signed_by_trust_anchor;
use rustls::crypto::aws_lc_rs::cipher_suite;
use rustls::crypto::{
    verify_tls12_signature, verify_tls13_signature, CryptoProvider, WebPkiSupportedAlgorithms,
};
use rustls::pki_types::pem::{Error as PemError, PemObject};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{ParsedCertificate, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, DistinguishedName, RootCertStore,
    ServerConfig, SignatureScheme, SupportedCipherSuite, SupportedProtocolVersion,
};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tracing::{debug, error, info, warn};
use x509_parser::time::ASN1Time;

/// Default requested TLS protocol when none is explicitly configured on the builder,
/// matching `SSLFactory.Builder.requestedProtocol(null)`.
pub const DEFAULT_TLS_PROTOCOL: &str = "TLSv1.3";

/// Default TLS handshake timeout (`celeborn.ssl.<module>.handshakeTimeout` default = 10s).
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Default truststore reload polling interval (`celeborn.ssl.<module>.trustStoreReloadIntervalMs` default = 10s).
pub const DEFAULT_RELOAD_INTERVAL: Duration = Duration::from_secs(10);

/// Default maximum encrypted block size (`celeborn.ssl.<module>.maxEncryptedBlockSize` default = 64 KiB).
pub const DEFAULT_MAX_ENCRYPTED_BLOCK_SIZE: usize = 64 * 1024;

/// Default self-signed certificate validity period in days (`SSLUtils.CERTIFICATE_VALIDITY`).
pub const DEFAULT_SELF_SIGNED_VALIDITY_DAYS: u32 = 365;

/// Maximum keystore or truststore file size read into memory (16 MiB).
pub const MAX_STORE_FILE_BYTES: u64 = 16 * 1024 * 1024;

/// Legacy JKS binary header magic (`0xFEEDFEED`).
const LEGACY_JKS_MAGIC: [u8; 4] = [0xFE, 0xED, 0xFE, 0xED];

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors produced when configuring, loading, reloading, or performing TLS handshakes.
#[derive(Debug, Error)]
pub enum TlsError {
    /// Filesystem or network I/O error.
    #[error(transparent)]
    Io(#[from] io::Error),

    /// Configuration resolution error from `celeborn-common`.
    #[error(transparent)]
    Config(#[from] CelebornError),

    /// Invalid or contradictory TLS configuration.
    #[error("invalid TLS configuration: {0}")]
    InvalidConfig(String),

    /// Server-side TLS requested without a configured keystore or auto-SSL certificate.
    #[error("not a client connection and no keystore/keys configured")]
    MissingKeyStore,

    /// Store file exceeds [`MAX_STORE_FILE_BYTES`].
    #[error("TLS store file '{}' size {size} exceeds maximum allowed {max_bytes} bytes", path.display())]
    FileTooLarge {
        path: PathBuf,
        size: u64,
        max_bytes: u64,
    },

    /// Failed to parse or validate a keystore file.
    #[error("failed to load keystore{}: {message}", format_opt_path(path.as_deref()))]
    KeyStoreLoad {
        path: Option<PathBuf>,
        message: String,
    },

    /// Failed to parse or validate a truststore file.
    #[error("failed to load truststore{}: {message}", format_opt_path(path.as_deref()))]
    TrustStoreLoad {
        path: Option<PathBuf>,
        message: String,
    },

    /// Requested TLS protocol version is unsupported or insecure.
    #[error("unsupported TLS protocol: {0}")]
    UnsupportedProtocol(String),

    /// Enabled cipher suites have no overlap with the enabled TLS protocol versions.
    #[error("no enabled cipher suites are compatible with the enabled TLS protocol(s): {0}")]
    NoCompatibleCiphers(String),

    /// Self-signed or dev certificate generation failed.
    #[error("failed to generate certificate: {0}")]
    CertificateGeneration(String),

    /// Underlying `rustls` configuration or protocol error.
    #[error("rustls error: {0}")]
    Rustls(#[from] rustls::Error),

    /// TLS handshake did not complete within the configured timeout.
    #[error("TLS handshake timed out after {0:?}")]
    HandshakeTimeout(Duration),

    /// TLS handshake failed (e.g., plaintext sent on TLS port, certificate rejected, protocol mismatch).
    #[error("TLS handshake failed: {0}")]
    HandshakeFailed(#[source] io::Error),

    /// Invalid SNI / server name supplied to client connect.
    #[error("invalid TLS server name '{0}'")]
    InvalidServerName(String),
}

fn format_opt_path(path: Option<&Path>) -> String {
    match path {
        Some(p) => format!(" '{}'", p.display()),
        None => String::new(),
    }
}

impl From<TlsError> for CelebornError {
    fn from(err: TlsError) -> Self {
        match err {
            TlsError::Config(e) => e,
            TlsError::InvalidConfig(msg)
            | TlsError::UnsupportedProtocol(msg)
            | TlsError::NoCompatibleCiphers(msg) => CelebornError::invalid_config(msg),
            other => CelebornError::celeborn_io_with_source(other.to_string(), other),
        }
    }
}

// ---------------------------------------------------------------------------
// Key Material & PKCS#12 / PEM Store Loading
// ---------------------------------------------------------------------------

/// Loaded certificate chain (leaf first) and private key material.
///
/// The private key bytes are redacted in [`fmt::Debug`].
pub struct KeyMaterial {
    cert_chain: Vec<CertificateDer<'static>>,
    private_key: PrivateKeyDer<'static>,
}

impl KeyMaterial {
    /// Creates a new `KeyMaterial` after verifying non-empty certificate chain and key validity.
    pub fn new(
        cert_chain: Vec<CertificateDer<'static>>,
        private_key: PrivateKeyDer<'static>,
    ) -> Result<Self, TlsError> {
        if cert_chain.is_empty() {
            return Err(TlsError::KeyStoreLoad {
                path: None,
                message: "certificate chain is empty".to_string(),
            });
        }
        // Validate key and certificate compatibility upfront using aws-lc-rs.
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        CertifiedKey::from_der(cert_chain.clone(), private_key.clone_key(), &provider).map_err(
            |e| TlsError::KeyStoreLoad {
                path: None,
                message: format!("invalid key/certificate material: {e}"),
            },
        )?;
        Ok(Self {
            cert_chain,
            private_key,
        })
    }

    /// Returns the certificate chain (leaf first, root/intermediate last).
    #[inline]
    pub fn cert_chain(&self) -> &[CertificateDer<'static>] {
        &self.cert_chain
    }

    /// Clones the private key for rustls configuration.
    #[inline]
    pub fn clone_private_key(&self) -> PrivateKeyDer<'static> {
        self.private_key.clone_key()
    }
}

impl Clone for KeyMaterial {
    fn clone(&self) -> Self {
        Self {
            cert_chain: self.cert_chain.clone(),
            private_key: self.private_key.clone_key(),
        }
    }
}

impl fmt::Debug for KeyMaterial {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyMaterial")
            .field("cert_chain_len", &self.cert_chain.len())
            .field("private_key", &"<redacted>")
            .finish()
    }
}

/// Reads a store file from disk with a strict upper bound ([`MAX_STORE_FILE_BYTES`]).
fn read_bounded_file(path: &Path) -> Result<Vec<u8>, TlsError> {
    let meta = fs::metadata(path)?;
    if meta.len() > MAX_STORE_FILE_BYTES {
        return Err(TlsError::FileTooLarge {
            path: path.to_path_buf(),
            size: meta.len(),
            max_bytes: MAX_STORE_FILE_BYTES,
        });
    }
    Ok(fs::read(path)?)
}

fn is_legacy_jks(data: &[u8]) -> bool {
    data.len() >= 4 && data[..4] == LEGACY_JKS_MAGIC
}

fn looks_like_pem(data: &[u8]) -> bool {
    let trimmed = data
        .iter()
        .position(|&b| !b.is_ascii_whitespace())
        .map(|idx| &data[idx..])
        .unwrap_or(&[]);
    trimmed.starts_with(b"-----BEGIN ")
}

fn parse_private_key_der(raw: Vec<u8>) -> Result<PrivateKeyDer<'static>, TlsError> {
    let pkcs8 = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(raw.clone()));
    if rustls::crypto::aws_lc_rs::sign::any_supported_type(&pkcs8).is_ok() {
        return Ok(pkcs8);
    }
    PrivateKeyDer::try_from(raw).map_err(|e| TlsError::KeyStoreLoad {
        path: None,
        message: format!("unrecognized private key DER encoding: {e}"),
    })
}

/// Loads a private key and certificate chain from a PKCS#12 (`.jks` or `.p12`) or PEM file.
pub fn load_keystore_from_file(
    path: &Path,
    store_password: Option<&str>,
    key_password: Option<&str>,
) -> Result<KeyMaterial, TlsError> {
    let bytes = read_bounded_file(path)?;
    load_keystore_from_bytes(&bytes, store_password, key_password).map_err(|err| match err {
        TlsError::KeyStoreLoad { message, .. } => TlsError::KeyStoreLoad {
            path: Some(path.to_path_buf()),
            message,
        },
        other => other,
    })
}

/// Loads a private key and certificate chain from raw PKCS#12 or PEM bytes.
pub fn load_keystore_from_bytes(
    bytes: &[u8],
    store_password: Option<&str>,
    key_password: Option<&str>,
) -> Result<KeyMaterial, TlsError> {
    if bytes.is_empty() {
        return Err(TlsError::KeyStoreLoad {
            path: None,
            message: "keystore is empty".to_string(),
        });
    }
    if is_legacy_jks(bytes) {
        return Err(TlsError::KeyStoreLoad {
            path: None,
            message: "legacy JKS binary format (0xFEEDFEED) is unsupported; use PKCS#12 format (JDK 9+ default for .jks/.p12)".to_string(),
        });
    }
    if looks_like_pem(bytes) {
        return load_pem_keystore(bytes);
    }

    let primary_pass = store_password.unwrap_or("");
    let ks = match P12KeyStore::from_pkcs12(bytes, primary_pass, Pkcs12ImportPolicy::Strict) {
        Ok(ks) => ks,
        Err(first_err) => {
            if let Some(kp) = key_password.filter(|&kp| kp != primary_pass) {
                P12KeyStore::from_pkcs12(bytes, kp, Pkcs12ImportPolicy::Strict).map_err(|e| {
                    TlsError::KeyStoreLoad {
                        path: None,
                        message: format!(
                            "failed to parse PKCS#12 keystore: {e} (initial error: {first_err})"
                        ),
                    }
                })?
            } else {
                return Err(TlsError::KeyStoreLoad {
                    path: None,
                    message: format!("failed to parse PKCS#12 keystore: {first_err}"),
                });
            }
        }
    };

    let (_alias, chain) = ks
        .private_key_chain()
        .ok_or_else(|| TlsError::KeyStoreLoad {
            path: None,
            message: "PKCS#12 keystore does not contain a private key entry".to_string(),
        })?;

    let cert_chain: Vec<CertificateDer<'static>> = chain
        .certs()
        .iter()
        .map(|cert| CertificateDer::from(cert.as_der().to_vec()))
        .collect();
    if cert_chain.is_empty() {
        return Err(TlsError::KeyStoreLoad {
            path: None,
            message: "PKCS#12 private key entry has no associated certificate chain".to_string(),
        });
    }

    let private_key = parse_private_key_der(chain.key().as_der().to_vec())?;
    KeyMaterial::new(cert_chain, private_key)
}

fn load_pem_keystore(bytes: &[u8]) -> Result<KeyMaterial, TlsError> {
    let cert_chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| TlsError::KeyStoreLoad {
            path: None,
            message: format!("failed to parse PEM certificates: {e}"),
        })?;

    let private_key = match PrivateKeyDer::from_pem_slice(bytes) {
        Ok(key) => key,
        Err(PemError::NoItemsFound) => {
            return Err(TlsError::KeyStoreLoad {
                path: None,
                message: "PEM keystore does not contain a private key".to_string(),
            });
        }
        Err(e) => {
            return Err(TlsError::KeyStoreLoad {
                path: None,
                message: format!("failed to parse PEM private key: {e}"),
            });
        }
    };

    KeyMaterial::new(cert_chain, private_key)
}

/// Loads trusted X.509 certificates from a PKCS#12 (`.jks` or `.p12`) or PEM truststore file.
pub fn load_truststore_from_file(
    path: &Path,
    password: Option<&str>,
) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    let bytes = read_bounded_file(path)?;
    load_truststore_from_bytes(&bytes, password).map_err(|err| match err {
        TlsError::TrustStoreLoad { message, .. } => TlsError::TrustStoreLoad {
            path: Some(path.to_path_buf()),
            message,
        },
        other => other,
    })
}

/// Loads trusted X.509 certificates from raw PKCS#12 or PEM bytes.
pub fn load_truststore_from_bytes(
    bytes: &[u8],
    password: Option<&str>,
) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    if bytes.is_empty() {
        return Err(TlsError::TrustStoreLoad {
            path: None,
            message: "truststore is empty".to_string(),
        });
    }
    if is_legacy_jks(bytes) {
        return Err(TlsError::TrustStoreLoad {
            path: None,
            message: "legacy JKS binary format (0xFEEDFEED) is unsupported; use PKCS#12 format (JDK 9+ default for .jks/.p12)".to_string(),
        });
    }
    if looks_like_pem(bytes) {
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(bytes)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| TlsError::TrustStoreLoad {
                path: None,
                message: format!("failed to parse PEM truststore certificates: {e}"),
            })?;
        return Ok(certs);
    }

    let ks = P12KeyStore::from_pkcs12(bytes, password.unwrap_or(""), Pkcs12ImportPolicy::Strict)
        .map_err(|e| TlsError::TrustStoreLoad {
            path: None,
            message: format!("failed to parse PKCS#12 truststore: {e}"),
        })?;

    let certs: Vec<CertificateDer<'static>> = ks
        .entries()
        .filter_map(|(_alias, entry)| match entry {
            KeyStoreEntry::Certificate(cert) => Some(CertificateDer::from(cert.as_der().to_vec())),
            KeyStoreEntry::PrivateKeyChain(_) | KeyStoreEntry::Secret(_) => None,
        })
        .collect();

    Ok(certs)
}

/// Writes a private key and certificate chain into a modern PBES2/AES-256 PKCS#12 file.
pub fn write_pkcs12_keystore(
    path: &Path,
    alias: &str,
    material: &KeyMaterial,
    password: &str,
) -> Result<(), TlsError> {
    let bytes = encode_pkcs12_keystore(alias, material, password)?;
    fs::write(path, bytes)?;
    Ok(())
}

/// Encodes a private key and certificate chain as modern PBES2/AES-256 PKCS#12 bytes.
pub fn encode_pkcs12_keystore(
    alias: &str,
    material: &KeyMaterial,
    password: &str,
) -> Result<Vec<u8>, TlsError> {
    let p12_certs: Vec<P12Certificate> = material
        .cert_chain()
        .iter()
        .map(|c| {
            P12Certificate::from_der(c.as_ref()).map_err(|e| TlsError::KeyStoreLoad {
                path: None,
                message: format!("failed to encode certificate for PKCS#12: {e}"),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut local_key_id = [0u8; 20];
    SystemRandom::new()
        .fill(&mut local_key_id)
        .map_err(|_| TlsError::CertificateGeneration("failed to generate random key id".into()))?;

    let p12_key = P12PrivateKey::from_der(material.private_key.secret_der()).map_err(|e| {
        TlsError::KeyStoreLoad {
            path: None,
            message: format!("failed to encode private key for PKCS#12: {e}"),
        }
    })?;
    let chain = PrivateKeyChain::new(local_key_id.as_slice(), p12_key, p12_certs);
    let mut ks = P12KeyStore::new();
    ks.add_entry(alias, KeyStoreEntry::PrivateKeyChain(chain));
    ks.writer(password)
        .encryption_algorithm(EncryptionAlgorithm::PbeWithHmacSha256AndAes256)
        .mac_algorithm(MacAlgorithm::HmacSha256)
        .write()
        .map_err(|e| TlsError::KeyStoreLoad {
            path: None,
            message: format!("failed to write PKCS#12 keystore: {e}"),
        })
}

/// Writes one or more trusted certificates into a modern PBES2/AES-256 PKCS#12 truststore file.
pub fn write_pkcs12_truststore(
    path: &Path,
    certs: &[(&str, CertificateDer<'_>)],
    password: &str,
) -> Result<(), TlsError> {
    let bytes = encode_pkcs12_truststore(certs, password)?;
    fs::write(path, bytes)?;
    Ok(())
}

/// Encodes one or more trusted certificates as modern PBES2/AES-256 PKCS#12 truststore bytes.
pub fn encode_pkcs12_truststore(
    certs: &[(&str, CertificateDer<'_>)],
    password: &str,
) -> Result<Vec<u8>, TlsError> {
    let mut ks = P12KeyStore::new();
    for (alias, cert) in certs {
        let parsed =
            P12Certificate::from_der(cert.as_ref()).map_err(|e| TlsError::TrustStoreLoad {
                path: None,
                message: format!(
                    "failed to encode certificate '{alias}' for PKCS#12 truststore: {e}"
                ),
            })?;
        ks.add_entry(alias, KeyStoreEntry::Certificate(parsed));
    }
    ks.writer(password)
        .encryption_algorithm(EncryptionAlgorithm::PbeWithHmacSha256AndAes256)
        .mac_algorithm(MacAlgorithm::HmacSha256)
        .write()
        .map_err(|e| TlsError::TrustStoreLoad {
            path: None,
            message: format!("failed to write PKCS#12 truststore: {e}"),
        })
}

// ---------------------------------------------------------------------------
// Protocol & Cipher Suite Filtering
// ---------------------------------------------------------------------------

/// Default Celeborn cipher suites in Mozilla modern preference order,
/// matching `SSLFactory.java`'s `baseCiphers` supported by `aws-lc-rs`.
pub fn default_celeborn_cipher_suites() -> Vec<SupportedCipherSuite> {
    vec![
        // TLS 1.3 suites (Mozilla modern order matching SSLFactory.java)
        cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
        cipher_suite::TLS13_AES_128_GCM_SHA256,
        cipher_suite::TLS13_AES_256_GCM_SHA384,
        // TLS 1.2 suites (intermediate compatibility matching SSLFactory.java)
        cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
        cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
        cipher_suite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
        cipher_suite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
        cipher_suite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
        cipher_suite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
    ]
}

/// Maps an IANA/JSSE or rustls cipher suite name to the matching `aws-lc-rs` [`SupportedCipherSuite`].
pub fn parse_cipher_suite_name(name: &str) -> Option<SupportedCipherSuite> {
    match name.trim().to_ascii_uppercase().as_str() {
        "TLS_AES_256_GCM_SHA384" | "TLS13_AES_256_GCM_SHA384" => {
            Some(cipher_suite::TLS13_AES_256_GCM_SHA384)
        }
        "TLS_AES_128_GCM_SHA256" | "TLS13_AES_128_GCM_SHA256" => {
            Some(cipher_suite::TLS13_AES_128_GCM_SHA256)
        }
        "TLS_CHACHA20_POLY1305_SHA256" | "TLS13_CHACHA20_POLY1305_SHA256" => {
            Some(cipher_suite::TLS13_CHACHA20_POLY1305_SHA256)
        }
        "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384" => {
            Some(cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384)
        }
        "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256" => {
            Some(cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256)
        }
        "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256" => {
            Some(cipher_suite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256)
        }
        "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384" => {
            Some(cipher_suite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384)
        }
        "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256" => {
            Some(cipher_suite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256)
        }
        "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256" => {
            Some(cipher_suite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256)
        }
        _ => None,
    }
}

/// Resolves the requested TLS protocol string into supported `rustls` protocol versions.
///
/// Accepts `"TLSv1.3"`, `"TLSv1.2"`, `"TLS"` (both 1.3 and 1.2), or comma-separated lists
/// such as `"TLSv1.3,TLSv1.2"`. Rejects deprecated/insecure protocols (`SSLv3`, `TLSv1.0`,
/// `TLSv1.1`) and unknown values.
pub fn resolve_protocol_versions(
    requested_protocol: Option<&str>,
) -> Result<Vec<&'static SupportedProtocolVersion>, TlsError> {
    let raw = match requested_protocol {
        None => return Ok(vec![&rustls::version::TLS13, &rustls::version::TLS12]),
        Some(s) => s.trim(),
    };
    if raw.is_empty() {
        return Ok(vec![&rustls::version::TLS13, &rustls::version::TLS12]);
    }

    let mut versions: Vec<&'static SupportedProtocolVersion> = Vec::new();
    for token in raw.split(',').map(str::trim).filter(|t| !t.is_empty()) {
        match token.to_ascii_uppercase().as_str() {
            "TLS" | "SSL" | "DEFAULT" => {
                push_unique_version(&mut versions, &rustls::version::TLS13);
                push_unique_version(&mut versions, &rustls::version::TLS12);
            }
            "TLSV1.3" | "TLS1.3" | "TLS_1_3" => {
                push_unique_version(&mut versions, &rustls::version::TLS13);
            }
            "TLSV1.2" | "TLS1.2" | "TLS_1_2" => {
                push_unique_version(&mut versions, &rustls::version::TLS12);
            }
            other => {
                return Err(TlsError::UnsupportedProtocol(format!(
                    "'{other}' (only TLSv1.2 and TLSv1.3 are supported)"
                )));
            }
        }
    }

    if versions.is_empty() {
        return Ok(vec![&rustls::version::TLS13, &rustls::version::TLS12]);
    }
    Ok(versions)
}

fn push_unique_version(
    list: &mut Vec<&'static SupportedProtocolVersion>,
    version: &'static SupportedProtocolVersion,
) {
    if !list.iter().any(|v| v.version == version.version) {
        list.push(version);
    }
}

/// Resolves requested cipher suite names into `aws-lc-rs` [`SupportedCipherSuite`]s.
///
/// Mirrors `SSLFactory.enabledCipherSuites`: filters the requested list to supported suites
/// preserving order, falling back to [`default_celeborn_cipher_suites`] if no requested suites
/// are configured or supported.
pub fn resolve_cipher_suites(requested_ciphers: Option<&[String]>) -> Vec<SupportedCipherSuite> {
    let Some(requested) = requested_ciphers else {
        return default_celeborn_cipher_suites();
    };
    if requested.is_empty() {
        return default_celeborn_cipher_suites();
    }

    let mut enabled: Vec<SupportedCipherSuite> = Vec::new();
    for name in requested {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            continue;
        }
        match parse_cipher_suite_name(trimmed) {
            Some(suite) => {
                if !enabled.iter().any(|s| s.suite() == suite.suite()) {
                    enabled.push(suite);
                }
            }
            None => {
                warn!(cipher = %trimmed, "Ignoring unsupported TLS cipher suite");
            }
        }
    }

    if enabled.is_empty() {
        warn!("No requested TLS cipher suites are supported by aws-lc-rs; falling back to Celeborn defaults");
        default_celeborn_cipher_suites()
    } else {
        enabled
    }
}

fn build_crypto_provider(
    protocols: &[&'static SupportedProtocolVersion],
    ciphers: &[SupportedCipherSuite],
) -> Result<Arc<CryptoProvider>, TlsError> {
    let allow_tls13 = protocols
        .iter()
        .any(|p| p.version == rustls::ProtocolVersion::TLSv1_3);
    let allow_tls12 = protocols
        .iter()
        .any(|p| p.version == rustls::ProtocolVersion::TLSv1_2);

    let has_compatible = ciphers.iter().any(|suite| match suite {
        SupportedCipherSuite::Tls13(_) => allow_tls13,
        SupportedCipherSuite::Tls12(_) => allow_tls12,
    });

    if !has_compatible {
        let proto_names: Vec<String> = protocols
            .iter()
            .map(|p| format!("{:?}", p.version))
            .collect();
        return Err(TlsError::NoCompatibleCiphers(proto_names.join(", ")));
    }

    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider.cipher_suites = ciphers.to_vec();
    Ok(Arc::new(provider))
}

// ---------------------------------------------------------------------------
// Trust Store Snapshot & Hot-Reloading Trust Manager
// ---------------------------------------------------------------------------

/// Immutable snapshot of loaded trusted certificates and pre-built `webpki` structures.
#[derive(Clone)]
pub struct TrustStoreSnapshot {
    roots: Arc<RootCertStore>,
    exact_certs: Vec<CertificateDer<'static>>,
    subjects: Vec<DistinguishedName>,
    client_verifier: Option<Arc<dyn ClientCertVerifier>>,
}

impl fmt::Debug for TrustStoreSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TrustStoreSnapshot")
            .field("root_anchors", &self.roots.len())
            .field("exact_certs", &self.exact_certs.len())
            .finish()
    }
}

impl TrustStoreSnapshot {
    /// Builds a `TrustStoreSnapshot` from DER-encoded trusted certificates.
    pub fn from_certs(
        certs: Vec<CertificateDer<'static>>,
        provider: Arc<CryptoProvider>,
    ) -> Result<Self, TlsError> {
        let mut roots = RootCertStore::empty();
        let (added, ignored) = roots.add_parsable_certificates(certs.iter().cloned());
        if ignored > 0 {
            warn!(
                added,
                ignored, "Some truststore certificates could not be parsed as WebPKI trust anchors"
            );
        }
        let subjects = roots.subjects();
        let roots = Arc::new(roots);
        let client_verifier = if !roots.is_empty() {
            match WebPkiClientVerifier::builder_with_provider(roots.clone(), provider)
                .allow_unauthenticated()
                .build()
            {
                Ok(v) => Some(v),
                Err(e) => {
                    warn!(error = %e, "Failed to build WebPkiClientVerifier from truststore roots");
                    None
                }
            }
        } else {
            None
        };

        Ok(Self {
            roots,
            exact_certs: certs,
            subjects,
            client_verifier,
        })
    }

    /// Returns the number of trusted certificates in this snapshot.
    #[inline]
    pub fn len(&self) -> usize {
        self.exact_certs.len()
    }

    /// Returns true if no trusted certificates are loaded.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.exact_certs.is_empty()
    }

    /// Returns the DER-encoded distinguished names of accepted issuers.
    #[inline]
    pub fn accepted_issuers(&self) -> &[DistinguishedName] {
        &self.subjects
    }

    fn contains_exact(&self, cert: &CertificateDer<'_>) -> bool {
        self.exact_certs
            .iter()
            .any(|trusted| trusted.as_ref() == cert.as_ref())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileFingerprint {
    modified: Option<SystemTime>,
    len: u64,
}

impl FileFingerprint {
    fn from_path(path: &Path) -> io::Result<Self> {
        let meta = fs::metadata(path)?;
        Ok(Self {
            modified: meta.modified().ok(),
            len: meta.len(),
        })
    }
}

struct ReloadingState {
    canonical_path: PathBuf,
    last_loaded: Option<FileFingerprint>,
    snapshot: Arc<TrustStoreSnapshot>,
}

struct ReloadingTrustManagerInner {
    file: PathBuf,
    password: Option<String>,
    reload_interval: Duration,
    provider: Arc<CryptoProvider>,
    state: RwLock<ReloadingState>,
    reload_count: AtomicU64,
    needs_reload_check_counts: AtomicU64,
    stop_signal: Arc<(Mutex<bool>, Condvar)>,
    stopped: AtomicBool,
    reloader_thread: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for ReloadingTrustManagerInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReloadingTrustManager")
            .field("file", &self.file)
            .field(
                "password",
                &self.password.as_ref().map(|_| "*********(redacted)"),
            )
            .field("reload_interval", &self.reload_interval)
            .field("reload_count", &self.reload_count.load(Ordering::Relaxed))
            .field(
                "needs_reload_check_counts",
                &self.needs_reload_check_counts.load(Ordering::Relaxed),
            )
            .finish()
    }
}

/// Hot-reloading X.509 truststore manager, mirroring `ReloadingX509TrustManager.java`.
///
/// Periodically monitors the configured truststore file (resolving symbolic links via
/// canonical path) and atomically swaps in updated trust anchors when the target path,
/// modification timestamp, or file length changes. If reloading fails (e.g., partial write
/// or corrupt file), the previously loaded truststore remains active.
#[derive(Debug)]
pub struct ReloadingTrustManager {
    inner: Arc<ReloadingTrustManagerInner>,
}

impl ReloadingTrustManager {
    /// Creates a new `ReloadingTrustManager` and performs the initial synchronous load.
    pub fn new(
        file: PathBuf,
        password: Option<String>,
        reload_interval: Duration,
        provider: Arc<CryptoProvider>,
    ) -> Result<Self, TlsError> {
        let (canonical_path, fingerprint, snapshot) =
            Self::load_snapshot(&file, password.as_deref(), provider.clone())?;

        Ok(Self {
            inner: Arc::new(ReloadingTrustManagerInner {
                file,
                password,
                reload_interval,
                provider,
                state: RwLock::new(ReloadingState {
                    canonical_path,
                    last_loaded: Some(fingerprint),
                    snapshot: Arc::new(snapshot),
                }),
                reload_count: AtomicU64::new(0),
                needs_reload_check_counts: AtomicU64::new(0),
                stop_signal: Arc::new((Mutex::new(false), Condvar::new())),
                stopped: AtomicBool::new(false),
                reloader_thread: Mutex::new(None),
            }),
        })
    }

    /// Starts the background truststore reloader thread (idempotent).
    ///
    /// Mirrors `ReloadingX509TrustManager.init()`.
    pub fn start(&self) -> Result<(), TlsError> {
        let mut handle_guard = self
            .inner
            .reloader_thread
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if handle_guard.is_some() || self.inner.stopped.load(Ordering::Acquire) {
            return Ok(());
        }

        let inner = Arc::clone(&self.inner);
        let handle = thread::Builder::new()
            .name("truststore-reloader".to_string())
            .spawn(move || {
                let (lock, cvar) = &*inner.stop_signal;
                let interval = inner.reload_interval.max(Duration::from_millis(1));
                loop {
                    let mut stop = lock.lock().unwrap_or_else(|e| e.into_inner());
                    if *stop {
                        break;
                    }
                    let (guard, _timeout) = cvar
                        .wait_timeout(stop, interval)
                        .unwrap_or_else(|e| e.into_inner());
                    stop = guard;
                    if *stop {
                        break;
                    }
                    drop(stop);

                    if let Err(err) = Self::check_and_reload_inner(&inner) {
                        warn!(
                            path = %inner.file.display(),
                            error = %err,
                            "Could not load truststore (keeping existing truststore)"
                        );
                    }
                    inner
                        .needs_reload_check_counts
                        .fetch_add(1, Ordering::Relaxed);
                }
            })
            .map_err(TlsError::Io)?;

        *handle_guard = Some(handle);
        Ok(())
    }

    /// Stops the background truststore reloader thread and waits for it to exit (idempotent).
    ///
    /// Mirrors `ReloadingX509TrustManager.destroy()`.
    pub fn destroy(&self) {
        self.inner.stopped.store(true, Ordering::Release);
        {
            let (lock, cvar) = &*self.inner.stop_signal;
            let mut stop = lock.lock().unwrap_or_else(|e| e.into_inner());
            *stop = true;
            cvar.notify_all();
        }
        let handle = {
            let mut guard = self
                .inner
                .reloader_thread
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard.take()
        };
        if let Some(handle) = handle {
            if handle.thread().id() != thread::current().id() {
                let _ = handle.join();
            }
        }
    }

    /// Returns the configured reload check interval.
    #[inline]
    pub fn reload_interval(&self) -> Duration {
        self.inner.reload_interval
    }

    /// Returns the number of successful truststore reloads since construction.
    #[inline]
    pub fn reload_count(&self) -> u64 {
        self.inner.reload_count.load(Ordering::Relaxed)
    }

    /// Returns the number of periodic reload checks performed by the background thread.
    #[inline]
    pub fn needs_reload_check_counts(&self) -> u64 {
        self.inner.needs_reload_check_counts.load(Ordering::Relaxed)
    }

    /// Returns the currently active immutable [`TrustStoreSnapshot`].
    #[inline]
    pub fn snapshot(&self) -> Arc<TrustStoreSnapshot> {
        let guard = self.inner.state.read().unwrap_or_else(|e| e.into_inner());
        Arc::clone(&guard.snapshot)
    }

    /// Returns the currently accepted issuer distinguished names.
    pub fn accepted_issuers(&self) -> Vec<DistinguishedName> {
        self.snapshot().accepted_issuers().to_vec()
    }

    /// Returns true if the truststore file (or its canonical symlink target) has changed on disk.
    pub fn needs_reload(&self) -> io::Result<bool> {
        Self::needs_reload_inner(&self.inner)
    }

    /// Checks if the truststore changed and reloads it if necessary.
    ///
    /// Returns `Ok(true)` if reloaded, `Ok(false)` if unchanged, or `Err` if loading failed
    /// (in which case the existing snapshot remains active).
    pub fn check_and_reload(&self) -> Result<bool, TlsError> {
        Self::check_and_reload_inner(&self.inner)
    }

    fn needs_reload_inner(inner: &ReloadingTrustManagerInner) -> io::Result<bool> {
        if !inner.file.exists() {
            let mut guard = inner.state.write().unwrap_or_else(|e| e.into_inner());
            guard.last_loaded = None;
            return Ok(true);
        }

        let latest_canonical = fs::canonicalize(&inner.file)?;
        if !latest_canonical.exists() {
            let mut guard = inner.state.write().unwrap_or_else(|e| e.into_inner());
            guard.last_loaded = None;
            return Ok(true);
        }

        let latest_fp = FileFingerprint::from_path(&latest_canonical)?;
        let guard = inner.state.read().unwrap_or_else(|e| e.into_inner());
        let unchanged =
            guard.canonical_path == latest_canonical && guard.last_loaded == Some(latest_fp);
        Ok(!unchanged)
    }

    fn check_and_reload_inner(inner: &ReloadingTrustManagerInner) -> Result<bool, TlsError> {
        let should_reload = match Self::needs_reload_inner(inner) {
            Ok(flag) => flag,
            Err(err) => {
                warn!(
                    path = %inner.file.display(),
                    error = %err,
                    "Could not check whether truststore needs reloading"
                );
                return Err(TlsError::Io(err));
            }
        };

        if !should_reload {
            return Ok(false);
        }

        let (canonical_path, fingerprint, snapshot) = Self::load_snapshot(
            &inner.file,
            inner.password.as_deref(),
            inner.provider.clone(),
        )?;

        {
            let mut guard = inner.state.write().unwrap_or_else(|e| e.into_inner());
            guard.canonical_path = canonical_path;
            guard.last_loaded = Some(fingerprint);
            guard.snapshot = Arc::new(snapshot);
        }
        inner.reload_count.fetch_add(1, Ordering::Relaxed);
        debug!(path = %inner.file.display(), "Reloaded TLS truststore");
        Ok(true)
    }

    fn load_snapshot(
        file: &Path,
        password: Option<&str>,
        provider: Arc<CryptoProvider>,
    ) -> Result<(PathBuf, FileFingerprint, TrustStoreSnapshot), TlsError> {
        let canonical = fs::canonicalize(file)?;
        let fingerprint = FileFingerprint::from_path(&canonical)?;
        let certs = load_truststore_from_file(&canonical, password)?;
        debug!(
            path = %file.display(),
            cert_count = certs.len(),
            "Loaded truststore"
        );
        let snapshot = TrustStoreSnapshot::from_certs(certs, provider)?;
        Ok((canonical, fingerprint, snapshot))
    }
}

impl Drop for ReloadingTrustManager {
    fn drop(&mut self) {
        self.destroy();
    }
}

// ---------------------------------------------------------------------------
// Custom rustls Certificate Verifiers (Server & Client)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum TrustSource {
    Credulous,
    Static(Arc<TrustStoreSnapshot>),
    Reloading(Arc<ReloadingTrustManager>),
}

impl TrustSource {
    fn snapshot(&self) -> Option<Arc<TrustStoreSnapshot>> {
        match self {
            TrustSource::Credulous => None,
            TrustSource::Static(snap) => Some(Arc::clone(snap)),
            TrustSource::Reloading(mgr) => Some(mgr.snapshot()),
        }
    }
}

fn check_cert_time_validity(
    cert_der: &CertificateDer<'_>,
    now: UnixTime,
) -> Result<(), rustls::Error> {
    let (_, cert) = x509_parser::parse_x509_certificate(cert_der.as_ref())
        .map_err(|_| rustls::Error::InvalidCertificate(CertificateError::BadEncoding))?;
    let secs = i64::try_from(now.as_secs())
        .map_err(|_| rustls::Error::InvalidCertificate(CertificateError::Expired))?;
    let check_time = ASN1Time::from_timestamp(secs)
        .map_err(|_| rustls::Error::InvalidCertificate(CertificateError::Expired))?;
    if !cert.validity().is_valid_at(check_time) {
        if check_time < cert.validity().not_before {
            return Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidYet,
            ));
        }
        return Err(rustls::Error::InvalidCertificate(CertificateError::Expired));
    }
    Ok(())
}

/// Custom `ServerCertVerifier` matching Celeborn's JSSE truststore behavior.
///
/// Supports:
/// - Credulous mode when no truststore is configured (accepting self-signed / auto-SSL certs)
/// - Exact-certificate matching against trusted certs in the truststore (common with `keytool`)
/// - Full CA chain validation via `webpki` against the truststore (including hot-reloaded roots)
/// - Optional hostname/SAN verification (`verify_hostname`, default `false` to match JVM Celeborn)
#[derive(Debug)]
struct CelebornServerCertVerifier {
    trust: TrustSource,
    supported_algs: WebPkiSupportedAlgorithms,
    verify_hostname: bool,
}

impl ServerCertVerifier for CelebornServerCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let Some(snapshot) = self.trust.snapshot() else {
            // Credulous mode: ensure the peer certificate is at least syntactically valid DER.
            let _ = ParsedCertificate::try_from(end_entity)?;
            return Ok(ServerCertVerified::assertion());
        };

        if snapshot.is_empty() {
            return Err(rustls::Error::InvalidCertificate(
                CertificateError::UnknownIssuer,
            ));
        }

        // Fast path: exact trusted certificate present directly in the truststore
        // (handles self-signed server certs imported via `keytool -importcert`).
        if snapshot.contains_exact(end_entity) {
            check_cert_time_validity(end_entity, now)?;
            if self.verify_hostname {
                let parsed = ParsedCertificate::try_from(end_entity)?;
                rustls::client::verify_server_name(&parsed, server_name)?;
            }
            return Ok(ServerCertVerified::assertion());
        }

        // Standard PKIX path validation against truststore roots.
        let parsed = ParsedCertificate::try_from(end_entity)?;
        verify_server_cert_signed_by_trust_anchor(
            &parsed,
            &snapshot.roots,
            intermediates,
            now,
            self.supported_algs.all,
        )?;
        if self.verify_hostname {
            rustls::client::verify_server_name(&parsed, server_name)?;
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.supported_algs)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.supported_algs)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.supported_algs.supported_schemes()
    }
}

/// Custom `ClientCertVerifier` matching Celeborn's `engine.setWantClientAuth(true)`.
///
/// By default (`require_client_auth = false`), clients without certificates are accepted
/// while clients presenting certificates are verified against the active (possibly hot-reloaded)
/// truststore.
#[derive(Debug)]
struct CelebornClientCertVerifier {
    trust: TrustSource,
    supported_algs: WebPkiSupportedAlgorithms,
    require_client_auth: bool,
}

impl ClientCertVerifier for CelebornClientCertVerifier {
    fn offer_client_auth(&self) -> bool {
        true
    }

    fn client_auth_mandatory(&self) -> bool {
        self.require_client_auth
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        // Empty slice allows clients with any certificate to present it while keeping
        // hot-reloaded truststores synchronized without rebuilding ServerConfig.
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        let Some(snapshot) = self.trust.snapshot() else {
            let _ = ParsedCertificate::try_from(end_entity)?;
            return Ok(ClientCertVerified::assertion());
        };

        if snapshot.is_empty() {
            return Err(rustls::Error::InvalidCertificate(
                CertificateError::UnknownIssuer,
            ));
        }

        if snapshot.contains_exact(end_entity) {
            check_cert_time_validity(end_entity, now)?;
            return Ok(ClientCertVerified::assertion());
        }

        match &snapshot.client_verifier {
            Some(verifier) => verifier.verify_client_cert(end_entity, intermediates, now),
            None => Err(rustls::Error::InvalidCertificate(
                CertificateError::UnknownIssuer,
            )),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.supported_algs)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.supported_algs)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.supported_algs.supported_schemes()
    }
}

// ---------------------------------------------------------------------------
// Self-Signed & CA Certificate Generation (Pure Rust with aws-lc-rs)
// ---------------------------------------------------------------------------

/// Configuration for generating a self-signed X.509 v3 certificate (dev / auto-SSL).
///
/// Mirrors `SSLUtils.SelfSignedCertificateConfig`.
#[derive(Debug, Clone)]
pub struct SelfSignedCertificateConfig {
    pub common_name: String,
    pub san_dns_names: Vec<String>,
    pub san_ip_addrs: Vec<IpAddr>,
    pub validity_days: u32,
    pub is_ca: bool,
}

impl Default for SelfSignedCertificateConfig {
    fn default() -> Self {
        Self {
            common_name: "localhost".to_string(),
            san_dns_names: vec!["localhost".to_string()],
            san_ip_addrs: vec![
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                IpAddr::V6(Ipv6Addr::LOCALHOST),
            ],
            validity_days: DEFAULT_SELF_SIGNED_VALIDITY_DAYS,
            is_ca: false,
        }
    }
}

/// Generates a self-signed ECDSA P-256 X.509 v3 certificate and PKCS#8 private key in memory.
pub fn generate_self_signed_certificate(
    config: &SelfSignedCertificateConfig,
) -> Result<KeyMaterial, TlsError> {
    let rng = SystemRandom::new();
    let pkcs8_doc = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
        .map_err(|_| TlsError::CertificateGeneration("ECDSA P-256 key generation failed".into()))?;
    let key_pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8_doc.as_ref())
        .map_err(|e| {
            TlsError::CertificateGeneration(format!("failed to parse generated key: {e}"))
        })?;

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| TlsError::CertificateGeneration(format!("system clock error: {e}")))?
        .as_secs();
    let not_before = now_secs.saturating_sub(300);
    let not_after = now_secs.saturating_add(u64::from(config.validity_days.max(1)) * 86_400);

    let cert_der = build_x509_v3_certificate(
        &config.common_name,
        &config.common_name,
        key_pair.public_key().as_ref(),
        &key_pair,
        &rng,
        not_before,
        not_after,
        config.is_ca,
        &config.san_dns_names,
        &config.san_ip_addrs,
    )?;

    KeyMaterial::new(
        vec![CertificateDer::from(cert_der)],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pkcs8_doc.as_ref().to_vec())),
    )
}

/// Generates a self-signed certificate and writes it as a modern PBES2/AES-256 PKCS#12 file.
///
/// Mirrors `SSLUtils.generateSelfSignedCertificate`.
pub fn generate_self_signed_pkcs12_file(
    keystore_path: &Path,
    alias: &str,
    password: &str,
    config: &SelfSignedCertificateConfig,
) -> Result<KeyMaterial, TlsError> {
    let material = generate_self_signed_certificate(config)?;
    write_pkcs12_keystore(keystore_path, alias, &material, password)?;
    Ok(material)
}

/// Generates a CA-signed ECDSA P-256 leaf certificate using an existing ECDSA P-256 CA `KeyMaterial`.
pub fn generate_ca_signed_certificate(
    ca_common_name: &str,
    ca_material: &KeyMaterial,
    leaf_config: &SelfSignedCertificateConfig,
    not_before_unix: u64,
    not_after_unix: u64,
) -> Result<KeyMaterial, TlsError> {
    let rng = SystemRandom::new();
    let ca_key_pair = EcdsaKeyPair::from_pkcs8(
        &ECDSA_P256_SHA256_ASN1_SIGNING,
        ca_material.private_key.secret_der(),
    )
    .map_err(|e| {
        TlsError::CertificateGeneration(format!("CA key is not an ECDSA P-256 PKCS#8 key: {e}"))
    })?;

    let leaf_pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
        .map_err(|_| TlsError::CertificateGeneration("leaf key generation failed".into()))?;
    let leaf_key_pair =
        EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, leaf_pkcs8.as_ref()).map_err(
            |e| TlsError::CertificateGeneration(format!("failed to parse leaf key: {e}")),
        )?;

    let leaf_cert_der = build_x509_v3_certificate(
        ca_common_name,
        &leaf_config.common_name,
        leaf_key_pair.public_key().as_ref(),
        &ca_key_pair,
        &rng,
        not_before_unix,
        not_after_unix,
        leaf_config.is_ca,
        &leaf_config.san_dns_names,
        &leaf_config.san_ip_addrs,
    )?;

    let mut chain = vec![CertificateDer::from(leaf_cert_der)];
    chain.extend(ca_material.cert_chain().iter().cloned());

    KeyMaterial::new(
        chain,
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_pkcs8.as_ref().to_vec())),
    )
}

// --- Minimal RFC 5280 ASN.1 DER encoder helpers for ECDSA P-256 X.509 v3 ---

const OID_ECDSA_WITH_SHA256: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02];
const OID_EC_PUBLIC_KEY: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
const OID_PRIME256V1: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07];
const OID_COMMON_NAME: &[u8] = &[0x55, 0x04, 0x03];
const OID_KEY_USAGE: &[u8] = &[0x55, 0x1d, 0x0f];
const OID_SUBJECT_ALT_NAME: &[u8] = &[0x55, 0x1d, 0x11];
const OID_BASIC_CONSTRAINTS: &[u8] = &[0x55, 0x1d, 0x13];
const OID_EXT_KEY_USAGE: &[u8] = &[0x55, 0x1d, 0x25];
const OID_SERVER_AUTH: &[u8] = &[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01];
const OID_CLIENT_AUTH: &[u8] = &[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x02];

#[allow(clippy::too_many_arguments)]
fn build_x509_v3_certificate(
    issuer_cn: &str,
    subject_cn: &str,
    subject_public_key_uncompressed: &[u8],
    signing_key: &EcdsaKeyPair,
    rng: &SystemRandom,
    not_before_unix: u64,
    not_after_unix: u64,
    is_ca: bool,
    san_dns_names: &[String],
    san_ip_addrs: &[IpAddr],
) -> Result<Vec<u8>, TlsError> {
    let mut serial = [0u8; 16];
    rng.fill(&mut serial)
        .map_err(|_| TlsError::CertificateGeneration("failed to generate serial number".into()))?;
    serial[0] &= 0x7F;
    if serial.iter().all(|&b| b == 0) {
        serial[15] = 1;
    }

    let sig_alg_id = der_sequence(&der_oid(OID_ECDSA_WITH_SHA256));
    let issuer_name = der_cn_name(issuer_cn);
    let subject_name = der_cn_name(subject_cn);

    let mut validity_content = Vec::new();
    validity_content.extend_from_slice(&der_x509_time(not_before_unix));
    validity_content.extend_from_slice(&der_x509_time(not_after_unix));
    let validity = der_sequence(&validity_content);

    let mut spki_alg_content = Vec::new();
    spki_alg_content.extend_from_slice(&der_oid(OID_EC_PUBLIC_KEY));
    spki_alg_content.extend_from_slice(&der_oid(OID_PRIME256V1));
    let mut spki_content = Vec::new();
    spki_content.extend_from_slice(&der_sequence(&spki_alg_content));
    spki_content.extend_from_slice(&der_bit_string(0, subject_public_key_uncompressed));
    let spki = der_sequence(&spki_content);

    // Build X.509 v3 extensions.
    let mut exts_content = Vec::new();

    // BasicConstraints (critical = true)
    let bc_value = if is_ca {
        der_sequence(&[0x01, 0x01, 0xFF]) // BOOLEAN TRUE
    } else {
        der_sequence(&[])
    };
    exts_content.extend_from_slice(&der_extension(OID_BASIC_CONSTRAINTS, true, &bc_value));

    // KeyUsage (critical = true)
    let ku_value = if is_ca {
        // digitalSignature (bit 0) | keyCertSign (bit 5) | cRLSign (bit 6) = 0b1000_0110 = 0x86, 1 unused bit
        der_bit_string(1, &[0x86])
    } else {
        // digitalSignature (bit 0) = 0b1000_0000 = 0x80, 7 unused bits
        der_bit_string(7, &[0x80])
    };
    exts_content.extend_from_slice(&der_extension(OID_KEY_USAGE, true, &ku_value));

    // ExtendedKeyUsage (serverAuth + clientAuth)
    if !is_ca {
        let mut eku_items = Vec::new();
        eku_items.extend_from_slice(&der_oid(OID_SERVER_AUTH));
        eku_items.extend_from_slice(&der_oid(OID_CLIENT_AUTH));
        exts_content.extend_from_slice(&der_extension(
            OID_EXT_KEY_USAGE,
            false,
            &der_sequence(&eku_items),
        ));
    }

    // SubjectAlternativeName
    if !san_dns_names.is_empty() || !san_ip_addrs.is_empty() {
        let mut san_items = Vec::new();
        for dns in san_dns_names {
            san_items.extend_from_slice(&der_tlv(0x82, dns.as_bytes()));
        }
        for ip in san_ip_addrs {
            match ip {
                IpAddr::V4(v4) => san_items.extend_from_slice(&der_tlv(0x87, &v4.octets())),
                IpAddr::V6(v6) => san_items.extend_from_slice(&der_tlv(0x87, &v6.octets())),
            }
        }
        exts_content.extend_from_slice(&der_extension(
            OID_SUBJECT_ALT_NAME,
            false,
            &der_sequence(&san_items),
        ));
    }

    let extensions = der_tlv(0xA3, &der_sequence(&exts_content));

    // TBSCertificate
    let mut tbs_content = Vec::new();
    // version [0] EXPLICIT INTEGER (2 = v3)
    tbs_content.extend_from_slice(&der_tlv(0xA0, &der_integer(&[0x02])));
    tbs_content.extend_from_slice(&der_integer(&serial));
    tbs_content.extend_from_slice(&sig_alg_id);
    tbs_content.extend_from_slice(&issuer_name);
    tbs_content.extend_from_slice(&validity);
    tbs_content.extend_from_slice(&subject_name);
    tbs_content.extend_from_slice(&spki);
    tbs_content.extend_from_slice(&extensions);
    let tbs_der = der_sequence(&tbs_content);

    let signature = signing_key
        .sign(rng, &tbs_der)
        .map_err(|_| TlsError::CertificateGeneration("ECDSA signing failed".into()))?;

    let mut cert_content = Vec::new();
    cert_content.extend_from_slice(&tbs_der);
    cert_content.extend_from_slice(&sig_alg_id);
    cert_content.extend_from_slice(&der_bit_string(0, signature.as_ref()));
    Ok(der_sequence(&cert_content))
}

fn der_tlv(tag: u8, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 5 + value.len());
    out.push(tag);
    let len = value.len();
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xFF {
        out.push(0x81);
        out.push(len as u8);
    } else if len <= 0xFFFF {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push(len as u8);
    } else {
        out.push(0x83);
        out.push((len >> 16) as u8);
        out.push((len >> 8) as u8);
        out.push(len as u8);
    }
    out.extend_from_slice(value);
    out
}

fn der_sequence(content: &[u8]) -> Vec<u8> {
    der_tlv(0x30, content)
}

fn der_set(content: &[u8]) -> Vec<u8> {
    der_tlv(0x31, content)
}

fn der_oid(encoded_oid: &[u8]) -> Vec<u8> {
    der_tlv(0x06, encoded_oid)
}

fn der_integer(unsigned_big_endian: &[u8]) -> Vec<u8> {
    let first_non_zero = unsigned_big_endian
        .iter()
        .position(|&b| b != 0)
        .unwrap_or(unsigned_big_endian.len().saturating_sub(1));
    let trimmed = &unsigned_big_endian[first_non_zero..];
    if trimmed.is_empty() {
        return der_tlv(0x02, &[0x00]);
    }
    if trimmed[0] & 0x80 != 0 {
        let mut buf = Vec::with_capacity(trimmed.len() + 1);
        buf.push(0x00);
        buf.extend_from_slice(trimmed);
        der_tlv(0x02, &buf)
    } else {
        der_tlv(0x02, trimmed)
    }
}

fn der_bit_string(unused_bits: u8, data: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + data.len());
    buf.push(unused_bits);
    buf.extend_from_slice(data);
    der_tlv(0x03, &buf)
}

fn der_cn_name(cn: &str) -> Vec<u8> {
    let mut atv = Vec::new();
    atv.extend_from_slice(&der_oid(OID_COMMON_NAME));
    atv.extend_from_slice(&der_tlv(0x0C, cn.as_bytes())); // UTF8String
    der_sequence(&der_set(&der_sequence(&atv)))
}

fn der_extension(oid: &[u8], critical: bool, value_der: &[u8]) -> Vec<u8> {
    let mut ext = Vec::new();
    ext.extend_from_slice(&der_oid(oid));
    if critical {
        ext.extend_from_slice(&[0x01, 0x01, 0xFF]); // BOOLEAN TRUE
    }
    ext.extend_from_slice(&der_tlv(0x04, value_der)); // OCTET STRING
    der_sequence(&ext)
}

fn der_x509_time(unix_secs: u64) -> Vec<u8> {
    let days = (unix_secs / 86_400) as i64;
    let rem = unix_secs % 86_400;
    let hour = rem / 3_600;
    let minute = (rem % 3_600) / 60;
    let second = rem % 60;
    let (year, month, day) = civil_from_days(days);

    if (1950..=2049).contains(&year) {
        let formatted = format!(
            "{:02}{:02}{:02}{:02}{:02}{:02}Z",
            year % 100,
            month,
            day,
            hour,
            minute,
            second
        );
        der_tlv(0x17, formatted.as_bytes()) // UTCTime
    } else {
        let formatted = format!(
            "{:04}{:02}{:02}{:02}{:02}{:02}Z",
            year, month, day, hour, minute, second
        );
        der_tlv(0x18, formatted.as_bytes()) // GeneralizedTime
    }
}

/// Converts days since 1970-01-01 to `(year, month, day)` in the proleptic Gregorian calendar
/// (Howard Hinnant's civil-from-days algorithm).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (year, m as u32, d as u32)
}

// ---------------------------------------------------------------------------
// SslFactory & SslFactoryBuilder
// ---------------------------------------------------------------------------

/// Builder for [`SslFactory`], mirroring `SSLFactory.Builder`.
///
/// Sensitive passwords are redacted in [`fmt::Debug`].
#[derive(Clone)]
pub struct SslFactoryBuilder {
    requested_protocol: Option<String>,
    requested_ciphers: Option<Vec<String>>,
    key_store: Option<PathBuf>,
    key_store_password: Option<String>,
    key_password: Option<String>,
    key_material: Option<KeyMaterial>,
    trust_store: Option<PathBuf>,
    trust_store_password: Option<String>,
    trust_store_reloading_enabled: bool,
    trust_store_reload_interval: Duration,
    auto_ssl_enabled: bool,
    handshake_timeout: Duration,
    max_encrypted_block_size: usize,
    verify_hostname: bool,
    require_client_auth: bool,
}

impl Default for SslFactoryBuilder {
    fn default() -> Self {
        Self {
            requested_protocol: Some(DEFAULT_TLS_PROTOCOL.to_string()),
            requested_ciphers: None,
            key_store: None,
            key_store_password: None,
            key_password: None,
            key_material: None,
            trust_store: None,
            trust_store_password: None,
            trust_store_reloading_enabled: false,
            trust_store_reload_interval: DEFAULT_RELOAD_INTERVAL,
            auto_ssl_enabled: false,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            max_encrypted_block_size: DEFAULT_MAX_ENCRYPTED_BLOCK_SIZE,
            verify_hostname: false,
            require_client_auth: false,
        }
    }
}

impl fmt::Debug for SslFactoryBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SslFactoryBuilder")
            .field("requested_protocol", &self.requested_protocol)
            .field("requested_ciphers", &self.requested_ciphers)
            .field("key_store", &self.key_store)
            .field(
                "key_store_password",
                &self
                    .key_store_password
                    .as_ref()
                    .map(|_| "*********(redacted)"),
            )
            .field(
                "key_password",
                &self.key_password.as_ref().map(|_| "*********(redacted)"),
            )
            .field("has_in_memory_key_material", &self.key_material.is_some())
            .field("trust_store", &self.trust_store)
            .field(
                "trust_store_password",
                &self
                    .trust_store_password
                    .as_ref()
                    .map(|_| "*********(redacted)"),
            )
            .field(
                "trust_store_reloading_enabled",
                &self.trust_store_reloading_enabled,
            )
            .field(
                "trust_store_reload_interval",
                &self.trust_store_reload_interval,
            )
            .field("auto_ssl_enabled", &self.auto_ssl_enabled)
            .field("handshake_timeout", &self.handshake_timeout)
            .field("max_encrypted_block_size", &self.max_encrypted_block_size)
            .field("verify_hostname", &self.verify_hostname)
            .field("require_client_auth", &self.require_client_auth)
            .finish()
    }
}

impl SslFactoryBuilder {
    /// Creates a new builder with Celeborn defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the requested TLS protocol (e.g. `"TLSv1.3"`, `"TLSv1.2"`, or `"TLS"`).
    /// Passing `None` defaults to [`DEFAULT_TLS_PROTOCOL`] (`"TLSv1.3"`).
    pub fn requested_protocol(mut self, protocol: Option<impl Into<String>>) -> Self {
        self.requested_protocol = Some(
            protocol
                .map(Into::into)
                .unwrap_or_else(|| DEFAULT_TLS_PROTOCOL.to_string()),
        );
        self
    }

    /// Sets the requested cipher suites list.
    pub fn requested_ciphers(mut self, ciphers: Option<Vec<String>>) -> Self {
        self.requested_ciphers = ciphers;
        self
    }

    /// Configures the keystore file path and optional store password.
    pub fn key_store(mut self, path: Option<PathBuf>, password: Option<String>) -> Self {
        self.key_store = path;
        self.key_store_password = password;
        self
    }

    /// Sets an optional private-key password distinct from the keystore password.
    pub fn key_password(mut self, password: Option<String>) -> Self {
        self.key_password = password;
        self
    }

    /// Supplies pre-loaded in-memory [`KeyMaterial`] directly (primarily for testing or
    /// programmatic dev setup).
    pub fn key_material(mut self, material: KeyMaterial) -> Self {
        self.key_material = Some(material);
        self
    }

    /// Configures the truststore file path, optional password, hot-reloading toggle, and reload
    /// polling interval.
    pub fn trust_store(
        mut self,
        path: Option<PathBuf>,
        password: Option<String>,
        reloading_enabled: bool,
        reload_interval: Duration,
    ) -> Self {
        self.trust_store = path;
        self.trust_store_password = password;
        self.trust_store_reloading_enabled = reloading_enabled;
        self.trust_store_reload_interval = reload_interval;
        self
    }

    /// Enables auto-SSL mode (generates an ephemeral self-signed certificate; incompatible with
    /// explicit keystore or truststore configuration).
    pub fn auto_ssl_enabled(mut self, enabled: bool) -> Self {
        self.auto_ssl_enabled = enabled;
        self
    }

    /// Sets the TLS handshake timeout.
    pub fn handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// Sets the maximum encrypted chunk block size.
    pub fn max_encrypted_block_size(mut self, bytes: usize) -> Self {
        self.max_encrypted_block_size = bytes.max(1024);
        self
    }

    /// Controls whether client-side server certificate verification enforces hostname/SAN matching.
    ///
    /// Defaults to `false` to preserve wire-level compatibility with Java Celeborn `SSLFactory`,
    /// which verifies trust chains without JSSE endpoint identification.
    pub fn verify_hostname(mut self, verify: bool) -> Self {
        self.verify_hostname = verify;
        self
    }

    /// Controls whether server-side TLS requires a valid client certificate (mTLS).
    ///
    /// Defaults to `false` (matching Java Celeborn `engine.setWantClientAuth(true)`).
    pub fn require_client_auth(mut self, require: bool) -> Self {
        self.require_client_auth = require;
        self
    }

    /// Builds the [`SslFactory`].
    pub fn build(self) -> Result<SslFactory, TlsError> {
        SslFactory::from_builder(self)
    }
}

struct SslFactoryInner {
    server_config: Option<Arc<ServerConfig>>,
    client_config: Arc<ClientConfig>,
    reloading_trust_manager: Option<Arc<ReloadingTrustManager>>,
    is_credulous: bool,
    enabled_protocols: Vec<&'static SupportedProtocolVersion>,
    enabled_cipher_suites: Vec<SupportedCipherSuite>,
    handshake_timeout: Duration,
    max_encrypted_block_size: usize,
    verify_hostname: bool,
}

impl Drop for SslFactoryInner {
    fn drop(&mut self) {
        if let Some(mgr) = &self.reloading_trust_manager {
            mgr.destroy();
        }
    }
}

/// Thread-safe, cheaply cloneable TLS server/client factory for Celeborn transport modules.
///
/// Mirrors `org.apache.celeborn.common.network.ssl.SSLFactory`.
#[derive(Clone)]
pub struct SslFactory {
    inner: Arc<SslFactoryInner>,
}

impl fmt::Debug for SslFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SslFactory")
            .field("has_key_managers", &self.has_key_managers())
            .field("is_credulous", &self.inner.is_credulous)
            .field(
                "reloading_trust_manager",
                &self.inner.reloading_trust_manager.is_some(),
            )
            .field("enabled_protocols", &self.inner.enabled_protocols)
            .field(
                "enabled_cipher_suites_count",
                &self.inner.enabled_cipher_suites.len(),
            )
            .field("handshake_timeout", &self.inner.handshake_timeout)
            .field(
                "max_encrypted_block_size",
                &self.inner.max_encrypted_block_size,
            )
            .field("verify_hostname", &self.inner.verify_hostname)
            .finish()
    }
}

impl SslFactory {
    /// Returns a new [`SslFactoryBuilder`].
    pub fn builder() -> SslFactoryBuilder {
        SslFactoryBuilder::new()
    }

    /// Creates an [`SslFactory`] from a module-scoped [`TransportConf`], mirroring
    /// `SSLFactory.createSslFactory(TransportConf)`.
    ///
    /// Returns `Ok(None)` when SSL is disabled for this transport module.
    /// Returns `Err` when SSL is enabled but the configured keystore path is missing on disk.
    pub fn from_transport_conf(conf: &TransportConf) -> Result<Option<Self>, TlsError> {
        if !conf.ssl_enabled()? {
            return Ok(None);
        }
        if !conf.ssl_enabled_and_keys_are_valid()? {
            let module = conf.module_name();
            error!(
                module = %module,
                "SSL encryption enabled but keyStore is not configured or missing for {}! Please ensure the configured keys are present.",
                module
            );
            return Err(TlsError::InvalidConfig(format!(
                "{module} SSL encryption enabled for {module} but keyStore not configured or missing!"
            )));
        }

        let settings = conf.ssl_settings()?;
        let factory = Self::from_ssl_settings(&settings)?;
        if let Some(ref f) = factory {
            info!(
                module = %conf.module_name(),
                has_keys = f.has_key_managers(),
                credulous = f.is_credulous(),
                "SSL factory created for module"
            );
        }
        Ok(factory)
    }

    /// Creates an [`SslFactory`] from a resolved [`SslSettings`] snapshot.
    ///
    /// Returns `Ok(None)` when `settings.enabled` is `false`.
    pub fn from_ssl_settings(settings: &SslSettings) -> Result<Option<Self>, TlsError> {
        if !settings.enabled {
            return Ok(None);
        }

        let factory = Self::builder()
            .requested_protocol(Some(settings.protocol.clone()))
            .requested_ciphers(settings.requested_ciphers.clone())
            .auto_ssl_enabled(settings.auto_ssl_enabled)
            .key_store(
                settings.key_store.clone(),
                settings.key_store_password.clone(),
            )
            .trust_store(
                settings.trust_store.clone(),
                settings.trust_store_password.clone(),
                settings.trust_store_reloading_enabled,
                settings.trust_store_reload_interval,
            )
            .handshake_timeout(settings.handshake_timeout)
            .max_encrypted_block_size(settings.max_encrypted_block_size.max(1024) as usize)
            .build()?;

        Ok(Some(factory))
    }

    fn from_builder(b: SslFactoryBuilder) -> Result<Self, TlsError> {
        if b.auto_ssl_enabled
            && (b.key_store.is_some() || b.trust_store.is_some() || b.key_material.is_some())
        {
            return Err(TlsError::InvalidConfig(
                "keystore and truststore cannot be configured when auto_ssl_enabled is true"
                    .to_string(),
            ));
        }

        let enabled_protocols = resolve_protocol_versions(b.requested_protocol.as_deref())?;
        let enabled_cipher_suites = resolve_cipher_suites(b.requested_ciphers.as_deref());
        let provider = build_crypto_provider(&enabled_protocols, &enabled_cipher_suites)?;

        // Load or generate key material.
        let key_material = if b.auto_ssl_enabled {
            Some(generate_self_signed_certificate(
                &SelfSignedCertificateConfig::default(),
            )?)
        } else if let Some(material) = b.key_material {
            Some(material)
        } else if let Some(ref ks_path) = b.key_store {
            Some(load_keystore_from_file(
                ks_path,
                b.key_store_password.as_deref(),
                b.key_password.as_deref(),
            )?)
        } else {
            None
        };

        // Load truststore (credulous, static, or hot-reloading).
        let (trust_source, reloading_trust_manager, is_credulous) = match b.trust_store {
            Some(ref ts_path) if ts_path.exists() => {
                if b.trust_store_reloading_enabled {
                    let mgr = Arc::new(ReloadingTrustManager::new(
                        ts_path.clone(),
                        b.trust_store_password.clone(),
                        b.trust_store_reload_interval,
                        Arc::clone(&provider),
                    )?);
                    mgr.start()?;
                    (TrustSource::Reloading(Arc::clone(&mgr)), Some(mgr), false)
                } else {
                    let certs =
                        load_truststore_from_file(ts_path, b.trust_store_password.as_deref())?;
                    let snapshot = Arc::new(TrustStoreSnapshot::from_certs(
                        certs,
                        Arc::clone(&provider),
                    )?);
                    (TrustSource::Static(snapshot), None, false)
                }
            }
            _ => (TrustSource::Credulous, None, true),
        };

        let supported_algs = provider.signature_verification_algorithms;

        // Build ServerConfig when key material is available.
        let server_config = if let Some(ref km) = key_material {
            let client_verifier = Arc::new(CelebornClientCertVerifier {
                trust: trust_source.clone(),
                supported_algs,
                require_client_auth: b.require_client_auth,
            });
            let cfg = ServerConfig::builder_with_provider(Arc::clone(&provider))
                .with_protocol_versions(&enabled_protocols)?
                .with_client_cert_verifier(client_verifier)
                .with_single_cert(km.cert_chain().to_vec(), km.clone_private_key())?;
            Some(Arc::new(cfg))
        } else {
            None
        };

        // Build ClientConfig (always available, with optional client auth cert if keystore present).
        let server_verifier = Arc::new(CelebornServerCertVerifier {
            trust: trust_source,
            supported_algs,
            verify_hostname: b.verify_hostname,
        });
        let client_builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(&enabled_protocols)?
            .dangerous()
            .with_custom_certificate_verifier(server_verifier);

        let client_config = if let Some(ref km) = key_material {
            Arc::new(
                client_builder
                    .with_client_auth_cert(km.cert_chain().to_vec(), km.clone_private_key())?,
            )
        } else {
            Arc::new(client_builder.with_no_client_auth())
        };

        Ok(Self {
            inner: Arc::new(SslFactoryInner {
                server_config,
                client_config,
                reloading_trust_manager,
                is_credulous,
                enabled_protocols,
                enabled_cipher_suites,
                handshake_timeout: b.handshake_timeout,
                max_encrypted_block_size: b.max_encrypted_block_size,
                verify_hostname: b.verify_hostname,
            }),
        })
    }

    /// Returns `true` if server-side key material (keystore or auto-SSL) is loaded.
    ///
    /// Mirrors `SSLFactory.hasKeyManagers()`.
    #[inline]
    pub fn has_key_managers(&self) -> bool {
        self.inner.server_config.is_some()
    }

    /// Returns `true` if no truststore was configured and all peer certificates are accepted.
    #[inline]
    pub fn is_credulous(&self) -> bool {
        self.inner.is_credulous
    }

    /// Returns the background [`ReloadingTrustManager`], if hot-reloading is enabled.
    #[inline]
    pub fn reloading_trust_manager(&self) -> Option<&Arc<ReloadingTrustManager>> {
        self.inner.reloading_trust_manager.as_ref()
    }

    /// Returns the enabled TLS protocol versions.
    #[inline]
    pub fn enabled_protocols(&self) -> &[&'static SupportedProtocolVersion] {
        &self.inner.enabled_protocols
    }

    /// Returns the enabled TLS cipher suites.
    #[inline]
    pub fn enabled_cipher_suites(&self) -> &[SupportedCipherSuite] {
        &self.inner.enabled_cipher_suites
    }

    /// Returns the configured TLS handshake timeout.
    #[inline]
    pub fn handshake_timeout(&self) -> Duration {
        self.inner.handshake_timeout
    }

    /// Returns the configured maximum encrypted block size in bytes.
    #[inline]
    pub fn max_encrypted_block_size(&self) -> usize {
        self.inner.max_encrypted_block_size
    }

    /// Returns the `rustls` [`ServerConfig`], or [`TlsError::MissingKeyStore`] if this factory
    /// has no server key material.
    pub fn server_config(&self) -> Result<Arc<ServerConfig>, TlsError> {
        self.inner
            .server_config
            .clone()
            .ok_or(TlsError::MissingKeyStore)
    }

    /// Returns the `rustls` [`ClientConfig`].
    #[inline]
    pub fn client_config(&self) -> Arc<ClientConfig> {
        Arc::clone(&self.inner.client_config)
    }

    /// Creates a [`TlsAcceptor`] for accepting inbound TLS connections.
    pub fn tls_acceptor(&self) -> Result<TlsAcceptor, TlsError> {
        Ok(TlsAcceptor::from(self.server_config()?))
    }

    /// Creates a [`TlsConnector`] for establishing outbound TLS connections.
    #[inline]
    pub fn tls_connector(&self) -> TlsConnector {
        TlsConnector::from(self.client_config())
    }

    /// Performs a server-side TLS handshake over `stream` with the configured handshake timeout.
    ///
    /// Strictly rejects plaintext or malformed non-TLS bytes without panicking.
    pub async fn accept<IO>(
        &self,
        stream: IO,
    ) -> Result<tokio_rustls::server::TlsStream<IO>, TlsError>
    where
        IO: AsyncRead + AsyncWrite + Unpin,
    {
        self.accept_with_timeout(stream, self.inner.handshake_timeout)
            .await
    }

    /// Performs a server-side TLS handshake over `stream` with an explicit timeout.
    pub async fn accept_with_timeout<IO>(
        &self,
        stream: IO,
        timeout: Duration,
    ) -> Result<tokio_rustls::server::TlsStream<IO>, TlsError>
    where
        IO: AsyncRead + AsyncWrite + Unpin,
    {
        let acceptor = self.tls_acceptor()?;
        if timeout.is_zero() {
            return acceptor
                .accept(stream)
                .await
                .map_err(TlsError::HandshakeFailed);
        }
        tokio::time::timeout(timeout, acceptor.accept(stream))
            .await
            .map_err(|_| TlsError::HandshakeTimeout(timeout))?
            .map_err(TlsError::HandshakeFailed)
    }

    /// Performs a client-side TLS handshake over `stream` with the configured handshake timeout.
    pub async fn connect<IO>(
        &self,
        server_name: &str,
        stream: IO,
    ) -> Result<tokio_rustls::client::TlsStream<IO>, TlsError>
    where
        IO: AsyncRead + AsyncWrite + Unpin,
    {
        self.connect_with_timeout(server_name, stream, self.inner.handshake_timeout)
            .await
    }

    /// Performs a client-side TLS handshake over `stream` with an explicit timeout.
    pub async fn connect_with_timeout<IO>(
        &self,
        server_name: &str,
        stream: IO,
        timeout: Duration,
    ) -> Result<tokio_rustls::client::TlsStream<IO>, TlsError>
    where
        IO: AsyncRead + AsyncWrite + Unpin,
    {
        let sni = parse_server_name(server_name, self.inner.verify_hostname)?;
        let connector = self.tls_connector();
        if timeout.is_zero() {
            return connector
                .connect(sni, stream)
                .await
                .map_err(TlsError::HandshakeFailed);
        }
        tokio::time::timeout(timeout, connector.connect(sni, stream))
            .await
            .map_err(|_| TlsError::HandshakeTimeout(timeout))?
            .map_err(TlsError::HandshakeFailed)
    }

    /// Stops any background truststore reloader thread immediately.
    ///
    /// Mirrors `SSLFactory.destroy()`. Safe to call multiple times.
    pub fn destroy(&self) {
        if let Some(mgr) = &self.inner.reloading_trust_manager {
            mgr.destroy();
        }
    }
}

/// Parses a hostname or IP string into a `rustls` [`ServerName`].
pub fn parse_server_name(server_name: &str, strict: bool) -> Result<ServerName<'static>, TlsError> {
    let trimmed = server_name.trim().trim_matches(|c| c == '[' || c == ']');
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return Ok(ServerName::IpAddress(ip.into()));
    }
    if let Ok(name) = ServerName::try_from(trimmed.to_string()) {
        return Ok(name);
    }
    if !strict {
        return Ok(ServerName::try_from("localhost".to_string())
            .expect("'localhost' is always a valid DNS ServerName"));
    }
    Err(TlsError::InvalidServerName(server_name.to_string()))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::conf::{transport_module, CelebornConf};
    use tempfile::tempdir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use crate::transport::test_net::{TestListener, TestStream};

    fn make_ca_and_leaf(
        ca_cn: &str,
        leaf_cn: &str,
        san_dns: Vec<String>,
        san_ips: Vec<IpAddr>,
    ) -> (KeyMaterial, KeyMaterial) {
        let ca_cfg = SelfSignedCertificateConfig {
            common_name: ca_cn.to_string(),
            san_dns_names: vec![],
            san_ip_addrs: vec![],
            validity_days: 365,
            is_ca: true,
        };
        let ca = generate_self_signed_certificate(&ca_cfg).expect("CA cert generation");
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let leaf_cfg = SelfSignedCertificateConfig {
            common_name: leaf_cn.to_string(),
            san_dns_names: san_dns,
            san_ip_addrs: san_ips,
            validity_days: 365,
            is_ca: false,
        };
        let leaf =
            generate_ca_signed_certificate(ca_cn, &ca, &leaf_cfg, now - 300, now + 86_400 * 30)
                .expect("leaf cert generation");
        (ca, leaf)
    }

    async fn run_tls_echo(
        server: &SslFactory,
        client: &SslFactory,
        sni: &str,
    ) -> (
        Result<(Vec<u8>, rustls::ProtocolVersion, rustls::CipherSuite), TlsError>,
        Result<(), TlsError>,
    ) {
        let listener = TestListener::bind_local().unwrap();
        let addr = listener.local_addr().unwrap();
        let server_factory = server.clone();

        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.map_err(TlsError::Io)?;
            let mut tls = server_factory.accept(tcp).await?;
            let mut buf = [0u8; 64];
            let n = tls.read(&mut buf).await.map_err(TlsError::Io)?;
            tls.write_all(&buf[..n]).await.map_err(TlsError::Io)?;
            tls.flush().await.map_err(TlsError::Io)?;
            tls.shutdown().await.map_err(TlsError::Io)?;
            Ok::<(), TlsError>(())
        });

        let client_res = async {
            let tcp = TestStream::connect(addr).await.map_err(TlsError::Io)?;
            let mut tls = client.connect(sni, tcp).await?;
            let (_, conn) = tls.get_ref();
            let proto = conn
                .protocol_version()
                .expect("negotiated protocol version");
            let suite = conn
                .negotiated_cipher_suite()
                .expect("negotiated cipher suite")
                .suite();
            tls.write_all(b"celeborn-tls-ping")
                .await
                .map_err(TlsError::Io)?;
            tls.flush().await.map_err(TlsError::Io)?;
            let mut resp = vec![0u8; 17];
            tls.read_exact(&mut resp).await.map_err(TlsError::Io)?;
            Ok::<_, TlsError>((resp, proto, suite))
        }
        .await;

        let server_res = server_task.await.unwrap();
        (client_res, server_res)
    }

    #[tokio::test]
    async fn pkcs12_jks_keystore_and_truststore_tls13_and_tls12_roundtrip() {
        let dir = tempdir().unwrap();
        let (ca, server_leaf) = make_ca_and_leaf(
            "Celeborn Test CA",
            "worker-1.local",
            vec!["worker-1.local".into(), "localhost".into()],
            vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
        );

        // Save with `.jks` extension (modern PBES2/AES-256 PKCS#12, no PEM sidecars).
        let ks_path = dir.path().join("worker-keystore.jks");
        let ts_path = dir.path().join("worker-truststore.jks");
        write_pkcs12_keystore(&ks_path, "worker", &server_leaf, "ks-secret-123").unwrap();
        write_pkcs12_truststore(
            &ts_path,
            &[("ca", ca.cert_chain()[0].clone())],
            "ts-secret-456",
        )
        .unwrap();

        for (proto_str, expected_ver) in [
            ("TLSv1.3", rustls::ProtocolVersion::TLSv1_3),
            ("TLSv1.2", rustls::ProtocolVersion::TLSv1_2),
        ] {
            let conf = CelebornConf::new();
            conf.set("celeborn.ssl.push.enabled", "true").unwrap();
            conf.set("celeborn.ssl.push.protocol", proto_str).unwrap();
            conf.set("celeborn.ssl.push.keyStore", ks_path.to_str().unwrap())
                .unwrap();
            conf.set("celeborn.ssl.push.keyStorePassword", "ks-secret-123")
                .unwrap();
            conf.set("celeborn.ssl.push.trustStore", ts_path.to_str().unwrap())
                .unwrap();
            conf.set("celeborn.ssl.push.trustStorePassword", "ts-secret-456")
                .unwrap();

            let tc = TransportConf::new(transport_module::PUSH_MODULE, conf);
            let server = SslFactory::from_transport_conf(&tc)
                .unwrap()
                .expect("SSL enabled");
            assert!(server.has_key_managers());
            assert!(!server.is_credulous());

            // Client-only configuration (no keystore, only truststore).
            let client_conf = CelebornConf::new();
            client_conf
                .set("celeborn.ssl.push.enabled", "true")
                .unwrap();
            client_conf
                .set("celeborn.ssl.push.protocol", proto_str)
                .unwrap();
            client_conf
                .set("celeborn.ssl.push.trustStore", ts_path.to_str().unwrap())
                .unwrap();
            client_conf
                .set("celeborn.ssl.push.trustStorePassword", "ts-secret-456")
                .unwrap();
            let client_tc = TransportConf::new(transport_module::PUSH_MODULE, client_conf);
            let client = SslFactory::from_transport_conf(&client_tc)
                .unwrap()
                .expect("client SSL enabled");
            assert!(!client.has_key_managers());
            assert!(matches!(
                client.server_config(),
                Err(TlsError::MissingKeyStore)
            ));

            let (client_res, server_res) = run_tls_echo(&server, &client, "127.0.0.1").await;
            let (echoed, negotiated_proto, _suite) = client_res.expect("TLS handshake succeeded");
            server_res.expect("server echo succeeded");
            assert_eq!(echoed, b"celeborn-tls-ping");
            assert_eq!(negotiated_proto, expected_ver);
        }
    }

    #[tokio::test]
    async fn self_signed_cert_imported_directly_into_truststore_succeeds_and_untrusted_fails() {
        let dir = tempdir().unwrap();
        let self_signed =
            generate_self_signed_certificate(&SelfSignedCertificateConfig::default()).unwrap();
        let other_self_signed =
            generate_self_signed_certificate(&SelfSignedCertificateConfig::default()).unwrap();

        let ks_path = dir.path().join("selfsigned.p12");
        let ts_good = dir.path().join("trust-good.jks");
        let ts_wrong = dir.path().join("trust-wrong.jks");

        write_pkcs12_keystore(&ks_path, "self", &self_signed, "changeit").unwrap();
        write_pkcs12_truststore(
            &ts_good,
            &[("self", self_signed.cert_chain()[0].clone())],
            "changeit",
        )
        .unwrap();
        write_pkcs12_truststore(
            &ts_wrong,
            &[("other", other_self_signed.cert_chain()[0].clone())],
            "changeit",
        )
        .unwrap();

        let server = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .key_store(Some(ks_path), Some("changeit".into()))
            .build()
            .unwrap();

        let client_good = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .trust_store(
                Some(ts_good),
                Some("changeit".into()),
                false,
                DEFAULT_RELOAD_INTERVAL,
            )
            .build()
            .unwrap();

        let (client_res, server_res) = run_tls_echo(&server, &client_good, "127.0.0.1").await;
        assert_eq!(client_res.unwrap().0, b"celeborn-tls-ping");
        server_res.unwrap();

        // Untrusted client must reject the server certificate.
        let client_wrong = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .trust_store(
                Some(ts_wrong),
                Some("changeit".into()),
                false,
                DEFAULT_RELOAD_INTERVAL,
            )
            .build()
            .unwrap();

        let (bad_client_res, bad_server_res) =
            run_tls_echo(&server, &client_wrong, "127.0.0.1").await;
        assert!(bad_client_res.is_err());
        assert!(bad_server_res.is_err());
    }

    #[tokio::test]
    async fn hot_reloading_truststore_detects_rotation_and_retains_valid_store_on_corrupt_write() {
        let dir = tempdir().unwrap();
        let (ca1, leaf1) = make_ca_and_leaf(
            "CA-1",
            "worker-1",
            vec!["localhost".into()],
            vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
        );
        let (ca2, leaf2) = make_ca_and_leaf(
            "CA-2",
            "worker-2",
            vec!["localhost".into()],
            vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
        );

        let ts_path = dir.path().join("reloading-truststore.jks");
        write_pkcs12_truststore(&ts_path, &[("ca1", ca1.cert_chain()[0].clone())], "pass").unwrap();

        let server1 = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .key_material(leaf1)
            .build()
            .unwrap();
        let server2 = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .key_material(leaf2)
            .build()
            .unwrap();

        let client = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .trust_store(
                Some(ts_path.clone()),
                Some("pass".into()),
                true,
                Duration::from_millis(25),
            )
            .build()
            .unwrap();

        let mgr = client
            .reloading_trust_manager()
            .expect("reloading trust manager active");
        assert_eq!(mgr.reload_count(), 0);

        // Initially trusts CA-1 and rejects CA-2.
        let (r1, s1) = run_tls_echo(&server1, &client, "localhost").await;
        assert_eq!(r1.unwrap().0, b"celeborn-tls-ping");
        s1.unwrap();
        let (r2, _) = run_tls_echo(&server2, &client, "localhost").await;
        assert!(r2.is_err());

        // Corrupt the truststore file on disk: reloader must keep using CA-1!
        fs::write(&ts_path, b"corrupted-not-pkcs12-data").unwrap();
        let corrupt_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while mgr.needs_reload_check_counts() < 1 && tokio::time::Instant::now() < corrupt_deadline
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(mgr.reload_count(), 0);
        assert!(mgr.needs_reload_check_counts() >= 1);
        let (r1_still, s1_still) = run_tls_echo(&server1, &client, "localhost").await;
        assert_eq!(r1_still.unwrap().0, b"celeborn-tls-ping");
        s1_still.unwrap();

        // Atomically rotate truststore to trust CA-2.
        let tmp_ts = dir.path().join("reloading-truststore.jks.new");
        write_pkcs12_truststore(&tmp_ts, &[("ca2", ca2.cert_chain()[0].clone())], "pass").unwrap();
        fs::rename(&tmp_ts, &ts_path).unwrap();

        // Wait for background reloader to detect and load the rotated truststore.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while mgr.reload_count() < 1 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(mgr.reload_count() >= 1, "truststore should have reloaded");

        // Now CA-2 succeeds and CA-1 is rejected without rebuilding ClientConfig!
        let (r2_now, s2_now) = run_tls_echo(&server2, &client, "localhost").await;
        assert_eq!(r2_now.unwrap().0, b"celeborn-tls-ping");
        s2_now.unwrap();
        let (r1_rejected, _) = run_tls_echo(&server1, &client, "localhost").await;
        assert!(r1_rejected.is_err());

        client.destroy();
    }

    #[cfg(unix)]
    #[test]
    fn reloading_truststore_detects_symlink_target_swap() {
        use std::os::unix::fs::symlink;

        let dir = tempdir().unwrap();
        let (ca1, _) = make_ca_and_leaf("CA-A", "leaf-a", vec!["localhost".into()], vec![]);
        let (ca2, _) = make_ca_and_leaf("CA-B", "leaf-b", vec!["localhost".into()], vec![]);

        let target1 = dir.path().join("ts-v1.jks");
        let target2 = dir.path().join("ts-v2.jks");
        let link = dir.path().join("current-truststore.jks");

        write_pkcs12_truststore(&target1, &[("ca1", ca1.cert_chain()[0].clone())], "p").unwrap();
        write_pkcs12_truststore(&target2, &[("ca2", ca2.cert_chain()[0].clone())], "p").unwrap();
        symlink(&target1, &link).unwrap();

        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mgr = ReloadingTrustManager::new(
            link.clone(),
            Some("p".into()),
            Duration::from_secs(60),
            provider,
        )
        .unwrap();
        assert!(!mgr.needs_reload().unwrap());
        assert_eq!(mgr.reload_count(), 0);

        // Swap symlink target.
        fs::remove_file(&link).unwrap();
        symlink(&target2, &link).unwrap();

        assert!(mgr.needs_reload().unwrap());
        assert!(mgr.check_and_reload().unwrap());
        assert_eq!(mgr.reload_count(), 1);
        assert!(!mgr.needs_reload().unwrap());
    }

    #[tokio::test]
    async fn auto_ssl_generates_self_signed_cert_and_rejects_explicit_stores() {
        let dir = tempdir().unwrap();
        let dummy = dir.path().join("ks.jks");
        fs::write(&dummy, b"x").unwrap();

        // Contradictory auto-SSL + keystore must fail.
        let err = SslFactory::builder()
            .auto_ssl_enabled(true)
            .key_store(Some(dummy), None)
            .build()
            .unwrap_err();
        assert!(matches!(err, TlsError::InvalidConfig(_)));

        // Auto-SSL via TransportConf on rpc_app module succeeds with ephemeral self-signed cert.
        let conf = CelebornConf::new();
        conf.set("celeborn.ssl.rpc_app.enabled", "true").unwrap();
        conf.set("celeborn.ssl.rpc_app.autoSslEnabled", "true")
            .unwrap();
        let tc = TransportConf::new(transport_module::RPC_LIFECYCLEMANAGER_MODULE, conf);
        let server = SslFactory::from_transport_conf(&tc).unwrap().unwrap();
        assert!(server.has_key_managers());
        assert!(server.is_credulous());

        // Credulous client connects to auto-SSL server seamlessly.
        let client = SslFactory::builder()
            .requested_protocol(Some("TLSv1.2"))
            .build()
            .unwrap();
        assert!(client.is_credulous());
        let (c_res, s_res) = run_tls_echo(&server, &client, "127.0.0.1").await;
        assert_eq!(c_res.unwrap().0, b"celeborn-tls-ping");
        s_res.unwrap();
    }

    #[tokio::test]
    async fn protocol_and_cipher_filtering_enforced_strictly() {
        // Unsupported/deprecated protocols rejected.
        assert!(matches!(
            resolve_protocol_versions(Some("SSLv3")),
            Err(TlsError::UnsupportedProtocol(_))
        ));
        assert!(matches!(
            resolve_protocol_versions(Some("TLSv1.1")),
            Err(TlsError::UnsupportedProtocol(_))
        ));

        let cert =
            generate_self_signed_certificate(&SelfSignedCertificateConfig::default()).unwrap();

        // Protocol mismatch: server TLS 1.3 only, client TLS 1.2 only -> handshake fails.
        let server_13 = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .key_material(cert.clone())
            .build()
            .unwrap();
        let client_12 = SslFactory::builder()
            .requested_protocol(Some("TLSv1.2"))
            .build()
            .unwrap();
        let (c_res, s_res) = run_tls_echo(&server_13, &client_12, "localhost").await;
        assert!(c_res.is_err());
        assert!(s_res.is_err());

        // Cipher filtering: server allows only TLS_AES_128_GCM_SHA256.
        let server_aes128 = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .requested_ciphers(Some(vec!["TLS_AES_128_GCM_SHA256".into()]))
            .key_material(cert.clone())
            .build()
            .unwrap();
        assert_eq!(server_aes128.enabled_cipher_suites().len(), 1);

        // Client matching TLS_AES_128_GCM_SHA256 succeeds and negotiates that exact cipher.
        let client_aes128 = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .requested_ciphers(Some(vec!["TLS_AES_128_GCM_SHA256".into()]))
            .build()
            .unwrap();
        let (ok_c, ok_s) = run_tls_echo(&server_aes128, &client_aes128, "localhost").await;
        let (data, ver, suite) = ok_c.unwrap();
        ok_s.unwrap();
        assert_eq!(data, b"celeborn-tls-ping");
        assert_eq!(ver, rustls::ProtocolVersion::TLSv1_3);
        assert_eq!(suite, rustls::CipherSuite::TLS13_AES_128_GCM_SHA256);

        // Client offering only disjoint cipher TLS_AES_256_GCM_SHA384 fails handshake.
        let client_aes256 = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .requested_ciphers(Some(vec!["TLS_AES_256_GCM_SHA384".into()]))
            .build()
            .unwrap();
        let (bad_c, bad_s) = run_tls_echo(&server_aes128, &client_aes256, "localhost").await;
        assert!(bad_c.is_err());
        assert!(bad_s.is_err());

        // Incompatible protocol + cipher combination fails cleanly at build time.
        let incompat = SslFactory::builder()
            .requested_protocol(Some("TLSv1.2"))
            .requested_ciphers(Some(vec!["TLS_AES_128_GCM_SHA256".into()]))
            .key_material(cert)
            .build();
        assert!(matches!(incompat, Err(TlsError::NoCompatibleCiphers(_))));
    }

    #[tokio::test]
    async fn strictly_rejects_plaintext_traffic_and_stalled_handshakes_on_tls_port() {
        let cert =
            generate_self_signed_certificate(&SelfSignedCertificateConfig::default()).unwrap();
        let server = SslFactory::builder()
            .requested_protocol(Some("TLS"))
            .key_material(cert)
            .handshake_timeout(Duration::from_millis(150))
            .build()
            .unwrap();

        let listener = TestListener::bind_local().unwrap();
        let addr = listener.local_addr().unwrap();

        // Case 1: Plaintext Celeborn 9-byte Netty frame sent directly to TLS port.
        let server_clone = server.clone();
        let accept_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            server_clone.accept(tcp).await
        });

        let mut plain = TestStream::connect(addr).await.unwrap();
        let fake_celeborn_frame = [0u8, 0, 0, 16, 11, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7];
        plain.write_all(&fake_celeborn_frame).await.unwrap();
        plain.flush().await.unwrap();

        let accept_res = accept_task.await.unwrap();
        assert!(
            matches!(accept_res, Err(TlsError::HandshakeFailed(_))),
            "plaintext Celeborn frame on TLS port must be rejected, got: {accept_res:?}"
        );

        // Case 2: Plaintext HTTP request sent to TLS port.
        let listener2 = TestListener::bind_local().unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let server_clone2 = server.clone();
        let accept_task2 = tokio::spawn(async move {
            let (tcp, _) = listener2.accept().await.unwrap();
            server_clone2.accept(tcp).await
        });

        let mut plain_http = TestStream::connect(addr2).await.unwrap();
        plain_http
            .write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let accept_res2 = accept_task2.await.unwrap();
        assert!(matches!(accept_res2, Err(TlsError::HandshakeFailed(_))));

        // Case 3: Stalled silent plaintext TCP connection hits handshake timeout cleanly.
        let listener3 = TestListener::bind_local().unwrap();
        let addr3 = listener3.local_addr().unwrap();
        let server_clone3 = server.clone();
        let accept_task3 = tokio::spawn(async move {
            let (tcp, _) = listener3.accept().await.unwrap();
            server_clone3.accept(tcp).await
        });

        let _stalled = TestStream::connect(addr3).await.unwrap();
        let accept_res3 = accept_task3.await.unwrap();
        assert!(matches!(accept_res3, Err(TlsError::HandshakeTimeout(_))));
    }

    #[tokio::test]
    async fn optional_hostname_verification_and_mtls_client_auth() {
        let dir = tempdir().unwrap();
        let (ca, server_leaf) = make_ca_and_leaf(
            "mTLS CA",
            "worker-a.internal",
            vec!["worker-a.internal".into()],
            vec![],
        );
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let client_leaf = generate_ca_signed_certificate(
            "mTLS CA",
            &ca,
            &SelfSignedCertificateConfig {
                common_name: "client-1.internal".into(),
                san_dns_names: vec!["client-1.internal".into()],
                san_ip_addrs: vec![],
                validity_days: 30,
                is_ca: false,
            },
            now - 300,
            now + 86_400 * 30,
        )
        .unwrap();
        // A certificate signed by a different CA sharing the same CN must be rejected.
        let (_rogue_ca, rogue_client_leaf) = make_ca_and_leaf(
            "mTLS CA",
            "client-rogue.internal",
            vec!["client-rogue.internal".into()],
            vec![],
        );

        let ts_path = dir.path().join("mtls-trust.jks");
        write_pkcs12_truststore(&ts_path, &[("ca", ca.cert_chain()[0].clone())], "pw").unwrap();

        let server_mtls = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .key_material(server_leaf)
            .trust_store(
                Some(ts_path.clone()),
                Some("pw".into()),
                false,
                DEFAULT_RELOAD_INTERVAL,
            )
            .require_client_auth(true)
            .build()
            .unwrap();

        // Client without certificate fails mandatory mTLS.
        let client_no_cert = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .trust_store(
                Some(ts_path.clone()),
                Some("pw".into()),
                false,
                DEFAULT_RELOAD_INTERVAL,
            )
            .build()
            .unwrap();
        let (c_fail, s_fail) =
            run_tls_echo(&server_mtls, &client_no_cert, "worker-a.internal").await;
        assert!(c_fail.is_err() || s_fail.is_err());

        // Client with rogue CA cert fails mandatory mTLS.
        let client_rogue = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .key_material(rogue_client_leaf)
            .trust_store(
                Some(ts_path.clone()),
                Some("pw".into()),
                false,
                DEFAULT_RELOAD_INTERVAL,
            )
            .build()
            .unwrap();
        let (c_rogue, s_rogue) =
            run_tls_echo(&server_mtls, &client_rogue, "worker-a.internal").await;
        assert!(c_rogue.is_err() || s_rogue.is_err());

        // Client with CA-signed cert and strict hostname check succeeds for matching DNS name...
        let client_with_cert = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .key_material(client_leaf)
            .trust_store(
                Some(ts_path),
                Some("pw".into()),
                false,
                DEFAULT_RELOAD_INTERVAL,
            )
            .verify_hostname(true)
            .build()
            .unwrap();
        let (c_ok, s_ok) = run_tls_echo(&server_mtls, &client_with_cert, "worker-a.internal").await;
        assert_eq!(c_ok.unwrap().0, b"celeborn-tls-ping");
        s_ok.unwrap();

        // ...and fails for mismatched hostname when verify_hostname is enabled.
        let (c_mismatch, _) =
            run_tls_echo(&server_mtls, &client_with_cert, "wrong-host.internal").await;
        assert!(c_mismatch.is_err());
    }

    #[tokio::test]
    async fn expired_certificate_and_tls12_cipher_filtering() {
        let dir = tempdir().unwrap();
        let (ca, _) = make_ca_and_leaf("Expiry CA", "valid", vec!["localhost".into()], vec![]);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let expired_leaf = generate_ca_signed_certificate(
            "Expiry CA",
            &ca,
            &SelfSignedCertificateConfig {
                common_name: "expired.local".into(),
                san_dns_names: vec!["expired.local".into()],
                san_ip_addrs: vec![],
                validity_days: 1,
                is_ca: false,
            },
            now - 7_200,
            now - 3_600,
        )
        .unwrap();

        let ts_ca = dir.path().join("ca-trust.jks");
        write_pkcs12_truststore(&ts_ca, &[("ca", ca.cert_chain()[0].clone())], "pw").unwrap();

        let ts_exact = dir.path().join("exact-expired.jks");
        write_pkcs12_truststore(
            &ts_exact,
            &[("expired", expired_leaf.cert_chain()[0].clone())],
            "pw",
        )
        .unwrap();

        let server = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .key_material(expired_leaf)
            .build()
            .unwrap();

        // Expired leaf rejected via CA truststore.
        let client_ca = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .trust_store(
                Some(ts_ca),
                Some("pw".into()),
                false,
                DEFAULT_RELOAD_INTERVAL,
            )
            .build()
            .unwrap();
        let (res_ca, _) = run_tls_echo(&server, &client_ca, "expired.local").await;
        assert!(res_ca.is_err());

        // Expired cert also rejected even when present directly in truststore (exact match).
        let client_exact = SslFactory::builder()
            .requested_protocol(Some("TLSv1.3"))
            .trust_store(
                Some(ts_exact),
                Some("pw".into()),
                false,
                DEFAULT_RELOAD_INTERVAL,
            )
            .build()
            .unwrap();
        let (res_exact, _) = run_tls_echo(&server, &client_exact, "expired.local").await;
        assert!(res_exact.is_err());

        // TLS 1.2 specific cipher filtering.
        let valid_cert =
            generate_self_signed_certificate(&SelfSignedCertificateConfig::default()).unwrap();
        let srv_12 = SslFactory::builder()
            .requested_protocol(Some("TLSv1.2"))
            .requested_ciphers(Some(vec!["TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384".into()]))
            .key_material(valid_cert)
            .build()
            .unwrap();
        let cli_12_match = SslFactory::builder()
            .requested_protocol(Some("TLSv1.2"))
            .requested_ciphers(Some(vec!["TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384".into()]))
            .build()
            .unwrap();
        let (ok_c, ok_s) = run_tls_echo(&srv_12, &cli_12_match, "localhost").await;
        let (payload, proto, suite) = ok_c.unwrap();
        ok_s.unwrap();
        assert_eq!(payload, b"celeborn-tls-ping");
        assert_eq!(proto, rustls::ProtocolVersion::TLSv1_2);
        assert_eq!(
            suite,
            rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
        );
    }

    #[test]
    fn wrong_password_self_signed_pkcs12_file_and_cipher_fallback() {
        let dir = tempdir().unwrap();
        let jks = dir.path().join("auto-generated.jks");
        generate_self_signed_pkcs12_file(
            &jks,
            "dev-cert",
            "correct-pass",
            &SelfSignedCertificateConfig::default(),
        )
        .unwrap();

        // Correct password loads cleanly.
        let loaded = load_keystore_from_file(&jks, Some("correct-pass"), None).unwrap();
        assert_eq!(loaded.cert_chain().len(), 1);

        // Wrong password returns KeyStoreLoad without panicking.
        let bad = load_keystore_from_file(&jks, Some("wrong-pass"), None).unwrap_err();
        assert!(matches!(bad, TlsError::KeyStoreLoad { .. }));

        // Non-existent truststore falls back to credulous mode (matching SSLFactory.java).
        let factory = SslFactory::builder()
            .requested_protocol(Some("TLS"))
            .key_store(Some(jks), Some("correct-pass".into()))
            .trust_store(
                Some(dir.path().join("does-not-exist.jks")),
                Some("pw".into()),
                false,
                DEFAULT_RELOAD_INTERVAL,
            )
            .requested_ciphers(Some(vec!["TLS_UNSUPPORTED_CIPHER_XYZ".into()]))
            .build()
            .unwrap();
        assert!(factory.is_credulous());
        assert_eq!(
            factory.enabled_cipher_suites().len(),
            default_celeborn_cipher_suites().len()
        );
    }

    #[test]
    fn rejects_legacy_jks_magic_and_redacts_secrets_in_debug() {
        let mut fake_jks = LEGACY_JKS_MAGIC.to_vec();
        fake_jks.extend_from_slice(&[0u8; 32]);
        let err = load_keystore_from_bytes(&fake_jks, Some("secret"), None).unwrap_err();
        assert!(err.to_string().contains("0xFEEDFEED"));

        let err_ts = load_truststore_from_bytes(&fake_jks, Some("secret")).unwrap_err();
        assert!(err_ts.to_string().contains("0xFEEDFEED"));

        let builder = SslFactory::builder()
            .key_store(
                Some(PathBuf::from("/tmp/k.jks")),
                Some("super-secret-ks".into()),
            )
            .key_password(Some("super-secret-key".into()))
            .trust_store(
                Some(PathBuf::from("/tmp/t.jks")),
                Some("super-secret-ts".into()),
                false,
                DEFAULT_RELOAD_INTERVAL,
            );
        let debug_str = format!("{builder:?}");
        assert!(!debug_str.contains("super-secret-ks"));
        assert!(!debug_str.contains("super-secret-key"));
        assert!(!debug_str.contains("super-secret-ts"));
    }

    #[test]
    fn from_transport_conf_disabled_and_missing_keystore_behavior() {
        let conf = CelebornConf::new();
        let tc = TransportConf::new(transport_module::PUSH_MODULE, conf.clone());
        assert!(SslFactory::from_transport_conf(&tc).unwrap().is_none());

        conf.set("celeborn.ssl.push.enabled", "true").unwrap();
        conf.set("celeborn.ssl.push.keyStore", "/nonexistent/missing.jks")
            .unwrap();
        let tc2 = TransportConf::new(transport_module::PUSH_MODULE, conf);
        let err = SslFactory::from_transport_conf(&tc2).unwrap_err();
        assert!(matches!(err, TlsError::InvalidConfig(_)));
    }
}
