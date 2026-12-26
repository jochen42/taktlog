// Ported from influxdata/influxdb, tag v3.12.3, influxdb3_server/src/lib.rs (the TLS parts).
// Licence: MIT OR Apache-2.0.
// The port added: the time limit of the handshake, the explicit crypto provider, and one type
// for a connection with and without TLS. The port removed: the flag for the minimum version.
//! TLS for the port of the API.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::{ServerConfig, crypto};

use crate::Error;

/// The maximum time of a handshake. A client that opens a connection and sends nothing must
/// not hold a task without limit.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The bytes of one connection, with or without TLS.
pub(crate) trait Connection: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Connection for T {}

/// The certificate and the key of the server.
#[derive(Clone)]
pub struct Tls(tokio_rustls::TlsAcceptor);

impl std::fmt::Debug for Tls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tls").finish_non_exhaustive()
    }
}

impl Tls {
    /// Reads the certificate chain and the private key, two files in the PEM format. The
    /// server speaks TLS 1.2 and TLS 1.3, and HTTP/2 and HTTP/1.1.
    pub fn from_files(cert_file: &Path, key_file: &Path) -> Result<Self, Error> {
        let error = |file: &Path, error: &dyn std::fmt::Display| {
            Error::TlsConfig(format!("{}: {error}", file.display()))
        };
        let certs = CertificateDer::pem_file_iter(cert_file)
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .map_err(|e| error(cert_file, &e))?;
        if certs.is_empty() {
            return Err(error(cert_file, &"the file has no certificate"));
        }
        let key = PrivateKeyDer::from_pem_file(key_file).map_err(|e| error(key_file, &e))?;
        // The process has two crypto providers in its dependencies. Without this selection,
        // the library panics.
        let provider = Arc::new(crypto::ring::default_provider());
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .and_then(|builder| builder.with_no_client_auth().with_single_cert(certs, key))
            .map_err(|e| error(cert_file, &e))?;
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(Self(Arc::new(config).into()))
    }
}

/// Does the handshake if the server has TLS.
pub(crate) async fn accept(
    tls: Option<&Tls>,
    stream: TcpStream,
) -> std::io::Result<Box<dyn Connection>> {
    let Some(Tls(acceptor)) = tls else {
        return Ok(Box::new(stream));
    };
    let stream = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream))
        .await
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::TimedOut))??;
    Ok(Box::new(stream))
}
