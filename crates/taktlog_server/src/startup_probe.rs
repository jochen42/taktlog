// Ported from a fork of influxdata/influxdb, influxdb3_server/src/startup_probe.rs. Licence: MIT OR Apache-2.0.
// Parts from a fork of upstream (same licence).
// The port removed: the path `/api/v1/health`. The port added: the explicit answer for `/ready`.
//! A minimal HTTP responder that holds the API listener while the slow start work runs.
//!
//! The load of the catalog and the replay of a large WAL can take minutes. If the API port
//! stays closed for that time, the health checks of an orchestrator can decide that the node
//! is dead. Then they stop the node in the middle of the replay. The replacement node starts
//! again with a larger backlog.
//!
//! Thus the caller binds the listener first and gives it to [`StartupProbe::spawn`]. The
//! probe answers:
//!
//! - `GET /health` and `GET /ping` with 200. The process is alive.
//! - `GET /ready` with 503. The node cannot serve requests yet.
//! - `GET /metrics` with the metric registry, if the caller supplied one.
//! - Each other request with 503 and a `Retry-After` header.
//!
//! When the start work is complete, the caller calls [`StartupProbe::into_listener`] and
//! gives the listener to the real server. The socket stays the same. A port that the
//! operating system assigned does not change.
//!
//! The probe speaks only HTTP/1.1. Health probes use this protocol. The probe does not check
//! tokens, because the catalog with the tokens is not loaded yet.

use crate::all_paths;
use crate::tls::Tls;
use metric::Registry;
use observability_deps::tracing::{debug, info, warn};
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// The maximum time for one probe connection, from accept to response.
const PROBE_CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);

/// The body of the 503 answers of the probe.
pub const STARTING_MESSAGE: &str = "the server is starting\n";

static OK_RESPONSE: LazyLock<String> = LazyLock::new(|| probe_response("200 OK", "OK"));

static UNAVAILABLE_RESPONSE: LazyLock<String> =
    LazyLock::new(|| probe_response("503 Service Unavailable", STARTING_MESSAGE));

fn metrics_response(registry: &Registry) -> Vec<u8> {
    let body = crate::http::encode_metrics(registry);

    let mut response = format!(
        "HTTP/1.1 200 OK\r\n\
         content-type: text/plain; version=0.0.4; charset=utf-8\r\n\
         content-length: {}\r\n\
         connection: close\r\n\
         \r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(&body);
    response
}

fn probe_response(status: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\n\
         content-type: text/plain; charset=utf-8\r\n\
         content-length: {}\r\n\
         retry-after: 5\r\n\
         connection: close\r\n\
         \r\n\
         {body}",
        body.len()
    )
}

/// A running startup probe responder.
///
/// Make it with [`StartupProbe::spawn`]. Call [`StartupProbe::into_listener`] when the start
/// work is complete.
#[derive(Debug)]
pub struct StartupProbe {
    cancel: CancellationToken,
    handle: JoinHandle<TcpListener>,
}

impl StartupProbe {
    /// Starts to answer probe requests on `listener`.
    ///
    /// Supply `metrics` only if the real server serves `/metrics` without authorization. The
    /// probe then serves `/metrics` from that registry.
    ///
    /// Call this function inside a tokio runtime.
    pub fn spawn(listener: TcpListener, metrics: Option<Arc<Registry>>, tls: Option<Tls>) -> Self {
        if let Ok(addr) = listener.local_addr() {
            info!(address = %addr, "answering health probes while the start work runs");
        }
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(accept_loop(listener, metrics, tls, cancel.clone()));
        Self { cancel, handle }
    }

    /// Stops the probe responder and returns the listener.
    ///
    /// Probe connections that are open own their streams. They finish independently.
    pub async fn into_listener(self) -> Result<TcpListener, crate::Error> {
        self.cancel.cancel();
        self.handle
            .await
            .map_err(|e| crate::Error::Io(std::io::Error::other(e)))
    }
}

async fn accept_loop(
    listener: TcpListener,
    metrics: Option<Arc<Registry>>,
    tls: Option<Tls>,
    cancel: CancellationToken,
) -> TcpListener {
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return listener,
            res = listener.accept() => match res {
                Ok((stream, remote_addr)) => {
                    let (metrics, tls) = (metrics.clone(), tls.clone());
                    tokio::spawn(async move {
                        let answer = async {
                            let stream = crate::tls::accept(tls.as_ref(), stream).await?;
                            answer_probe(stream, metrics.as_deref()).await
                        };
                        match tokio::time::timeout(PROBE_CONNECTION_TIMEOUT, answer).await {
                            Ok(Ok(())) => {}
                            Ok(Err(e)) => debug!(%remote_addr, error = %e, "startup probe connection error"),
                            Err(_) => debug!(%remote_addr, "startup probe connection timed out"),
                        }
                    });
                }
                Err(e) => {
                    // An accept error can be temporary, for example when the process has
                    // no free file descriptor. Wait a short time. Do not spin.
                    warn!(error = %e, "startup probe accept error");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }
}

async fn answer_probe<S>(mut stream: S, metrics: Option<&Registry>) -> std::io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut buf = [0u8; 4096];
    let mut filled = 0;
    loop {
        let n = stream.read(&mut buf[filled..]).await?;
        if n == 0 {
            break;
        }
        filled += n;
        if buf[..filled].windows(4).any(|w| w == b"\r\n\r\n") || filled == buf.len() {
            break;
        }
    }

    let head = String::from_utf8_lossy(&buf[..filled]);
    let mut request_line = head.lines().next().unwrap_or("").split_whitespace();
    let method = request_line.next().unwrap_or("");
    let path = request_line
        .next()
        .unwrap_or("")
        .split('?')
        .next()
        .unwrap_or("");

    match (method, path, metrics) {
        // The process is alive.
        ("GET", all_paths::API_V3_HEALTH | all_paths::API_PING, _) => {
            stream.write_all(OK_RESPONSE.as_bytes()).await?
        }
        ("GET", all_paths::API_METRICS, Some(registry)) => {
            stream.write_all(&metrics_response(registry)).await?
        }
        // `/ready` is here too: the node is not ready before the hand-over.
        _ => stream.write_all(UNAVAILABLE_RESPONSE.as_bytes()).await?,
    }
    stream.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    async fn request(addr: std::net::SocketAddr, raw: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(raw.as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
    }

    #[tokio::test]
    async fn health_paths_return_200_everything_else_503() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let probe = StartupProbe::spawn(listener, None, None);

        for path in ["/health", "/ping"] {
            let response = request(addr, &format!("GET {path} HTTP/1.1\r\nhost: x\r\n\r\n")).await;
            assert!(
                response.starts_with("HTTP/1.1 200 OK"),
                "{path}: {response}"
            );
            assert!(response.ends_with("OK"), "{path}: {response}");
        }

        // The node is alive, but it is not ready.
        let response = request(addr, "GET /ready HTTP/1.1\r\nhost: x\r\n\r\n").await;
        assert!(
            response.starts_with("HTTP/1.1 503 Service Unavailable"),
            "{response}"
        );
        assert!(response.ends_with(STARTING_MESSAGE), "{response}");
        assert!(response.contains("retry-after: 5"), "{response}");

        // `/metrics` stays unavailable when it needs authorization
        let response = request(addr, "GET /metrics HTTP/1.1\r\nhost: x\r\n\r\n").await;
        assert!(
            response.starts_with("HTTP/1.1 503 Service Unavailable"),
            "{response}"
        );

        let response = request(
            addr,
            "GET /api/v3/query_sql?q=x HTTP/1.1\r\nhost: x\r\n\r\n",
        )
        .await;
        assert!(
            response.starts_with("HTTP/1.1 503 Service Unavailable"),
            "{response}"
        );

        let response = request(addr, "POST /health HTTP/1.1\r\nhost: x\r\n\r\n").await;
        assert!(
            response.starts_with("HTTP/1.1 503 Service Unavailable"),
            "{response}"
        );

        // The removed v1 health path gets no special answer.
        let response = request(addr, "GET /api/v1/health HTTP/1.1\r\nhost: x\r\n\r\n").await;
        assert!(
            response.starts_with("HTTP/1.1 503 Service Unavailable"),
            "{response}"
        );

        // The hand-over returns the same socket.
        let listener = probe.into_listener().await.unwrap();
        assert_eq!(listener.local_addr().unwrap(), addr);
    }

    #[tokio::test]
    async fn metrics_served_from_registry_when_unauthenticated() {
        let registry = Arc::new(Registry::default());
        registry
            .register_metric::<metric::U64Gauge>("wal_replay_files_pending", "test")
            .recorder(&[])
            .set(42);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let probe = StartupProbe::spawn(listener, Some(registry), None);

        let response = request(addr, "GET /metrics HTTP/1.1\r\nhost: x\r\n\r\n").await;
        assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
        assert!(
            response.contains("wal_replay_files_pending 42"),
            "{response}"
        );
        assert!(response.ends_with("# EOF\n"), "{response}");

        // the rest of the API is still unavailable
        let response = request(
            addr,
            "GET /api/v3/query_sql?q=x HTTP/1.1\r\nhost: x\r\n\r\n",
        )
        .await;
        assert!(
            response.starts_with("HTTP/1.1 503 Service Unavailable"),
            "{response}"
        );

        probe.into_listener().await.unwrap();
    }
}
