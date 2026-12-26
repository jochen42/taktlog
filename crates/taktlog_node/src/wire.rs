//! The bytes on a connection between two nodes: with a secret, they are encrypted.
//!
//! All nodes of a cluster have the same secret. The protocol is Noise (`NNpsk0`): a node
//! without the secret cannot connect, read, or change a byte, and each connection has its own
//! keys. A connection starts with a clear part: the mode, and the ID of the node that connects.

use std::fmt;
use std::io;
use std::path::Path;
use std::sync::Arc;

use anyhow::Context;
use sha2::{Digest, Sha256};
use snow::{Builder, HandshakeState, TransportState};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PATTERN: &str = "Noise_NNpsk0_25519_ChaChaPoly_SHA256";
const CLEAR: [u8; 4] = *b"AFX0";
const SECURE: [u8; 4] = *b"AFX1";
/// The answer to a node with a different secret.
const REFUSED: [u8; 4] = *b"AFXE";
/// The largest frame of the protocol, and the bytes for its checksum.
const FRAME: usize = 65535;
const TAG: usize = 16;
/// A short secret can be found by trial.
const SHORTEST: usize = 32;

/// The secret of a cluster. The output for a log does not show it.
#[derive(Clone)]
pub struct Secret(Arc<[u8; 32]>);

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

impl Secret {
    pub fn new(text: &str) -> anyhow::Result<Self> {
        let text = text.trim();
        anyhow::ensure!(
            text.len() >= SHORTEST,
            "the secret of the cluster needs {SHORTEST} characters or more"
        );
        let digest = Sha256::new()
            .chain_update(b"taktlog node secret 1\0")
            .chain_update(text);
        Ok(Self(Arc::new(digest.finalize().into())))
    }

    pub fn from_file(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path);
        let text = text.with_context(|| format!("cannot read {}", path.display()))?;
        Self::new(&text).with_context(|| format!("the file {} is not valid", path.display()))
    }
}

/// A connection. It sends and receives exact numbers of bytes. After an error, or after a call
/// that did not end, the connection is not usable.
pub trait Stream: Send {
    fn read_exact(&mut self, bytes: &mut [u8]) -> impl Future<Output = io::Result<()>> + Send;
    fn write_all(&mut self, bytes: &[u8]) -> impl Future<Output = io::Result<()>> + Send;
}

impl Stream for TcpStream {
    async fn read_exact(&mut self, bytes: &mut [u8]) -> io::Result<()> {
        AsyncReadExt::read_exact(self, bytes).await.map(drop)
    }

    async fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        AsyncWriteExt::write_all(self, bytes).await
    }
}

/// A connection to a different node.
pub struct Wire {
    tcp: TcpStream,
    secure: Option<Box<Secure>>,
}

struct Secure {
    keys: TransportState,
    /// The content of the last frame, and the part of it that the caller has.
    content: Vec<u8>,
    used: usize,
    /// Encrypted bytes.
    frame: Vec<u8>,
}

fn broken(error: snow::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}

fn handshake(secret: &Secret, first: bool) -> io::Result<HandshakeState> {
    let pattern = PATTERN.parse().map_err(broken)?;
    let builder = Builder::new(pattern).psk(0, &secret.0).map_err(broken)?;
    let state = if first {
        builder.build_initiator()
    } else {
        builder.build_responder()
    };
    state.map_err(broken)
}

async fn send_step(tcp: &mut TcpStream, state: &mut HandshakeState) -> io::Result<()> {
    let mut frame = vec![0; FRAME];
    let length = state.write_message(&[], &mut frame).map_err(broken)?;
    tcp.write_u16(length as u16).await?;
    Stream::write_all(tcp, &frame[..length]).await
}

async fn receive_step(tcp: &mut TcpStream, state: &mut HandshakeState) -> io::Result<()> {
    let mut frame = vec![0; tcp.read_u16().await? as usize];
    Stream::read_exact(tcp, &mut frame).await?;
    state.read_message(&frame, &mut []).map_err(broken)?;
    Ok(())
}

impl Wire {
    fn new(tcp: TcpStream, state: Option<HandshakeState>) -> io::Result<Self> {
        let secure = |state: HandshakeState| {
            io::Result::Ok(Box::new(Secure {
                keys: state.into_transport_mode().map_err(broken)?,
                content: Vec::new(),
                used: 0,
                frame: Vec::new(),
            }))
        };
        Ok(Self {
            tcp,
            secure: state.map(secure).transpose()?,
        })
    }

    /// The side of the node `from`, which opened the connection.
    pub async fn connect(
        mut tcp: TcpStream,
        from: u64,
        secret: Option<&Secret>,
    ) -> io::Result<Self> {
        let mode = if secret.is_some() { SECURE } else { CLEAR };
        let mut start = mode.to_vec();
        start.extend(from.to_be_bytes());
        Stream::write_all(&mut tcp, &start).await?;
        let mut state = secret.map(|secret| handshake(secret, true)).transpose()?;
        if let Some(state) = &mut state {
            send_step(&mut tcp, state).await?;
        }
        let mut answer = [0; 4];
        Stream::read_exact(&mut tcp, &mut answer).await?;
        if answer != mode {
            return Err(io::Error::other(match answer {
                REFUSED => "the other node has a different secret of the cluster",
                CLEAR => "the other node has no secret of the cluster, and this node has one",
                SECURE => "the other node has a secret of the cluster, and this node has none",
                _ => "the address is not the address of a node",
            }));
        }
        if let Some(state) = &mut state {
            receive_step(&mut tcp, state).await?;
        }
        Self::new(tcp, state)
    }

    /// The side of the node that accepted the connection. Returns the ID that the other node
    /// says that it has.
    pub async fn accept(
        mut tcp: TcpStream,
        secret: Option<&Secret>,
    ) -> Result<(Self, u64), (Option<u64>, io::Error)> {
        let mut start = [0; 12];
        let read = Stream::read_exact(&mut tcp, &mut start).await;
        read.map_err(|error| (None, error))?;
        let from = u64::from_be_bytes(start[4..].try_into().expect("8 bytes"));
        let accept = async {
            let mode = if secret.is_some() { SECURE } else { CLEAR };
            if start[..4] != mode {
                Stream::write_all(&mut tcp, &mode).await?;
                return Err(io::Error::other(match start[..4].try_into() {
                    Ok(CLEAR) => "the other node has no secret of the cluster",
                    Ok(SECURE) => "this node has no secret of the cluster",
                    _ => "the client is not a node",
                }));
            }
            let mut state = secret.map(|secret| handshake(secret, false)).transpose()?;
            if let Some(state) = &mut state
                && let Err(error) = receive_step(&mut tcp, state).await
            {
                if error.kind() == io::ErrorKind::InvalidData {
                    Stream::write_all(&mut tcp, &REFUSED).await?;
                    let text = "the other node has a different secret of the cluster";
                    return Err(io::Error::other(text));
                }
                return Err(error);
            }
            Stream::write_all(&mut tcp, &mode).await?;
            if let Some(state) = &mut state {
                send_step(&mut tcp, state).await?;
            }
            Self::new(tcp, state)
        };
        let wire = accept.await.map_err(|error| (Some(from), error))?;
        Ok((wire, from))
    }

    /// False if there is something to read, or if the other side closed the connection. The
    /// check can take a byte, thus the connection is then not usable.
    pub fn is_quiet(&self) -> bool {
        let left = (self.secure.as_ref()).is_some_and(|secure| secure.used < secure.content.len());
        !left
            && matches!(self.tcp.try_read(&mut [0]),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock)
    }
}

impl Stream for Wire {
    async fn read_exact(&mut self, mut bytes: &mut [u8]) -> io::Result<()> {
        let Some(secure) = &mut self.secure else {
            return Stream::read_exact(&mut self.tcp, bytes).await;
        };
        while !bytes.is_empty() {
            if secure.used == secure.content.len() {
                let length = self.tcp.read_u16().await? as usize;
                secure.frame.resize(length, 0);
                Stream::read_exact(&mut self.tcp, &mut secure.frame).await?;
                secure.content.resize(length, 0);
                let read = (secure.keys).read_message(&secure.frame, &mut secure.content);
                secure.content.truncate(read.map_err(broken)?);
                secure.used = 0;
                continue;
            }
            let content = &secure.content[secure.used..];
            let (now, later) = bytes.split_at_mut(content.len().min(bytes.len()));
            now.copy_from_slice(&content[..now.len()]);
            secure.used += now.len();
            bytes = later;
        }
        Ok(())
    }

    async fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        let Some(secure) = &mut self.secure else {
            return Stream::write_all(&mut self.tcp, bytes).await;
        };
        for part in bytes.chunks(FRAME - TAG) {
            secure.frame.resize(2 + part.len() + TAG, 0);
            let written = secure.keys.write_message(part, &mut secure.frame[2..]);
            let length = written.map_err(broken)?;
            secure.frame[..2].copy_from_slice(&(length as u16).to_be_bytes());
            Stream::write_all(&mut self.tcp, &secure.frame[..2 + length]).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    fn secret(letter: &str) -> Secret {
        Secret::new(&letter.repeat(32)).unwrap()
    }

    /// Connects two sides over TCP.
    async fn pair(
        client: Option<Secret>,
        server: Option<Secret>,
    ) -> (io::Result<Wire>, Result<Wire, String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let connect = async {
            let tcp = TcpStream::connect(address).await?;
            Wire::connect(tcp, 7, client.as_ref()).await
        };
        let accept = async {
            let (tcp, _) = listener.accept().await.unwrap();
            match Wire::accept(tcp, server.as_ref()).await {
                Ok((wire, from)) => {
                    assert_eq!(from, 7);
                    Ok(wire)
                }
                Err((from, error)) => {
                    assert_eq!(from, Some(7));
                    Err(error.to_string())
                }
            }
        };
        tokio::join!(connect, accept)
    }

    #[tokio::test]
    async fn the_bytes_arrive_in_both_directions() {
        for secret in [None, Some(secret("a"))] {
            let (client, server) = pair(secret.clone(), secret).await;
            let (mut client, mut server) = (client.unwrap(), server.unwrap());
            // More than one frame, and parts that do not match the frames.
            let sent: Vec<u8> = (0..300_000_u32).map(|i| (i % 251) as u8).collect();
            let copy = sent.clone();
            let echo = tokio::spawn(async move {
                let mut bytes = vec![0; copy.len()];
                for part in bytes.chunks_mut(70_001) {
                    server.read_exact(part).await.unwrap();
                }
                assert_eq!(bytes, copy);
                server.write_all(&bytes[..5]).await.unwrap();
                server
            });
            for part in sent.chunks(99_999) {
                client.write_all(part).await.unwrap();
            }
            let mut answer = [0; 3];
            client.read_exact(&mut answer).await.unwrap();
            assert_eq!(answer, sent[..3]);
            client.read_exact(&mut answer[..2]).await.unwrap();
            assert!(client.is_quiet());
            // One byte is left.
            echo.await.unwrap().write_all(b"ab").await.unwrap();
            client.read_exact(&mut answer[..1]).await.unwrap();
            assert!(!client.is_quiet());
        }
    }

    #[tokio::test]
    async fn a_node_with_a_different_secret_gets_a_clear_error() {
        for (client, server, text) in [
            (Some(secret("a")), Some(secret("b")), "a different secret"),
            (Some(secret("a")), None, "has no secret"),
            (None, Some(secret("b")), "this node has none"),
        ] {
            let (client, server) = pair(client, server).await;
            let error = client.err().expect("no connection").to_string();
            assert!(error.contains(text), "{error}");
            assert!(server.err().expect("no connection").contains("secret"));
        }
    }

    /// Without the secret, a changed or repeated frame is an error.
    #[tokio::test]
    async fn a_changed_byte_is_an_error() {
        let (client, server) = pair(Some(secret("a")), Some(secret("a"))).await;
        let (mut client, mut server) = (client.unwrap(), server.unwrap());
        let secure = client.secure.as_mut().unwrap();
        let mut frame = vec![0; 100];
        let length = secure.keys.write_message(b"rows", &mut frame).unwrap();
        assert!(!frame[..length].windows(4).any(|part| part == b"rows"));
        frame[2] ^= 1;
        client.tcp.write_u16(length as u16).await.unwrap();
        Stream::write_all(&mut client.tcp, &frame[..length])
            .await
            .unwrap();
        let error = server.read_exact(&mut [0; 4]).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    /// The speed of one connection. Use `--profile measure`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "a measurement"]
    async fn measure_the_speed() {
        for (name, secret) in [("clear", None), ("encrypted", Some(secret("a")))] {
            let (client, server) = pair(secret.clone(), secret).await;
            let (mut client, mut server) = (client.unwrap(), server.unwrap());
            const PART: usize = 4 << 20;
            let count = 100;
            let start = std::time::Instant::now();
            let reader = tokio::spawn(async move {
                let mut bytes = vec![0; PART];
                for _ in 0..count {
                    server.read_exact(&mut bytes).await.unwrap();
                }
            });
            let bytes = vec![7; PART];
            for _ in 0..count {
                client.write_all(&bytes).await.unwrap();
            }
            reader.await.unwrap();
            let speed = (PART * count) as f64 / start.elapsed().as_secs_f64() / 1e6;
            println!("{name}: {speed:.0} MB/s");
        }
    }

    #[test]
    fn a_short_secret_is_refused_and_the_log_does_not_show_it() {
        assert!(Secret::new("short").is_err());
        assert!(!format!("{:?}", secret("a")).contains("aaaa"));
    }
}
