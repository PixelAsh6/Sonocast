//! Encrypted links: Noise XX handshakes over length-prefixed TCP frames.
//!
//! One suite everywhere (decision B): `Noise_XX_25519_ChaChaPoly_BLAKE2s`.
//! The remote static key doubles as the peer [`DeviceId`]; roster checks
//! happen at the session layer.

use snow::TransportState;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::identity::{Identity, NOISE_PARAMS};
use crate::model::{DeviceId, Msg};

/// Hard cap for one wire frame (noise message incl. 16-byte tag).
pub const MAX_FRAME: usize = 64 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum LinkError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("noise: {0}")]
    Noise(String),
    #[error("frame too large: {0}")]
    FrameTooLarge(usize),
    #[error("link closed")]
    Closed,
}

fn noise_err(e: snow::Error) -> LinkError {
    LinkError::Noise(e.to_string())
}

async fn write_frame<W: AsyncWriteExt + Unpin + Send>(
    w: &mut W,
    data: &[u8],
) -> std::io::Result<()> {
    w.write_all(&(data.len() as u32).to_be_bytes()).await?;
    w.write_all(data).await?;
    Ok(())
}

async fn read_frame<R: AsyncReadExt + Unpin + Send>(r: &mut R) -> std::io::Result<Vec<u8>> {
    let mut lenb = [0u8; 4];
    r.read_exact(&mut lenb).await?;
    let len = u32::from_be_bytes(lenb) as usize;
    if len > MAX_FRAME {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("frame too large: {len}"),
        ));
    }
    let mut out = vec![0u8; len];
    r.read_exact(&mut out).await?;
    Ok(out)
}

async fn run_handshake(
    mut stream: TcpStream,
    key: &[u8],
    initiator: bool,
) -> Result<(TransportState, OwnedReadHalf, OwnedWriteHalf, DeviceId), LinkError> {
    let params: snow::params::NoiseParams = NOISE_PARAMS
        .parse()
        .map_err(|e: snow::Error| LinkError::Noise(e.to_string()))?;
    let builder = snow::Builder::new(params);
    let mut hs = if initiator {
        builder
            .local_private_key(key)
            .map_err(noise_err)?
            .build_initiator()
    } else {
        builder
            .local_private_key(key)
            .map_err(noise_err)?
            .build_responder()
    }
    .map_err(noise_err)?;

    let mut out = vec![0u8; MAX_FRAME];
    let mut inbuf = vec![0u8; MAX_FRAME];
    loop {
        if hs.is_my_turn() {
            let n = hs.write_message(&[], &mut out).map_err(noise_err)?;
            write_frame(&mut stream, &out[..n]).await?;
        } else {
            let frame = read_frame(&mut stream).await?;
            hs.read_message(&frame, &mut inbuf).map_err(noise_err)?;
        }
        if hs.is_handshake_finished() {
            break;
        }
    }
    let remote = hs
        .get_remote_static()
        .map(|k| {
            let mut id = [0u8; 32];
            id.copy_from_slice(&k[..32]);
            DeviceId(id)
        })
        .ok_or_else(|| LinkError::Noise("no remote static key".into()))?;
    let transport = hs.into_transport_mode().map_err(noise_err)?;
    let (r, w) = stream.into_split();
    Ok((transport, r, w, remote))
}

/// An established, encrypted, message-framed link to one peer.
pub struct SecureLink {
    transport: TransportState,
    r: OwnedReadHalf,
    w: OwnedWriteHalf,
    peer: DeviceId,
}

impl SecureLink {
    /// Connect and handshake as the initiator.
    pub async fn dial(
        stream: TcpStream,
        identity: &Identity,
    ) -> Result<(SecureLink, DeviceId), LinkError> {
        let key = identity.private_bytes();
        let (transport, r, w, peer) = run_handshake(stream, key, true).await?;
        Ok((
            SecureLink {
                transport,
                r,
                w,
                peer,
            },
            peer,
        ))
    }

    /// Accept and handshake as the responder.
    pub async fn accept(
        stream: TcpStream,
        identity: &Identity,
    ) -> Result<(SecureLink, DeviceId), LinkError> {
        let key = identity.private_bytes();
        let (transport, r, w, peer) = run_handshake(stream, key, false).await?;
        Ok((
            SecureLink {
                transport,
                r,
                w,
                peer,
            },
            peer,
        ))
    }

    pub fn peer(&self) -> DeviceId {
        self.peer
    }

    pub async fn send(&mut self, msg: &Msg) -> Result<(), LinkError> {
        let plaintext = serde_json::to_vec(msg).map_err(|e| LinkError::Noise(e.to_string()))?;
        let mut out = vec![0u8; plaintext.len() + 64];
        let n = self
            .transport
            .write_message(&plaintext, &mut out)
            .map_err(noise_err)?;
        write_frame(&mut self.w, &out[..n])
            .await
            .map_err(LinkError::from)
    }

    /// Receive the next message. `Err(Closed)` on orderly EOF.
    pub async fn recv(&mut self) -> Result<Msg, LinkError> {
        let frame = match read_frame(&mut self.r).await {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Err(LinkError::Closed);
            }
            Err(e) => return Err(e.into()),
        };
        let mut plaintext = vec![0u8; frame.len()];
        let n = self
            .transport
            .read_message(&frame, &mut plaintext)
            .map_err(noise_err)?;
        let msg: Msg =
            serde_json::from_slice(&plaintext[..n]).map_err(|e| LinkError::Noise(e.to_string()))?;
        Ok(msg)
    }

    pub async fn shutdown(&mut self) {
        let _ = self.w.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::Identity;
    use std::sync::Arc;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn round_trip_over_loopback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let a = Arc::new(Identity::generate("a").unwrap());
        let b = Arc::new(Identity::generate("b").unwrap());

        let server = {
            let b = b.clone();
            tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                SecureLink::accept(stream, &b).await.unwrap()
            })
        };
        let stream = TcpStream::connect(addr).await.unwrap();
        let (mut client, peer_from_client) = SecureLink::dial(stream, &a).await.unwrap();
        let (mut server_link, peer_from_server) = server.await.unwrap();

        assert_eq!(peer_from_client, b.device_id());
        assert_eq!(peer_from_server, a.device_id());

        let msg = Msg::ClockPing { t0: 42 };
        client.send(&msg).await.unwrap();
        let got = server_link.recv().await.unwrap();
        match got {
            Msg::ClockPing { t0 } => assert_eq!(t0, 42),
            other => panic!("wrong message: {other:?}"),
        }

        let reply = Msg::Bye {
            reason: "done".into(),
        };
        server_link.send(&reply).await.unwrap();
        let got = client.recv().await.unwrap();
        match got {
            Msg::Bye { reason } => assert_eq!(reason, "done"),
            other => panic!("wrong message: {other:?}"),
        }
    }

    #[tokio::test]
    async fn many_messages_survive_tcp_fragmentation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let a = Arc::new(Identity::generate("a").unwrap());
        let b = Arc::new(Identity::generate("b").unwrap());

        let server = {
            let b = b.clone();
            tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                SecureLink::accept(stream, &b).await.unwrap()
            })
        };
        let stream = TcpStream::connect(addr).await.unwrap();
        let (mut client, _) = SecureLink::dial(stream, &a).await.unwrap();
        let (mut server_link, _) = server.await.unwrap();

        for i in 0..50u64 {
            client.send(&Msg::ClockPing { t0: i }).await.unwrap();
            client
                .send(&Msg::Bye {
                    reason: "y".repeat(1500),
                })
                .await
                .unwrap();
            match server_link.recv().await.unwrap() {
                Msg::ClockPing { t0 } => assert_eq!(t0, i),
                other => panic!("wrong message: {other:?}"),
            }
            match server_link.recv().await.unwrap() {
                Msg::Bye { reason } => assert_eq!(reason.len(), 1500),
                other => panic!("wrong message: {other:?}"),
            }
        }
    }
}
