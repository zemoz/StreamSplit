//! RTMP ingest server: accepts one OBS publisher, enforces the ingest key and
//! optional IP allowlist, feeds demuxed media to the engine. RTMP only, no TLS.

use crate::config::ip_allowed;
use crate::engine::Engine;
use anyhow::{anyhow, bail, Context, Result};
use rml_rtmp::handshake::{Handshake, HandshakeProcessResult, PeerType};
use rml_rtmp::sessions::{
    ServerSession, ServerSessionConfig, ServerSessionEvent, ServerSessionResult,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

/// Idle read timeout: drop a connection that stalls this long so it
/// can't tie up a task indefinitely.
const IDLE_TIMEOUT: Duration = Duration::from_secs(10);

/// Cap on concurrent ingest connections; over-cap ones close at
/// once, no queuing.
const MAX_CONNECTIONS: usize = 100;

pub async fn serve(engine: Arc<Engine>, bind: &str, port: u16) -> Result<()> {
    let listener = TcpListener::bind((bind, port))
        .await
        .with_context(|| format!("binding RTMP ingest on {bind}:{port}"))?;
    tracing::info!("RTMP ingest listening on {bind}:{port}");
    let limit = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let (socket, addr) = match listener.accept().await {
            Ok(x) => x,
            Err(e) => {
                tracing::warn!("ingest accept error: {e}");
                continue;
            }
        };
        // Over-cap: drop the socket without spawning. The task holds the permit
        // for the connection's lifetime.
        let permit = match Arc::clone(&limit).try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                tracing::warn!(peer = %addr, "ingest rejected: connection cap reached");
                drop(socket);
                continue;
            }
        };
        let engine = engine.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(e) = handle_connection(engine, socket, addr).await {
                tracing::info!(peer = %addr, "ingest connection ended: {e:#}");
            }
        });
    }
}

/// Read with an [`IDLE_TIMEOUT`] deadline; errors on timeout so the caller closes.
async fn read_idle(socket: &mut TcpStream, buf: &mut [u8], what: &str) -> Result<usize> {
    match tokio::time::timeout(IDLE_TIMEOUT, socket.read(buf)).await {
        Ok(res) => res.with_context(|| what.to_string()),
        Err(_) => bail!("idle read timeout ({what})"),
    }
}

async fn handle_connection(
    engine: Arc<Engine>,
    mut socket: TcpStream,
    addr: SocketAddr,
) -> Result<()> {
    // allowlist check before any RTMP work
    let allowed = engine
        .with_config(|c| !c.ingest.allowlist_enabled || ip_allowed(addr.ip(), &c.ingest.allowlist));
    if !allowed {
        tracing::warn!(peer = %addr, "ingest rejected: IP not in allowlist");
        return Ok(());
    }

    socket.set_nodelay(true).ok();

    // RTMP handshake
    let mut handshake = Handshake::new(PeerType::Server);
    let mut buf = vec![0u8; 16384];
    let leftover = loop {
        let n = read_idle(&mut socket, &mut buf, "handshake read").await?;
        if n == 0 {
            bail!("closed during handshake");
        }
        match handshake
            .process_bytes(&buf[..n])
            .map_err(|e| anyhow!("handshake: {e:?}"))?
        {
            HandshakeProcessResult::InProgress { response_bytes } => {
                if !response_bytes.is_empty() {
                    socket.write_all(&response_bytes).await?;
                }
            }
            HandshakeProcessResult::Completed {
                response_bytes,
                remaining_bytes,
            } => {
                if !response_bytes.is_empty() {
                    socket.write_all(&response_bytes).await?;
                }
                break remaining_bytes;
            }
        }
    };

    // RTMP session
    let config = ServerSessionConfig::new();
    let (mut session, initial) =
        ServerSession::new(config).map_err(|e| anyhow!("server session: {e:?}"))?;
    write_results(&mut socket, initial).await?;

    let mut conn = IngestConn {
        engine,
        addr,
        publishing: false,
        epoch: 0,
    };

    if !leftover.is_empty() {
        let results = session
            .handle_input(&leftover)
            .map_err(|e| anyhow!("session input: {e:?}"))?;
        if conn.dispatch(&mut session, &mut socket, results).await? {
            return conn.finish().await;
        }
    }

    loop {
        let n = read_idle(&mut socket, &mut buf, "ingest read").await?;
        if n == 0 {
            break;
        }
        let results = session
            .handle_input(&buf[..n])
            .map_err(|e| anyhow!("session input: {e:?}"))?;
        if conn.dispatch(&mut session, &mut socket, results).await? {
            break;
        }
    }
    conn.finish().await
}

struct IngestConn {
    engine: Arc<Engine>,
    addr: SocketAddr,
    publishing: bool,
    epoch: u64,
}

impl IngestConn {
    /// Process a batch of results; `Ok(true)` means publish finished, close.
    async fn dispatch(
        &mut self,
        session: &mut ServerSession,
        socket: &mut TcpStream,
        results: Vec<ServerSessionResult>,
    ) -> Result<bool> {
        for r in results {
            match r {
                ServerSessionResult::OutboundResponse(p) => {
                    socket.write_all(&p.bytes).await.context("write")?;
                }
                ServerSessionResult::RaisedEvent(ev) => {
                    if self.handle_event(session, socket, ev).await? {
                        return Ok(true);
                    }
                }
                ServerSessionResult::UnhandleableMessageReceived(_) => {}
            }
        }
        Ok(false)
    }

    async fn handle_event(
        &mut self,
        session: &mut ServerSession,
        socket: &mut TcpStream,
        ev: ServerSessionEvent,
    ) -> Result<bool> {
        match ev {
            ServerSessionEvent::ConnectionRequested {
                request_id,
                app_name,
            } => {
                let want_app = self.engine.with_config(|c| c.ingest.app.clone());
                if app_name != want_app {
                    let res = session
                        .reject_request(
                            request_id,
                            "NetConnection.Connect.Rejected",
                            "unknown application",
                        )
                        .map_err(|e| anyhow!("reject: {e:?}"))?;
                    write_results(socket, res).await?;
                    bail!("rejected connect to app `{app_name}`");
                }
                let res = session
                    .accept_request(request_id)
                    .map_err(|e| anyhow!("accept: {e:?}"))?;
                write_results(socket, res).await?;
            }
            ServerSessionEvent::PublishStreamRequested {
                request_id,
                stream_key,
                ..
            } => {
                let want_key = self.engine.ingest_key();
                // constant-time compare: don't leak the key via timing (CWE-208)
                let key_ok =
                    !want_key.is_empty() && stream_key.as_bytes().ct_eq(want_key.as_bytes()).into();
                if !key_ok {
                    let res = session
                        .reject_request(
                            request_id,
                            "NetStream.Publish.Denied",
                            "invalid stream key",
                        )
                        .map_err(|e| anyhow!("reject: {e:?}"))?;
                    write_results(socket, res).await?;
                    bail!("rejected publish: bad stream key from {}", self.addr);
                }
                if self.engine.is_ingest_live() {
                    let res = session
                        .reject_request(
                            request_id,
                            "NetStream.Publish.BadName",
                            "already publishing",
                        )
                        .map_err(|e| anyhow!("reject: {e:?}"))?;
                    write_results(socket, res).await?;
                    bail!("rejected publish: another publisher is live");
                }
                let res = session
                    .accept_request(request_id)
                    .map_err(|e| anyhow!("accept: {e:?}"))?;
                write_results(socket, res).await?;
                self.publishing = true;
                self.epoch = self.engine.on_ingest_started(self.addr.to_string());
                tracing::info!(peer = %self.addr, "ingest live");
            }
            ServerSessionEvent::StreamMetadataChanged { metadata, .. } => {
                self.engine.feed_metadata(metadata);
            }
            ServerSessionEvent::VideoDataReceived {
                data, timestamp, ..
            } => {
                self.engine.feed_video(timestamp.value, data);
            }
            ServerSessionEvent::AudioDataReceived {
                data, timestamp, ..
            } => {
                self.engine.feed_audio(timestamp.value, data);
            }
            ServerSessionEvent::PublishStreamFinished { .. } => {
                return Ok(true);
            }
            _ => {}
        }
        Ok(false)
    }

    async fn finish(self) -> Result<()> {
        if self.publishing {
            tracing::info!(peer = %self.addr, "ingest publisher disconnected");
            self.engine.on_ingest_disconnected(self.epoch);
        }
        Ok(())
    }
}

async fn write_results(socket: &mut TcpStream, results: Vec<ServerSessionResult>) -> Result<()> {
    for r in results {
        if let ServerSessionResult::OutboundResponse(p) = r {
            socket.write_all(&p.bytes).await.context("write")?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A loopback TCP pair `(client, server)`.
    async fn tcp_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        (client, server)
    }

    /// Idle peer trips the read timeout. `start_paused` advances tokio's clock
    /// past `IDLE_TIMEOUT` so this is instant, not 10 real seconds.
    #[tokio::test(start_paused = true)]
    async fn read_idle_times_out_when_peer_is_silent() {
        let (_client, mut server) = tcp_pair().await;
        let mut buf = [0u8; 64];
        let err = read_idle(&mut server, &mut buf, "handshake read")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("idle read timeout"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn read_idle_returns_data_before_deadline() {
        let (mut client, mut server) = tcp_pair().await;
        client.write_all(b"hello").await.unwrap();
        let mut buf = [0u8; 64];
        let n = read_idle(&mut server, &mut buf, "ingest read")
            .await
            .unwrap();
        assert_eq!(&buf[..n], b"hello");
    }

    /// The cap refuses at capacity and recovers when a permit is freed.
    #[test]
    fn connection_cap_refuses_when_exhausted_and_recovers() {
        let limit = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        let permits: Vec<_> = (0..MAX_CONNECTIONS)
            .map(|_| Arc::clone(&limit).try_acquire_owned().unwrap())
            .collect();
        // at cap: next accept refused
        assert!(Arc::clone(&limit).try_acquire_owned().is_err());
        // freeing one permit frees one slot
        drop(permits.into_iter().next().unwrap());
        assert!(Arc::clone(&limit).try_acquire_owned().is_ok());
    }
}
