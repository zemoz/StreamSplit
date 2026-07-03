//! Per-output relay task: connect to one platform, (re)publish the ingest,
//! prime late joins from the GOP cache, auto-reconnect with backoff. Failures
//! here never touch ingest or other outputs.

use crate::media::{GopCache, MediaKind, MediaMessage};
use crate::net::{self, RtmpUrl};
use crate::status::OutputMetrics;
use anyhow::{anyhow, bail, Context, Result};
use rml_rtmp::handshake::{Handshake, HandshakeProcessResult, PeerType};
use rml_rtmp::sessions::{
    ClientSession, ClientSessionConfig, ClientSessionEvent, ClientSessionResult, PublishRequestType,
};
use rml_rtmp::time::RtmpTimestamp;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{broadcast, oneshot};
use tokio_rustls::TlsConnector;

const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

pub struct OutputTaskParams {
    pub name: String,
    pub url: RtmpUrl,
    pub stream_key: String,
    pub connector: Arc<TlsConnector>,
    pub cache: Arc<Mutex<GopCache>>,
    pub tx: broadcast::Sender<Arc<MediaMessage>>,
    pub metrics: Arc<OutputMetrics>,
}

/// Result of one connect+relay attempt.
struct AttemptError {
    /// True if we reached publishing (resets backoff).
    connected: bool,
    err: anyhow::Error,
}

pub async fn run(params: OutputTaskParams, mut shutdown: oneshot::Receiver<()>) {
    let mut backoff = INITIAL_BACKOFF;
    loop {
        let attempt = tokio::select! {
            biased;
            _ = &mut shutdown => break,
            r = attempt(&params) => r,
        };

        match attempt {
            Ok(()) => break, // ingest stopped; engine tears us down
            Err(AttemptError { connected, err }) => {
                params
                    .metrics
                    .set_state(crate::status::OutputState::Retrying);
                params.metrics.clear_live();
                params.metrics.set_error(format!("{err:#}"));
                tracing::warn!(output = %params.name, "output error: {err:#}");
                if connected {
                    backoff = INITIAL_BACKOFF;
                }
            }
        }

        params.metrics.inc_reconnects();
        tokio::select! {
            biased;
            _ = &mut shutdown => break,
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
    params.metrics.clear_live();
}

async fn attempt(params: &OutputTaskParams) -> std::result::Result<(), AttemptError> {
    params
        .metrics
        .set_state(crate::status::OutputState::Connecting);
    let connected = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let c2 = connected.clone();
    let res = connect_and_relay(params, &c2).await;
    res.map_err(|err| AttemptError {
        connected: connected.load(std::sync::atomic::Ordering::Relaxed),
        err,
    })
}

async fn connect_and_relay(
    params: &OutputTaskParams,
    connected: &std::sync::atomic::AtomicBool,
) -> Result<()> {
    let stream = net::connect(&params.url, &params.connector)
        .await
        .context("connecting to destination")?;
    let (mut rd, mut wr) = tokio::io::split(stream);

    // RTMP handshake
    let mut handshake = Handshake::new(PeerType::Client);
    let p0p1 = handshake
        .generate_outbound_p0_and_p1()
        .map_err(|e| anyhow!("handshake start: {e:?}"))?;
    wr.write_all(&p0p1).await.context("write handshake")?;

    let mut buf = vec![0u8; 8192];
    let leftover = loop {
        let n = rd.read(&mut buf).await.context("handshake read")?;
        if n == 0 {
            bail!("connection closed during handshake");
        }
        match handshake
            .process_bytes(&buf[..n])
            .map_err(|e| anyhow!("handshake: {e:?}"))?
        {
            HandshakeProcessResult::InProgress { response_bytes } => {
                if !response_bytes.is_empty() {
                    wr.write_all(&response_bytes).await.context("handshake")?;
                }
            }
            HandshakeProcessResult::Completed {
                response_bytes,
                remaining_bytes,
            } => {
                if !response_bytes.is_empty() {
                    wr.write_all(&response_bytes).await.context("handshake")?;
                }
                break remaining_bytes;
            }
        }
    };

    // RTMP session: connect + publish
    let cfg = ClientSessionConfig {
        flash_version: "FMLE/3.0 (compatible; StreamSplit)".to_string(),
        playback_buffer_length_ms: 0,
        window_ack_size: 2_500_000,
        chunk_size: 4096,
        tc_url: Some(params.url.tc_url.clone()),
    };
    let (mut session, initial) =
        ClientSession::new(cfg).map_err(|e| anyhow!("client session: {e:?}"))?;
    write_results(&mut wr, initial).await?;

    // leftover handshake bytes, then connect
    if !leftover.is_empty() {
        let results = session
            .handle_input(&leftover)
            .map_err(|e| anyhow!("session input: {e:?}"))?;
        write_results(&mut wr, results).await?;
    }
    let connect_req = session
        .request_connection(params.url.app.clone())
        .map_err(|e| anyhow!("connect request: {e:?}"))?;
    write_results(&mut wr, vec![connect_req]).await?;
    pump_until(&mut rd, &mut wr, &mut session, &mut buf, Await::Connect).await?;

    let publish_req = session
        .request_publishing(params.stream_key.clone(), PublishRequestType::Live)
        .map_err(|e| anyhow!("publish request: {e:?}"))?;
    write_results(&mut wr, vec![publish_req]).await?;
    pump_until(&mut rd, &mut wr, &mut session, &mut buf, Await::Publish).await?;

    connected.store(true, std::sync::atomic::Ordering::Relaxed);
    params.metrics.mark_live();
    params.metrics.set_error(String::new());
    tracing::info!(output = %params.name, "publishing to {}", params.url.tc_url);

    // Subscribe BEFORE snapshotting so no message is missed; seq de-dups the
    // overlap for a clean keyframe-aligned start.
    let mut rx = params.tx.subscribe();
    let snapshot = params.cache.lock().unwrap().snapshot();
    let up_to = snapshot.up_to_seq;

    if let Some(md) = &snapshot.metadata {
        let r = session
            .publish_metadata(md)
            .map_err(|e| anyhow!("metadata: {e:?}"))?;
        write_results(&mut wr, vec![r]).await?;
    }
    if let Some(vh) = &snapshot.video_seq_header {
        send_media(&mut session, &mut wr, vh, &params.metrics).await?;
    }
    if let Some(ah) = &snapshot.audio_seq_header {
        send_media(&mut session, &mut wr, ah, &params.metrics).await?;
    }
    let mut waiting_keyframe = snapshot.gop.is_empty();
    for frame in &snapshot.gop {
        send_media(&mut session, &mut wr, frame, &params.metrics).await?;
    }

    relay(
        &mut rd,
        &mut wr,
        &mut session,
        &mut buf,
        &mut rx,
        up_to,
        &mut waiting_keyframe,
        &params.metrics,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn relay<R, W>(
    rd: &mut R,
    wr: &mut W,
    session: &mut ClientSession,
    buf: &mut [u8],
    rx: &mut broadcast::Receiver<Arc<MediaMessage>>,
    up_to: u64,
    waiting_keyframe: &mut bool,
    metrics: &OutputMetrics,
) -> Result<()>
where
    R: AsyncReadExt + Unpin,
    W: AsyncWriteExt + Unpin,
{
    loop {
        tokio::select! {
            read = rd.read(buf) => {
                let n = read.context("output socket read")?;
                if n == 0 {
                    bail!("destination closed the connection");
                }
                let results = session
                    .handle_input(&buf[..n])
                    .map_err(|e| anyhow!("session input: {e:?}"))?;
                for r in results {
                    if let ClientSessionResult::OutboundResponse(p) = r {
                        wr.write_all(&p.bytes).await.context("write")?;
                    }
                }
            }
            recv = rx.recv() => {
                match recv {
                    Ok(msg) => {
                        if msg.seq <= up_to {
                            continue; // already sent in the prime
                        }
                        match &msg.kind {
                            MediaKind::Video { keyframe, seq_header } => {
                                if *seq_header {
                                    send_media(session, wr, &msg, metrics).await?;
                                } else if *waiting_keyframe {
                                    if *keyframe {
                                        *waiting_keyframe = false;
                                        send_media(session, wr, &msg, metrics).await?;
                                    } else {
                                        metrics.add_dropped(1);
                                    }
                                } else {
                                    send_media(session, wr, &msg, metrics).await?;
                                }
                            }
                            MediaKind::Audio => {
                                send_media(session, wr, &msg, metrics).await?;
                            }
                            MediaKind::Metadata(_) => {
                                send_media(session, wr, &msg, metrics).await?;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        // fell behind: drop to next keyframe to stay decodable
                        metrics.add_dropped(n);
                        *waiting_keyframe = true;
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        return Ok(()); // ingest stopped
                    }
                }
            }
        }
    }
}

async fn send_media<W>(
    session: &mut ClientSession,
    wr: &mut W,
    msg: &MediaMessage,
    metrics: &OutputMetrics,
) -> Result<()>
where
    W: AsyncWriteExt + Unpin,
{
    let ts = RtmpTimestamp::new(msg.timestamp);
    let result = match &msg.kind {
        MediaKind::Metadata(md) => session
            .publish_metadata(md)
            .map_err(|e| anyhow!("metadata: {e:?}"))?,
        MediaKind::Video { .. } => session
            .publish_video_data(msg.data.clone(), ts, false)
            .map_err(|e| anyhow!("video: {e:?}"))?,
        MediaKind::Audio => session
            .publish_audio_data(msg.data.clone(), ts, false)
            .map_err(|e| anyhow!("audio: {e:?}"))?,
    };
    if let ClientSessionResult::OutboundResponse(p) = result {
        let len = p.bytes.len() as u64;
        wr.write_all(&p.bytes).await.context("write media")?;
        metrics.add_bytes(len);
    }
    Ok(())
}

#[derive(PartialEq, Eq, Clone, Copy)]
enum Await {
    Connect,
    Publish,
}

/// Read+process until the awaited acceptance event, writing responses back out.
async fn pump_until<R, W>(
    rd: &mut R,
    wr: &mut W,
    session: &mut ClientSession,
    buf: &mut [u8],
    want: Await,
) -> Result<()>
where
    R: AsyncReadExt + Unpin,
    W: AsyncWriteExt + Unpin,
{
    loop {
        let n = rd.read(buf).await.context("session read")?;
        if n == 0 {
            bail!("connection closed before {} accepted", want.label());
        }
        let results = session
            .handle_input(&buf[..n])
            .map_err(|e| anyhow!("session input: {e:?}"))?;
        // IMPORTANT: drain the whole batch before returning. On accept, rml_rtmp
        // emits the acceptance event then a Set-Chunk-Size (having already
        // switched its serializer to it). Returning early skips Set-Chunk-Size
        // and desyncs chunk framing with the server.
        let mut done = false;
        for r in results {
            match r {
                ClientSessionResult::OutboundResponse(p) => {
                    wr.write_all(&p.bytes).await.context("write")?;
                }
                ClientSessionResult::RaisedEvent(ev) => match ev {
                    ClientSessionEvent::ConnectionRequestAccepted if want == Await::Connect => {
                        done = true;
                    }
                    ClientSessionEvent::ConnectionRequestRejected { description } => {
                        bail!("destination rejected connection: {description}");
                    }
                    ClientSessionEvent::PublishRequestAccepted if want == Await::Publish => {
                        done = true;
                    }
                    _ => {}
                },
                ClientSessionResult::UnhandleableMessageReceived(_) => {}
            }
        }
        if done {
            return Ok(());
        }
    }
}

impl Await {
    fn label(self) -> &'static str {
        match self {
            Await::Connect => "connect",
            Await::Publish => "publish",
        }
    }
}

async fn write_results<W>(wr: &mut W, results: Vec<ClientSessionResult>) -> Result<()>
where
    W: AsyncWriteExt + Unpin,
{
    for r in results {
        if let ClientSessionResult::OutboundResponse(p) = r {
            wr.write_all(&p.bytes).await.context("write")?;
        }
    }
    Ok(())
}
