//! E2E test harness: a real RTMP publisher (OBS stand-in) and a mock RTMP sink
//! (platform stand-in), both over loopback via `rml_rtmp`. Wiring
//! `publisher -> ingest -> engine -> output -> sink` exercises the full pipeline.

#![allow(dead_code)]

use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use rml_rtmp::handshake::{Handshake, HandshakeProcessResult, PeerType};
use rml_rtmp::sessions::{
    ClientSession, ClientSessionConfig, ClientSessionEvent, ClientSessionResult,
    PublishRequestType, ServerSession, ServerSessionConfig, ServerSessionEvent,
    ServerSessionResult, StreamMetadata,
};
use rml_rtmp::time::RtmpTimestamp;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

/// A free loopback port (bind `:0`, release). Small race before re-bind, fine
/// for loopback tests.
pub async fn free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    l.local_addr().unwrap().port()
}

/// Poll until something is accepting connections on `127.0.0.1:port`.
pub async fn wait_until_listening(port: u16) {
    for _ in 0..200 {
        if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("nothing started listening on port {port}");
}

// Mock RTMP sink (the "platform").

/// Counters the sink updates as it receives a relayed stream.
#[derive(Default)]
pub struct SinkStats {
    pub connections: AtomicUsize,
    pub connected: AtomicBool,
    pub got_metadata: AtomicBool,
    pub video_keyframes: AtomicUsize,
    pub video_seq_headers: AtomicUsize,
    pub video_frames: AtomicUsize,
    pub audio_packets: AtomicUsize,
}

pub struct Sink {
    pub stats: SinkStats,
    notify: Notify,
}

impl Sink {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            stats: SinkStats::default(),
            notify: Notify::new(),
        })
    }

    fn bump(&self) {
        self.notify.notify_waiters();
    }

    /// Wait until at least one video keyframe has been relayed through.
    pub async fn wait_for_keyframe(&self) {
        loop {
            if self.stats.video_keyframes.load(Ordering::SeqCst) >= 1 {
                return;
            }
            // register then re-check to avoid a race
            let fut = self.notify.notified();
            if self.stats.video_keyframes.load(Ordering::SeqCst) >= 1 {
                return;
            }
            fut.await;
        }
    }
}

/// Mock sink: accept one publisher, accept connect+publish, tally its media.
pub async fn run_sink(listener: TcpListener, sink: Arc<Sink>) -> Result<()> {
    let (socket, _addr) = listener.accept().await.context("sink accept")?;
    sink.stats.connections.fetch_add(1, Ordering::SeqCst);
    serve_one(socket, &sink, None).await
}

/// Sink that drops after `drop_after` video frames then re-accepts, forcing the
/// output to reconnect.
pub async fn run_flaky_sink(
    listener: TcpListener,
    sink: Arc<Sink>,
    drop_after: usize,
) -> Result<()> {
    loop {
        let (socket, _addr) = listener.accept().await.context("sink accept")?;
        sink.stats.connections.fetch_add(1, Ordering::SeqCst);
        // ignore errors: we tear the socket down on purpose
        let _ = serve_one(socket, &sink, Some(drop_after)).await;
    }
}

/// Sink that handshakes then rejects `connect`, failing the output's connect.
pub async fn run_rejecting_sink(listener: TcpListener) -> Result<()> {
    let (mut socket, _addr) = listener.accept().await.context("sink accept")?;
    socket.set_nodelay(true).ok();
    let leftover = server_handshake(&mut socket).await?;
    let (mut session, initial) =
        ServerSession::new(ServerSessionConfig::new()).map_err(|e| anyhow!("session: {e:?}"))?;
    write_server(&mut socket, initial).await?;

    let mut buf = vec![0u8; 16384];
    let mut pending = leftover;
    loop {
        if pending.is_empty() {
            let n = socket.read(&mut buf).await?;
            if n == 0 {
                return Ok(());
            }
            pending = buf[..n].to_vec();
        }
        let results = session
            .handle_input(&pending)
            .map_err(|e| anyhow!("input: {e:?}"))?;
        pending.clear();
        for r in results {
            match r {
                ServerSessionResult::OutboundResponse(p) => socket.write_all(&p.bytes).await?,
                ServerSessionResult::RaisedEvent(ServerSessionEvent::ConnectionRequested {
                    request_id,
                    ..
                }) => {
                    let res = session
                        .reject_request(request_id, "NetConnection.Connect.Rejected", "nope")
                        .map_err(|e| anyhow!("reject: {e:?}"))?;
                    write_server(&mut socket, res).await?;
                    return Ok(());
                }
                _ => {}
            }
        }
    }
}

async fn server_handshake(socket: &mut TcpStream) -> Result<Vec<u8>> {
    socket.set_nodelay(true).ok();
    let mut handshake = Handshake::new(PeerType::Server);
    let mut buf = vec![0u8; 16384];
    loop {
        let n = socket.read(&mut buf).await.context("sink handshake read")?;
        if n == 0 {
            bail!("sink: closed during handshake");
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
                return Ok(remaining_bytes);
            }
        }
    }
}

/// Serve one connection; if `drop_after` is set, close after that many frames.
async fn serve_one(
    mut socket: TcpStream,
    sink: &Arc<Sink>,
    drop_after: Option<usize>,
) -> Result<()> {
    let leftover = server_handshake(&mut socket).await?;
    let (mut session, initial) =
        ServerSession::new(ServerSessionConfig::new()).map_err(|e| anyhow!("session: {e:?}"))?;
    write_server(&mut socket, initial).await?;

    let mut frames_this_conn = 0usize;
    let mut buf = vec![0u8; 16384];

    if !leftover.is_empty() {
        let results = session
            .handle_input(&leftover)
            .map_err(|e| anyhow!("input: {e:?}"))?;
        frames_this_conn += handle_sink_results(&mut session, &mut socket, sink, results).await?;
    }

    loop {
        if let Some(limit) = drop_after {
            if frames_this_conn >= limit {
                return Ok(()); // drop the connection on purpose
            }
        }
        let n = socket.read(&mut buf).await.context("sink read")?;
        if n == 0 {
            break;
        }
        let results = session
            .handle_input(&buf[..n])
            .map_err(|e| anyhow!("input: {e:?}"))?;
        frames_this_conn += handle_sink_results(&mut session, &mut socket, sink, results).await?;
    }
    Ok(())
}

/// Process one batch of session results; returns how many video frames it saw.
async fn handle_sink_results(
    session: &mut ServerSession,
    socket: &mut TcpStream,
    sink: &Arc<Sink>,
    results: Vec<ServerSessionResult>,
) -> Result<usize> {
    let mut video_frames = 0usize;
    for r in results {
        match r {
            ServerSessionResult::OutboundResponse(p) => socket.write_all(&p.bytes).await?,
            ServerSessionResult::RaisedEvent(ev) => match ev {
                ServerSessionEvent::ConnectionRequested { request_id, .. } => {
                    let res = session
                        .accept_request(request_id)
                        .map_err(|e| anyhow!("accept connect: {e:?}"))?;
                    write_server(socket, res).await?;
                }
                ServerSessionEvent::PublishStreamRequested { request_id, .. } => {
                    let res = session
                        .accept_request(request_id)
                        .map_err(|e| anyhow!("accept publish: {e:?}"))?;
                    write_server(socket, res).await?;
                    sink.stats.connected.store(true, Ordering::SeqCst);
                    sink.bump();
                }
                ServerSessionEvent::StreamMetadataChanged { .. } => {
                    sink.stats.got_metadata.store(true, Ordering::SeqCst);
                    sink.bump();
                }
                ServerSessionEvent::VideoDataReceived { data, .. } => {
                    let b0 = data.first().copied().unwrap_or(0);
                    let is_seq_header = if b0 & 0x80 != 0 {
                        (b0 & 0x0f) == 0
                    } else {
                        (b0 & 0x0f == 7 || b0 & 0x0f == 12) && data.get(1) == Some(&0)
                    };
                    let is_keyframe = ((b0 >> 4) & 0x07) == 1;
                    if is_seq_header {
                        sink.stats.video_seq_headers.fetch_add(1, Ordering::SeqCst);
                    } else if is_keyframe {
                        sink.stats.video_keyframes.fetch_add(1, Ordering::SeqCst);
                    }
                    sink.stats.video_frames.fetch_add(1, Ordering::SeqCst);
                    video_frames += 1;
                    sink.bump();
                }
                ServerSessionEvent::AudioDataReceived { .. } => {
                    sink.stats.audio_packets.fetch_add(1, Ordering::SeqCst);
                    sink.bump();
                }
                _ => {}
            },
            ServerSessionResult::UnhandleableMessageReceived(_) => {}
        }
    }
    Ok(video_frames)
}

async fn write_server(socket: &mut TcpStream, results: Vec<ServerSessionResult>) -> Result<()> {
    for r in results {
        if let ServerSessionResult::OutboundResponse(p) = r {
            socket.write_all(&p.bytes).await?;
        }
    }
    Ok(())
}

// RTMP publisher (OBS stand-in).

/// Outcome of connect + publish against an ingest server.
#[derive(Debug, PartialEq, Eq)]
pub enum PublishOutcome {
    /// Publishing accepted (streamed until `stop`).
    Published,
    /// Server rejected `connect` (wrong app, etc.).
    ConnectRejected,
    /// Server rejected `publish` (bad key, duplicate, etc.).
    PublishRejected,
    /// Closed before then (e.g. IP allowlist).
    Closed,
}

/// A read error that means "the peer went away" rather than a real fault.
/// Windows reports an abortive close (RST) as ConnectionAborted/Reset where
/// Linux would give a clean EOF; both should be treated as the peer closing.
fn is_disconnect(e: &std::io::Error) -> bool {
    use std::io::ErrorKind::{BrokenPipe, ConnectionAborted, ConnectionReset, UnexpectedEof};
    matches!(
        e.kind(),
        ConnectionReset | ConnectionAborted | BrokenPipe | UnexpectedEof
    )
}

/// Connect and publish `app`/`key`. If accepted, stream synthetic media
/// (headers, keyframe, then inter-frames + audio) until `stop`. Returns the
/// server's decision.
pub async fn publish(
    host: &str,
    port: u16,
    app: &str,
    key: &str,
    stop: Arc<AtomicBool>,
) -> Result<PublishOutcome> {
    let tcp = TcpStream::connect((host, port)).await.context("connect")?;
    tcp.set_nodelay(true).ok();
    let (mut rd, mut wr) = tokio::io::split(tcp);

    // client handshake
    let mut handshake = Handshake::new(PeerType::Client);
    let p0p1 = handshake
        .generate_outbound_p0_and_p1()
        .map_err(|e| anyhow!("handshake start: {e:?}"))?;
    wr.write_all(&p0p1).await?;
    let mut buf = vec![0u8; 8192];
    let leftover = loop {
        // A server that drops us before RTMP (e.g. IP allowlist) surfaces as a
        // clean EOF (`Ok(0)`) on Linux, but as an abortive close on Windows: we
        // already wrote p0p1, so the peer's close arrives as an RST and `read`
        // errors with ConnectionAborted/Reset (os error 10053) instead of EOF.
        // Treat both as `Closed`, matching how `pump` handles read errors below.
        let n = match rd.read(&mut buf).await {
            Ok(n) => n,
            Err(e) if is_disconnect(&e) => return Ok(PublishOutcome::Closed),
            Err(e) => return Err(e).context("handshake read"),
        };
        if n == 0 {
            return Ok(PublishOutcome::Closed);
        }
        match handshake
            .process_bytes(&buf[..n])
            .map_err(|e| anyhow!("handshake: {e:?}"))?
        {
            HandshakeProcessResult::InProgress { response_bytes } => {
                if !response_bytes.is_empty() {
                    wr.write_all(&response_bytes).await?;
                }
            }
            HandshakeProcessResult::Completed {
                response_bytes,
                remaining_bytes,
            } => {
                if !response_bytes.is_empty() {
                    wr.write_all(&response_bytes).await?;
                }
                break remaining_bytes;
            }
        }
    };

    let cfg = ClientSessionConfig {
        flash_version: "FMLE/3.0 (compatible; e2e-test)".to_string(),
        playback_buffer_length_ms: 0,
        window_ack_size: 2_500_000,
        chunk_size: 4096,
        tc_url: Some(format!("rtmp://{host}:{port}/{app}")),
    };
    let (mut session, initial) =
        ClientSession::new(cfg).map_err(|e| anyhow!("client session: {e:?}"))?;
    write_client(&mut wr, initial).await?;
    if !leftover.is_empty() {
        let results = session
            .handle_input(&leftover)
            .map_err(|e| anyhow!("input: {e:?}"))?;
        write_client(&mut wr, results).await?;
    }

    // connect
    let req = session
        .request_connection(app.to_string())
        .map_err(|e| anyhow!("connect req: {e:?}"))?;
    write_client(&mut wr, vec![req]).await?;
    match pump(&mut rd, &mut wr, &mut session, &mut buf, Await::Connect).await? {
        Decision::Accepted => {}
        Decision::Rejected => return Ok(PublishOutcome::ConnectRejected),
        Decision::Closed => return Ok(PublishOutcome::Closed),
    }

    // publish
    let req = session
        .request_publishing(key.to_string(), PublishRequestType::Live)
        .map_err(|e| anyhow!("publish req: {e:?}"))?;
    write_client(&mut wr, vec![req]).await?;
    match pump(&mut rd, &mut wr, &mut session, &mut buf, Await::Publish).await? {
        Decision::Accepted => {}
        Decision::Rejected => return Ok(PublishOutcome::PublishRejected),
        Decision::Closed => return Ok(PublishOutcome::Closed),
    }

    // stream a synthetic GOP, then keep it flowing
    let mut md = StreamMetadata::new();
    md.video_width = Some(1280);
    md.video_height = Some(720);
    md.video_frame_rate = Some(30.0);
    let r = session
        .publish_metadata(&md)
        .map_err(|e| anyhow!("md: {e:?}"))?;
    write_client(&mut wr, vec![r]).await?;

    // codec seq headers (AVC + AAC config)
    send_video(
        &mut session,
        &mut wr,
        0,
        Bytes::from_static(&[0x17, 0x00, 0, 0, 0, 1]),
    )
    .await?;
    send_audio(
        &mut session,
        &mut wr,
        0,
        Bytes::from_static(&[0xAF, 0x00, 0x12, 0x10]),
    )
    .await?;
    // anchoring keyframe
    send_video(
        &mut session,
        &mut wr,
        0,
        Bytes::from_static(&[0x17, 0x01, 0xAA, 0xBB]),
    )
    .await?;

    let mut ts: u32 = 33;
    for i in 0..600u32 {
        if stop.load(Ordering::SeqCst) {
            break;
        }
        // periodic keyframes, else inter-frames, plus audio
        if i % 30 == 0 {
            send_video(
                &mut session,
                &mut wr,
                ts,
                Bytes::from_static(&[0x17, 0x01, 1, 2, 3]),
            )
            .await?;
        } else {
            send_video(
                &mut session,
                &mut wr,
                ts,
                Bytes::from_static(&[0x27, 0x01, 4, 5]),
            )
            .await?;
        }
        send_audio(
            &mut session,
            &mut wr,
            ts,
            Bytes::from_static(&[0xAF, 0x01, 9, 9]),
        )
        .await?;
        ts += 33;
        // pace sends so acks drain and the socket stays healthy
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(PublishOutcome::Published)
}

async fn send_video<W: AsyncWriteExt + Unpin>(
    session: &mut ClientSession,
    wr: &mut W,
    ts: u32,
    data: Bytes,
) -> Result<()> {
    let r = session
        .publish_video_data(data, RtmpTimestamp::new(ts), false)
        .map_err(|e| anyhow!("video: {e:?}"))?;
    if let ClientSessionResult::OutboundResponse(p) = r {
        wr.write_all(&p.bytes).await?;
    }
    Ok(())
}

async fn send_audio<W: AsyncWriteExt + Unpin>(
    session: &mut ClientSession,
    wr: &mut W,
    ts: u32,
    data: Bytes,
) -> Result<()> {
    let r = session
        .publish_audio_data(data, RtmpTimestamp::new(ts), false)
        .map_err(|e| anyhow!("audio: {e:?}"))?;
    if let ClientSessionResult::OutboundResponse(p) = r {
        wr.write_all(&p.bytes).await?;
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Await {
    Connect,
    Publish,
}

enum Decision {
    Accepted,
    Rejected,
    Closed,
}

/// Read+process until the awaited request is accepted/rejected. Mirrors
/// `output.rs`'s whole-batch processing.
async fn pump<R, W>(
    rd: &mut R,
    wr: &mut W,
    session: &mut ClientSession,
    buf: &mut [u8],
    want: Await,
) -> Result<Decision>
where
    R: AsyncReadExt + Unpin,
    W: AsyncWriteExt + Unpin,
{
    loop {
        let n = match rd.read(buf).await {
            Ok(0) => return Ok(Decision::Closed),
            Ok(n) => n,
            Err(_) => return Ok(Decision::Closed),
        };
        let results = session
            .handle_input(&buf[..n])
            .map_err(|e| anyhow!("input: {e:?}"))?;
        let mut decision = None;
        for r in results {
            match r {
                ClientSessionResult::OutboundResponse(p) => {
                    wr.write_all(&p.bytes).await?;
                }
                ClientSessionResult::RaisedEvent(ev) => match ev {
                    ClientSessionEvent::ConnectionRequestAccepted if want == Await::Connect => {
                        decision = Some(Decision::Accepted);
                    }
                    ClientSessionEvent::ConnectionRequestRejected { .. } => {
                        decision = Some(Decision::Rejected);
                    }
                    ClientSessionEvent::PublishRequestAccepted if want == Await::Publish => {
                        decision = Some(Decision::Accepted);
                    }
                    // rml_rtmp surfaces a publish denial as an unhandleable
                    // non-`Start` `onStatus` (Denied/BadName).
                    ClientSessionEvent::UnhandleableOnStatusCode { .. } => {
                        decision = Some(Decision::Rejected);
                    }
                    _ => {}
                },
                ClientSessionResult::UnhandleableMessageReceived(_) => {}
            }
        }
        if let Some(d) = decision {
            return Ok(d);
        }
    }
}

async fn write_client<W: AsyncWriteExt + Unpin>(
    wr: &mut W,
    results: Vec<ClientSessionResult>,
) -> Result<()> {
    for r in results {
        if let ClientSessionResult::OutboundResponse(p) = r {
            wr.write_all(&p.bytes).await?;
        }
    }
    Ok(())
}
