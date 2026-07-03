//! Focused tests for `output::run`: drive the task against controlled sinks for
//! the paths the e2e test skips (auto-reconnect, connect-rejected).

mod common;

use bytes::Bytes;
use common::{free_port, run_flaky_sink, run_rejecting_sink, Sink};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use streamsplit::media::{GopCache, MediaMessage};
use streamsplit::net::{tls_connector, RtmpUrl};
use streamsplit::output::{run, OutputTaskParams};
use streamsplit::status::{OutputMetrics, OutputState};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, oneshot};

type Cache = Arc<Mutex<GopCache>>;
type Tx = broadcast::Sender<Arc<MediaMessage>>;

fn feed_video(cache: &Cache, tx: &Tx, ts: u32, data: Bytes) {
    let msg = cache.lock().unwrap().push_video(ts, data);
    let _ = tx.send(msg);
}

fn feed_audio(cache: &Cache, tx: &Tx, ts: u32, data: Bytes) {
    let msg = cache.lock().unwrap().push_audio(ts, data);
    let _ = tx.send(msg);
}

/// Push a continuous synthetic stream into `cache`/`tx` until `stop` flips.
async fn feeder(cache: Cache, tx: Tx, stop: Arc<std::sync::atomic::AtomicBool>) {
    let mut ts = 100u32;
    let mut i = 0u32;
    while !stop.load(Ordering::SeqCst) {
        if i % 10 == 0 {
            // keyframe
            feed_video(&cache, &tx, ts, Bytes::from_static(&[0x17, 0x01, 1, 2, 3]));
        } else {
            // inter frame
            feed_video(&cache, &tx, ts, Bytes::from_static(&[0x27, 0x01, 4, 5]));
        }
        feed_audio(&cache, &tx, ts, Bytes::from_static(&[0xAF, 0x01, 9]));
        ts += 33;
        i += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn params(url: &str, cache: Cache, tx: Tx, metrics: Arc<OutputMetrics>) -> OutputTaskParams {
    OutputTaskParams {
        name: "test-out".into(),
        url: RtmpUrl::parse(url).unwrap(),
        stream_key: "platform-key".into(),
        connector: Arc::new(tls_connector()),
        cache,
        tx,
        metrics,
    }
}

/// A mid-stream drop must trigger self-reconnect and resume relaying.
#[tokio::test]
async fn output_reconnects_after_destination_drops() {
    // sink hangs up after 3 frames
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sink = Sink::new();
    {
        let sink = sink.clone();
        tokio::spawn(async move {
            let _ = run_flaky_sink(listener, sink, 3).await;
        });
    }

    // prime a keyframe so the first connect relays at once
    let cache: Cache = Arc::new(Mutex::new(GopCache::new()));
    let (tx, _rx): (Tx, _) = broadcast::channel(2048);
    feed_video(&cache, &tx, 0, Bytes::from_static(&[0x17, 0x00, 0, 0])); // video seq header
    feed_audio(&cache, &tx, 0, Bytes::from_static(&[0xAF, 0x00, 0x12])); // audio seq header
    feed_video(&cache, &tx, 0, Bytes::from_static(&[0x17, 0x01, 9])); // keyframe

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    tokio::spawn(feeder(cache.clone(), tx.clone(), stop.clone()));

    let metrics = Arc::new(OutputMetrics::new(OutputState::Connecting));
    let (tx_stop, rx_stop) = oneshot::channel();
    let task = tokio::spawn(run(
        params(&format!("rtmp://{addr}/live"), cache, tx, metrics.clone()),
        rx_stop,
    ));

    // connect, drop, reconnect: >= 2 sockets, keyframe relayed on more than one
    let ok = tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            if sink.stats.connections.load(Ordering::SeqCst) >= 2
                && sink.stats.video_keyframes.load(Ordering::SeqCst) >= 2
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(ok.is_ok(), "output did not reconnect and resume relaying");

    // shutdown stops it promptly
    stop.store(true, Ordering::SeqCst);
    drop(tx_stop);
    let stopped = tokio::time::timeout(Duration::from_secs(5), task).await;
    assert!(
        stopped.is_ok(),
        "output task did not stop on shutdown signal"
    );
}

/// A rejected `connect` marks the output Retrying, never Live.
#[tokio::test]
async fn output_marks_retrying_when_connect_rejected() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = run_rejecting_sink(listener).await;
    });

    let cache: Cache = Arc::new(Mutex::new(GopCache::new()));
    let (tx, _rx): (Tx, _) = broadcast::channel(64);
    let metrics = Arc::new(OutputMetrics::new(OutputState::Connecting));
    let (tx_stop, rx_stop) = oneshot::channel();
    let task = tokio::spawn(run(
        params(&format!("rtmp://{addr}/live"), cache, tx, metrics.clone()),
        rx_stop,
    ));

    // should land in Retrying
    let ok = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if metrics.state() == OutputState::Retrying {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        ok.is_ok(),
        "rejected connect should put the output in Retrying"
    );

    drop(tx_stop);
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
}

/// A refused connection retries rather than hanging or crashing.
#[tokio::test]
async fn output_retries_on_connection_refused() {
    let dead = free_port().await; // nothing is listening here
    let cache: Cache = Arc::new(Mutex::new(GopCache::new()));
    let (tx, _rx): (Tx, _) = broadcast::channel(64);
    let metrics = Arc::new(OutputMetrics::new(OutputState::Connecting));
    let (tx_stop, rx_stop) = oneshot::channel();
    let task = tokio::spawn(run(
        params(
            &format!("rtmp://127.0.0.1:{dead}/live"),
            cache,
            tx,
            metrics.clone(),
        ),
        rx_stop,
    ));

    let ok = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if metrics.state() == OutputState::Retrying {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        ok.is_ok(),
        "a refused connection should put the output in Retrying"
    );

    drop(tx_stop);
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
}
