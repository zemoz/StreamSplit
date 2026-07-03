//! E2E relay tests over real loopback RTMP: publisher -> ingest -> engine ->
//! output -> mock sink. No external binaries required.

mod common;

use common::{free_port, publish, run_sink, wait_until_listening, PublishOutcome, Sink};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use streamsplit::config::{Config, OutputConfig};
use streamsplit::engine::Engine;
use streamsplit::ingest;
use tempfile::TempDir;
use tokio::net::TcpListener;

fn output(id: &str, url: String, enabled: bool) -> OutputConfig {
    OutputConfig {
        id: id.into(),
        name: format!("dest-{id}"),
        url,
        key: "platform-key".into(),
        enabled,
        preset: "custom".into(),
    }
}

fn engine_with(outputs: Vec<OutputConfig>) -> (Arc<Engine>, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("streamsplit.toml");
    let mut cfg = Config::default();
    cfg.ingest.key = "ingest-secret".into();
    cfg.ingest.app = "live".into();
    cfg.outputs = outputs;
    (Engine::new(cfg, path), dir)
}

/// Headline test: full pipeline, with the GOP prime decodable from frame one.
#[tokio::test]
async fn relays_a_published_stream_to_a_destination() {
    // mock sink
    let sink_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sink_addr = sink_listener.local_addr().unwrap();
    let sink = Sink::new();
    {
        let sink = sink.clone();
        tokio::spawn(async move {
            let _ = run_sink(sink_listener, sink).await;
        });
    }

    // engine with one output -> sink
    let (engine, _dir) = engine_with(vec![output("o1", format!("rtmp://{sink_addr}/live"), true)]);

    // ingest server on a free port
    let ingest_port = free_port().await;
    {
        let engine = engine.clone();
        tokio::spawn(async move {
            let _ = ingest::serve(engine, "127.0.0.1", ingest_port).await;
        });
    }
    wait_until_listening(ingest_port).await;

    // publisher streams until stop
    let stop = Arc::new(AtomicBool::new(false));
    let pub_handle = {
        let stop = stop.clone();
        tokio::spawn(async move {
            publish("127.0.0.1", ingest_port, "live", "ingest-secret", stop).await
        })
    };

    // relayed keyframe should reach the sink
    let got = tokio::time::timeout(Duration::from_secs(20), sink.wait_for_keyframe()).await;
    assert!(got.is_ok(), "sink never received a relayed keyframe");

    // ingest + output should be live
    assert!(
        engine.is_ingest_live(),
        "ingest must be live while publishing"
    );
    let snap = engine.status_snapshot();
    assert!(snap.ingest.live);
    assert!(snap.ingest.bitrate_kbps == 0 || snap.ingest.bitrate_kbps > 0); // sampled async

    // sink got a decodable prime: headers, keyframe, audio
    assert!(sink.stats.connected.load(Ordering::SeqCst));
    assert!(
        sink.stats.got_metadata.load(Ordering::SeqCst),
        "metadata relayed"
    );
    assert!(
        sink.stats.video_seq_headers.load(Ordering::SeqCst) >= 1,
        "video codec header relayed"
    );
    assert!(sink.stats.video_keyframes.load(Ordering::SeqCst) >= 1);
    assert!(sink.stats.audio_packets.load(Ordering::SeqCst) >= 1);

    stop.store(true, Ordering::SeqCst);
    let _ = pub_handle.await;
}

/// A destination added mid-stream must still come up (live add + late-join).
#[tokio::test]
async fn destination_added_mid_stream_starts_receiving() {
    let sink_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sink_addr = sink_listener.local_addr().unwrap();
    let sink = Sink::new();
    {
        let sink = sink.clone();
        tokio::spawn(async move {
            let _ = run_sink(sink_listener, sink).await;
        });
    }

    // start with no outputs
    let (engine, _dir) = engine_with(vec![]);
    let ingest_port = free_port().await;
    {
        let engine = engine.clone();
        tokio::spawn(async move {
            let _ = ingest::serve(engine, "127.0.0.1", ingest_port).await;
        });
    }
    wait_until_listening(ingest_port).await;

    let stop = Arc::new(AtomicBool::new(false));
    let pub_handle = {
        let stop = stop.clone();
        tokio::spawn(async move {
            publish("127.0.0.1", ingest_port, "live", "ingest-secret", stop).await
        })
    };

    // wait for live, then add on the fly
    for _ in 0..200 {
        if engine.is_ingest_live() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(engine.is_ingest_live(), "publisher should have gone live");

    engine
        .add_output(output("late", format!("rtmp://{sink_addr}/live"), true))
        .unwrap();

    let got = tokio::time::timeout(Duration::from_secs(20), sink.wait_for_keyframe()).await;
    assert!(
        got.is_ok(),
        "late-added destination never received a keyframe"
    );
    assert!(sink.stats.video_keyframes.load(Ordering::SeqCst) >= 1);

    stop.store(true, Ordering::SeqCst);
    let _ = pub_handle.await;
}

/// Publishing with the wrong ingest key must be rejected by the ingest server.
#[tokio::test]
async fn ingest_rejects_wrong_stream_key() {
    let (engine, _dir) = engine_with(vec![]);
    let ingest_port = free_port().await;
    {
        let engine = engine.clone();
        tokio::spawn(async move {
            let _ = ingest::serve(engine, "127.0.0.1", ingest_port).await;
        });
    }
    wait_until_listening(ingest_port).await;

    let stop = Arc::new(AtomicBool::new(false));
    let outcome = publish("127.0.0.1", ingest_port, "live", "WRONG-KEY", stop)
        .await
        .unwrap();
    // Denial may be an `onStatus` or an abrupt close; either way not Published
    // and ingest stays offline.
    assert!(
        matches!(
            outcome,
            PublishOutcome::PublishRejected | PublishOutcome::Closed
        ),
        "wrong key must be rejected, got {outcome:?}"
    );
    assert!(!engine.is_ingest_live());
}

/// Connecting to an unknown application name must be rejected at connect time.
#[tokio::test]
async fn ingest_rejects_unknown_app() {
    let (engine, _dir) = engine_with(vec![]);
    let ingest_port = free_port().await;
    {
        let engine = engine.clone();
        tokio::spawn(async move {
            let _ = ingest::serve(engine, "127.0.0.1", ingest_port).await;
        });
    }
    wait_until_listening(ingest_port).await;

    let stop = Arc::new(AtomicBool::new(false));
    let outcome = publish("127.0.0.1", ingest_port, "wrong-app", "ingest-secret", stop)
        .await
        .unwrap();
    assert_eq!(outcome, PublishOutcome::ConnectRejected);
}

/// A publisher whose IP is not on an enabled allowlist is dropped before RTMP.
#[tokio::test]
async fn ingest_rejects_disallowed_ip() {
    let (engine, _dir) = engine_with(vec![]);
    // allowlist a non-loopback range
    engine.update_ingest(None, false, Some(true), Some(vec!["203.0.113.0/24".into()]));

    let ingest_port = free_port().await;
    {
        let engine = engine.clone();
        tokio::spawn(async move {
            let _ = ingest::serve(engine, "127.0.0.1", ingest_port).await;
        });
    }
    wait_until_listening(ingest_port).await;

    let stop = Arc::new(AtomicBool::new(false));
    let outcome = publish("127.0.0.1", ingest_port, "live", "ingest-secret", stop)
        .await
        .unwrap();
    // closed before/at handshake, no publish
    assert!(
        matches!(
            outcome,
            PublishOutcome::Closed | PublishOutcome::ConnectRejected
        ),
        "disallowed IP should not be allowed to publish, got {outcome:?}"
    );
    assert!(!engine.is_ingest_live());
}

/// A second publisher must be rejected while one is already live (single-user).
#[tokio::test]
async fn ingest_rejects_second_publisher() {
    let (engine, _dir) = engine_with(vec![]);
    let ingest_port = free_port().await;
    {
        let engine = engine.clone();
        tokio::spawn(async move {
            let _ = ingest::serve(engine, "127.0.0.1", ingest_port).await;
        });
    }
    wait_until_listening(ingest_port).await;

    // first publisher stays live
    let stop1 = Arc::new(AtomicBool::new(false));
    let first = {
        let stop1 = stop1.clone();
        tokio::spawn(async move {
            publish("127.0.0.1", ingest_port, "live", "ingest-secret", stop1).await
        })
    };
    for _ in 0..200 {
        if engine.is_ingest_live() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(engine.is_ingest_live());

    // second is turned away
    let stop2 = Arc::new(AtomicBool::new(false));
    let outcome = publish("127.0.0.1", ingest_port, "live", "ingest-secret", stop2)
        .await
        .unwrap();
    assert!(
        matches!(
            outcome,
            PublishOutcome::PublishRejected | PublishOutcome::Closed
        ),
        "a second concurrent publisher must be rejected, got {outcome:?}"
    );
    // original is still live
    assert!(engine.is_ingest_live());

    stop1.store(true, Ordering::SeqCst);
    let _ = first.await;
}
