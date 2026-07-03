//! Relay engine: owns the GOP cache + media broadcast, tracks ingest state, and
//! manages per-output task lifecycle across live config edits.

use crate::config::{Config, OutputConfig};
use crate::media::{GopCache, MediaMessage};
use crate::net::{self, RtmpUrl};
use crate::output;
use crate::status::{IngestMetrics, OutputMetrics, OutputState, OutputStatus, StatusSnapshot};
use anyhow::{Context, Result};
use bytes::Bytes;
use rml_rtmp::sessions::StreamMetadata;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, oneshot};
use tokio_rustls::TlsConnector;

/// Media broadcast capacity; an output lagging past this resyncs at the next
/// keyframe.
const BROADCAST_CAPACITY: usize = 2048;

/// Grace window keeping outputs up after OBS drops, so a quick reconnect doesn't
/// blip every platform.
const INGEST_GRACE: Duration = Duration::from_secs(4);

struct OutputRuntime {
    metrics: Arc<OutputMetrics>,
    /// Present iff a relay task is currently running. Dropping it stops the task.
    shutdown: Option<oneshot::Sender<()>>,
}

pub struct Engine {
    config: Mutex<Config>,
    config_path: PathBuf,
    cache: Arc<Mutex<GopCache>>,
    tx: broadcast::Sender<Arc<MediaMessage>>,
    pub ingest_metrics: Arc<IngestMetrics>,
    outputs: Mutex<HashMap<String, OutputRuntime>>,
    connector: Arc<TlsConnector>,
    /// Bumped when a publisher takes over; lets the grace timer tell a real stop
    /// from a reconnect.
    ingest_epoch: AtomicU64,
}

impl Engine {
    pub fn new(config: Config, config_path: PathBuf) -> Arc<Self> {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        let mut outputs = HashMap::new();
        for o in &config.outputs {
            let state = if o.enabled {
                OutputState::Idle
            } else {
                OutputState::Disabled
            };
            outputs.insert(
                o.id.clone(),
                OutputRuntime {
                    metrics: Arc::new(OutputMetrics::new(state)),
                    shutdown: None,
                },
            );
        }
        Arc::new(Self {
            config: Mutex::new(config),
            config_path,
            cache: Arc::new(Mutex::new(GopCache::new())),
            tx,
            ingest_metrics: Arc::new(IngestMetrics::new()),
            outputs: Mutex::new(outputs),
            connector: Arc::new(net::tls_connector()),
            ingest_epoch: AtomicU64::new(0),
        })
    }

    pub fn with_config<R>(&self, f: impl FnOnce(&Config) -> R) -> R {
        f(&self.config.lock().unwrap())
    }

    fn persist(&self, cfg: &Config) {
        if let Err(e) = cfg.save(&self.config_path) {
            tracing::error!("failed to persist config: {e:#}");
        }
    }

    pub fn has_password(&self) -> bool {
        !self.config.lock().unwrap().auth.password_hash.is_empty()
    }

    pub fn password_hash(&self) -> String {
        self.config.lock().unwrap().auth.password_hash.clone()
    }

    pub fn set_password(&self, hash: String) {
        let mut config = self.config.lock().unwrap();
        config.auth.password_hash = hash;
        self.persist(&config);
    }

    /// Update ingest settings; `None` fields are left as-is.
    pub fn update_ingest(
        &self,
        app: Option<String>,
        regenerate_key: bool,
        allowlist_enabled: Option<bool>,
        allowlist: Option<Vec<String>>,
    ) {
        let mut config = self.config.lock().unwrap();
        if let Some(a) = app {
            if !a.is_empty() {
                config.ingest.app = a;
            }
        }
        if regenerate_key {
            config.ingest.key = crate::config::random_token(20);
        }
        if let Some(e) = allowlist_enabled {
            config.ingest.allowlist_enabled = e;
        }
        if let Some(list) = allowlist {
            config.ingest.allowlist = list
                .into_iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
        }
        self.persist(&config);
    }

    pub fn ingest_key(&self) -> String {
        self.config.lock().unwrap().ingest.key.clone()
    }

    pub fn is_ingest_live(&self) -> bool {
        self.ingest_metrics.is_live()
    }

    /// OBS began publishing: start every enabled output, return the epoch the
    /// caller passes back on disconnect. GOP cache NOT reset here so a reconnect
    /// within the grace window keeps outputs flowing.
    pub fn on_ingest_started(self: &Arc<Self>, client_addr: String) -> u64 {
        let epoch = self.ingest_epoch.fetch_add(1, Ordering::SeqCst) + 1;
        self.ingest_metrics.mark_live(client_addr);
        let enabled: Vec<OutputConfig> = self
            .config
            .lock()
            .unwrap()
            .outputs
            .iter()
            .filter(|o| o.enabled)
            .cloned()
            .collect();
        for cfg in enabled {
            self.start_task(&cfg);
        }
        epoch
    }

    /// OBS dropped: mark ingest offline at once (so reconnect is accepted) but
    /// keep outputs for a grace period; tear down if no publisher returns.
    pub fn on_ingest_disconnected(self: &Arc<Self>, epoch: u64) {
        self.ingest_metrics.mark_idle();
        let engine = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(INGEST_GRACE).await;
            if engine.ingest_epoch.load(Ordering::SeqCst) == epoch {
                engine.teardown();
            }
        });
    }

    /// Stop all output tasks and clear the GOP cache.
    fn teardown(&self) {
        self.cache.lock().unwrap().reset();
        let mut outs = self.outputs.lock().unwrap();
        for rt in outs.values_mut() {
            rt.shutdown.take();
            if rt.metrics.state() != OutputState::Disabled {
                rt.metrics.set_state(OutputState::Idle);
                rt.metrics.clear_live();
            }
        }
    }

    // Media feed, called from the ingest connection task.
    pub fn feed_metadata(&self, md: StreamMetadata) {
        if let (Some(w), Some(h)) = (md.video_width, md.video_height) {
            self.ingest_metrics
                .set_video_summary(format!("{w}x{h}{}", fps_suffix(md.video_frame_rate)));
        }
        let msg = self.cache.lock().unwrap().push_metadata(md);
        let _ = self.tx.send(msg);
    }

    pub fn feed_video(&self, timestamp: u32, data: Bytes) {
        let len = data.len() as u64;
        let msg = self.cache.lock().unwrap().push_video(timestamp, data);
        self.ingest_metrics.add_bytes(len);
        let _ = self.tx.send(msg);
    }

    pub fn feed_audio(&self, timestamp: u32, data: Bytes) {
        let len = data.len() as u64;
        let msg = self.cache.lock().unwrap().push_audio(timestamp, data);
        self.ingest_metrics.add_bytes(len);
        let _ = self.tx.send(msg);
    }

    pub fn add_output(self: &Arc<Self>, cfg: OutputConfig) -> Result<()> {
        // validate URL eagerly so the dashboard can report bad input
        RtmpUrl::parse(&cfg.url).context("invalid destination URL")?;
        {
            let mut config = self.config.lock().unwrap();
            config.outputs.push(cfg.clone());
            self.persist(&config);
        }
        let state = if cfg.enabled {
            OutputState::Idle
        } else {
            OutputState::Disabled
        };
        self.outputs.lock().unwrap().insert(
            cfg.id.clone(),
            OutputRuntime {
                metrics: Arc::new(OutputMetrics::new(state)),
                shutdown: None,
            },
        );
        if cfg.enabled && self.is_ingest_live() {
            self.start_task(&cfg);
        }
        Ok(())
    }

    pub fn update_output(
        self: &Arc<Self>,
        id: &str,
        name: Option<String>,
        url: Option<String>,
        key: Option<String>,
        enabled: Option<bool>,
    ) -> Result<()> {
        let updated = {
            let mut config = self.config.lock().unwrap();
            let Some(o) = config.output_mut(id) else {
                anyhow::bail!("no such output");
            };
            if let Some(n) = name {
                o.name = n;
            }
            if let Some(u) = url {
                RtmpUrl::parse(&u).context("invalid destination URL")?;
                o.url = u;
            }
            if let Some(k) = key {
                if !k.is_empty() {
                    o.key = k;
                }
            }
            if let Some(e) = enabled {
                o.enabled = e;
            }
            let updated = o.clone();
            self.persist(&config);
            updated
        };
        // restart the task so URL/key/enabled changes take effect
        self.stop_task(id);
        if let Some(rt) = self.outputs.lock().unwrap().get(id) {
            rt.metrics.set_state(if updated.enabled {
                OutputState::Idle
            } else {
                OutputState::Disabled
            });
            rt.metrics.clear_live();
        }
        if updated.enabled && self.is_ingest_live() {
            self.start_task(&updated);
        }
        Ok(())
    }

    pub fn set_enabled(self: &Arc<Self>, id: &str, enabled: bool) -> Result<()> {
        let cfg = {
            let mut config = self.config.lock().unwrap();
            let Some(o) = config.output_mut(id) else {
                anyhow::bail!("no such output");
            };
            o.enabled = enabled;
            let cfg = o.clone();
            self.persist(&config);
            cfg
        };
        if enabled {
            if let Some(rt) = self.outputs.lock().unwrap().get(id) {
                rt.metrics.set_state(OutputState::Idle);
            }
            if self.is_ingest_live() {
                self.start_task(&cfg);
            }
        } else {
            self.stop_task(id);
            if let Some(rt) = self.outputs.lock().unwrap().get(id) {
                rt.metrics.set_state(OutputState::Disabled);
                rt.metrics.clear_live();
            }
        }
        Ok(())
    }

    pub fn remove_output(&self, id: &str) -> Result<()> {
        self.stop_task(id);
        {
            let mut config = self.config.lock().unwrap();
            let before = config.outputs.len();
            config.outputs.retain(|o| o.id != id);
            if config.outputs.len() == before {
                anyhow::bail!("no such output");
            }
            self.persist(&config);
        }
        self.outputs.lock().unwrap().remove(id);
        Ok(())
    }

    /// Spawn the relay task. Caller guarantees the output is enabled and ingest
    /// is live.
    fn start_task(self: &Arc<Self>, cfg: &OutputConfig) {
        let url = match RtmpUrl::parse(&cfg.url) {
            Ok(u) => u,
            Err(e) => {
                if let Some(rt) = self.outputs.lock().unwrap().get(&cfg.id) {
                    rt.metrics.set_state(OutputState::Retrying);
                    rt.metrics.set_error(format!("bad URL: {e:#}"));
                }
                return;
            }
        };
        let metrics = {
            let mut outs = self.outputs.lock().unwrap();
            let rt = outs.entry(cfg.id.clone()).or_insert_with(|| OutputRuntime {
                metrics: Arc::new(OutputMetrics::new(OutputState::Idle)),
                shutdown: None,
            });
            // already running: leave it
            if rt.shutdown.is_some() {
                return;
            }
            rt.metrics.set_state(OutputState::Connecting);
            rt.metrics.clone()
        };

        let (tx_stop, rx_stop) = oneshot::channel();
        let params = output::OutputTaskParams {
            name: cfg.name.clone(),
            url,
            stream_key: cfg.key.clone(),
            connector: self.connector.clone(),
            cache: self.cache.clone(),
            tx: self.tx.clone(),
            metrics,
        };
        if let Some(rt) = self.outputs.lock().unwrap().get_mut(&cfg.id) {
            rt.shutdown = Some(tx_stop);
        }
        tokio::spawn(output::run(params, rx_stop));
    }

    fn stop_task(&self, id: &str) {
        if let Some(rt) = self.outputs.lock().unwrap().get_mut(id) {
            rt.shutdown.take(); // dropping the sender signals the task to stop
        }
    }

    pub fn sample_bitrates(&self, interval_secs: f64) {
        self.ingest_metrics.sample_bitrate(interval_secs);
        for rt in self.outputs.lock().unwrap().values() {
            rt.metrics.sample_bitrate(interval_secs);
        }
    }

    pub fn status_snapshot(&self) -> StatusSnapshot {
        let config = self.config.lock().unwrap();
        let outs = self.outputs.lock().unwrap();
        let outputs: Vec<OutputStatus> = config
            .outputs
            .iter()
            .map(|o| {
                let metrics = outs
                    .get(&o.id)
                    .map(|rt| rt.metrics.clone())
                    .unwrap_or_else(|| Arc::new(OutputMetrics::new(OutputState::Idle)));
                metrics.snapshot(
                    o.id.clone(),
                    o.name.clone(),
                    o.url.clone(),
                    key_hint(&o.key),
                    o.preset.clone(),
                    o.enabled,
                )
            })
            .collect();
        StatusSnapshot {
            ingest: self.ingest_metrics.snapshot(),
            outputs,
        }
    }
}

/// Masked key for the dashboard ("••••1234"); the full key never leaves here.
pub fn key_hint(key: &str) -> String {
    if key.is_empty() {
        return String::new();
    }
    let tail: String = key
        .chars()
        .rev()
        .take(4)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("••••{tail}")
}

fn fps_suffix(fps: Option<f32>) -> String {
    match fps {
        Some(f) if f > 0.0 => format!(" @ {:.0}fps", f),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::status::OutputState;
    use std::sync::Arc;
    use tempfile::TempDir;

    #[test]
    fn key_hint_masks_all_but_last_four() {
        assert_eq!(key_hint(""), "");
        assert_eq!(key_hint("abcd-1234"), "••••1234");
        assert_eq!(key_hint("xy"), "••••xy");
    }

    #[test]
    fn fps_suffix_formats_only_positive_rates() {
        assert_eq!(fps_suffix(Some(60.0)), " @ 60fps");
        assert_eq!(fps_suffix(Some(0.0)), "");
        assert_eq!(fps_suffix(None), "");
    }

    /// Engine on a throwaway config file; returns the dir so it outlives the test.
    fn test_engine() -> (Arc<Engine>, TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("streamsplit.toml");
        let mut cfg = Config::default();
        cfg.ingest.key = "ingest-secret".into();
        (Engine::new(cfg, path), dir)
    }

    fn sample_output(id: &str, enabled: bool) -> OutputConfig {
        OutputConfig {
            id: id.into(),
            name: format!("dest-{id}"),
            url: "rtmp://127.0.0.1:1/live".into(),
            key: "platform-key-1234".into(),
            enabled,
            preset: "custom".into(),
        }
    }

    fn state_of(engine: &Engine, id: &str) -> OutputState {
        engine
            .status_snapshot()
            .outputs
            .into_iter()
            .find(|o| o.id == id)
            .unwrap()
            .state
    }

    #[test]
    fn password_set_and_persisted() {
        let (engine, dir) = test_engine();
        assert!(!engine.has_password());
        engine.set_password("$argon2id$abc".into());
        assert!(engine.has_password());
        assert_eq!(engine.password_hash(), "$argon2id$abc");

        // on-disk config shows the persisted hash
        let reloaded = Config::load_or_init(&dir.path().join("streamsplit.toml")).unwrap();
        assert_eq!(reloaded.auth.password_hash, "$argon2id$abc");
    }

    #[test]
    fn update_ingest_app_regen_and_allowlist() {
        let (engine, _dir) = test_engine();
        let original_key = engine.ingest_key();

        // empty app ignored; real one applied
        engine.update_ingest(Some(String::new()), false, None, None);
        assert_eq!(engine.with_config(|c| c.ingest.app.clone()), "live");
        engine.update_ingest(Some("stream".into()), false, None, None);
        assert_eq!(engine.with_config(|c| c.ingest.app.clone()), "stream");

        // regen changes the key
        engine.update_ingest(None, true, None, None);
        assert_ne!(engine.ingest_key(), original_key);

        // entries trimmed, blanks dropped, flag stored
        engine.update_ingest(
            None,
            false,
            Some(true),
            Some(vec![
                "  10.0.0.0/8 ".into(),
                "   ".into(),
                "203.0.113.4".into(),
            ]),
        );
        let (enabled, list) =
            engine.with_config(|c| (c.ingest.allowlist_enabled, c.ingest.allowlist.clone()));
        assert!(enabled);
        assert_eq!(
            list,
            vec!["10.0.0.0/8".to_string(), "203.0.113.4".to_string()]
        );
    }

    #[test]
    fn add_output_validates_url() {
        let (engine, _dir) = test_engine();
        // bad scheme rejected, nothing stored
        let mut bad = sample_output("bad", true);
        bad.url = "http://not-rtmp/x".into();
        assert!(engine.add_output(bad).is_err());
        assert!(engine.status_snapshot().outputs.is_empty());

        // good one stored, sits Idle while ingest idle
        engine.add_output(sample_output("good", true)).unwrap();
        assert_eq!(state_of(&engine, "good"), OutputState::Idle);
    }

    #[test]
    fn add_output_initial_state_reflects_enabled_flag() {
        let (engine, _dir) = test_engine();
        engine.add_output(sample_output("on", true)).unwrap();
        engine.add_output(sample_output("off", false)).unwrap();
        assert_eq!(state_of(&engine, "on"), OutputState::Idle);
        assert_eq!(state_of(&engine, "off"), OutputState::Disabled);
    }

    #[test]
    fn status_snapshot_masks_key_and_carries_config() {
        let (engine, _dir) = test_engine();
        engine.add_output(sample_output("m", true)).unwrap();
        let snap = engine.status_snapshot();
        assert!(!snap.ingest.live);
        let out = &snap.outputs[0];
        assert_eq!(out.name, "dest-m");
        assert_eq!(out.url, "rtmp://127.0.0.1:1/live");
        assert_eq!(out.key_hint, "••••1234"); // never the full key
        assert_eq!(out.preset, "custom");
    }

    #[test]
    fn update_output_changes_fields_and_validates_url() {
        let (engine, dir) = test_engine();
        engine.add_output(sample_output("o", true)).unwrap();

        // rename + change URL; empty key kept
        engine
            .update_output(
                "o",
                Some("Renamed".into()),
                Some("rtmps://x.example:443/app".into()),
                Some(String::new()),
                Some(false),
            )
            .unwrap();
        let cfg = engine.with_config(|c| c.outputs[0].clone());
        assert_eq!(cfg.name, "Renamed");
        assert_eq!(cfg.url, "rtmps://x.example:443/app");
        assert_eq!(cfg.key, "platform-key-1234"); // unchanged by empty key
        assert!(!cfg.enabled);
        assert_eq!(state_of(&engine, "o"), OutputState::Disabled);

        // non-empty key replaces it
        engine
            .update_output("o", None, None, Some("new-key".into()), None)
            .unwrap();
        assert_eq!(engine.with_config(|c| c.outputs[0].key.clone()), "new-key");

        // invalid URL rejected, previous kept
        assert!(engine
            .update_output("o", None, Some("ftp://nope".into()), None, None)
            .is_err());
        assert_eq!(
            engine.with_config(|c| c.outputs[0].url.clone()),
            "rtmps://x.example:443/app"
        );

        // unknown id errors
        assert!(engine
            .update_output("missing", Some("x".into()), None, None, None)
            .is_err());

        // persisted to disk
        let reloaded = Config::load_or_init(&dir.path().join("streamsplit.toml")).unwrap();
        assert_eq!(reloaded.outputs[0].name, "Renamed");
        assert_eq!(reloaded.outputs[0].key, "new-key");
    }

    #[test]
    fn set_enabled_toggles_state() {
        let (engine, _dir) = test_engine();
        engine.add_output(sample_output("t", false)).unwrap();
        assert_eq!(state_of(&engine, "t"), OutputState::Disabled);

        engine.set_enabled("t", true).unwrap();
        assert_eq!(state_of(&engine, "t"), OutputState::Idle);
        assert!(engine.with_config(|c| c.outputs[0].enabled));

        engine.set_enabled("t", false).unwrap();
        assert_eq!(state_of(&engine, "t"), OutputState::Disabled);
        assert!(!engine.with_config(|c| c.outputs[0].enabled));

        assert!(engine.set_enabled("missing", true).is_err());
    }

    #[test]
    fn remove_output_deletes_and_persists() {
        let (engine, dir) = test_engine();
        engine.add_output(sample_output("a", true)).unwrap();
        engine.add_output(sample_output("b", true)).unwrap();
        engine.remove_output("a").unwrap();

        let ids: Vec<String> = engine
            .status_snapshot()
            .outputs
            .into_iter()
            .map(|o| o.id)
            .collect();
        assert_eq!(ids, vec!["b".to_string()]);
        assert!(engine.remove_output("a").is_err()); // already gone

        let reloaded = Config::load_or_init(&dir.path().join("streamsplit.toml")).unwrap();
        assert_eq!(reloaded.outputs.len(), 1);
        assert_eq!(reloaded.outputs[0].id, "b");
    }

    #[test]
    fn engine_rebuilds_output_runtimes_from_existing_config() {
        // pre-existing outputs get metrics with the right initial state
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("streamsplit.toml");
        let mut cfg = Config::default();
        cfg.outputs.push(sample_output("pre-on", true));
        cfg.outputs.push(sample_output("pre-off", false));
        let engine = Engine::new(cfg, path);
        assert_eq!(state_of(&engine, "pre-on"), OutputState::Idle);
        assert_eq!(state_of(&engine, "pre-off"), OutputState::Disabled);
    }

    #[tokio::test]
    async fn ingest_started_with_no_outputs_marks_live() {
        let (engine, _dir) = test_engine();
        assert!(!engine.is_ingest_live());
        let epoch = engine.on_ingest_started("198.51.100.7:4000".into());
        assert_eq!(epoch, 1);
        assert!(engine.is_ingest_live());
        let snap = engine.status_snapshot();
        assert!(snap.ingest.live);
        assert_eq!(
            snap.ingest.client_addr.as_deref(),
            Some("198.51.100.7:4000")
        );

        // disconnect flips ingest idle at once (teardown deferred)
        engine.on_ingest_disconnected(epoch);
        assert!(!engine.is_ingest_live());
    }

    #[tokio::test]
    async fn feed_paths_update_metrics_and_cache() {
        let (engine, _dir) = test_engine();
        let mut md = StreamMetadata::new();
        md.video_width = Some(1920);
        md.video_height = Some(1080);
        md.video_frame_rate = Some(30.0);
        engine.feed_metadata(md);
        engine.feed_video(0, Bytes::from_static(&[0x17, 0x01, 1, 2, 3])); // keyframe
        engine.feed_audio(0, Bytes::from_static(&[0xAF, 0x01, 9]));

        // video summary derived from metadata
        let snap = engine.ingest_metrics.snapshot();
        assert_eq!(snap.video.as_deref(), Some("1920x1080 @ 30fps"));

        // GOP holds a keyframe-anchored frame
        let cache_snap = engine.cache.lock().unwrap().snapshot();
        assert!(cache_snap.metadata.is_some());
        assert!(!cache_snap.gop.is_empty());
    }
}
