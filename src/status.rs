//! Runtime metrics for the dashboard: lock-light atomics updated by the
//! ingest/output tasks, sampled once per second.

use serde::Serialize;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::Mutex;
use std::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputState {
    Disabled,
    Idle,
    Connecting,
    Live,
    Retrying,
}

impl OutputState {
    fn to_u8(self) -> u8 {
        match self {
            OutputState::Disabled => 0,
            OutputState::Idle => 1,
            OutputState::Connecting => 2,
            OutputState::Live => 3,
            OutputState::Retrying => 4,
        }
    }
    fn from_u8(v: u8) -> Self {
        match v {
            0 => OutputState::Disabled,
            1 => OutputState::Idle,
            2 => OutputState::Connecting,
            3 => OutputState::Live,
            _ => OutputState::Retrying,
        }
    }
}

/// Per-output live metrics.
pub struct OutputMetrics {
    state: AtomicU8,
    total_bytes: AtomicU64,
    dropped_frames: AtomicU64,
    reconnects: AtomicU64,
    bitrate_kbps: AtomicU32,
    last_sample_bytes: AtomicU64,
    live_since: Mutex<Option<Instant>>,
    last_error: Mutex<Option<String>>,
}

impl OutputMetrics {
    pub fn new(initial: OutputState) -> Self {
        Self {
            state: AtomicU8::new(initial.to_u8()),
            total_bytes: AtomicU64::new(0),
            dropped_frames: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
            bitrate_kbps: AtomicU32::new(0),
            last_sample_bytes: AtomicU64::new(0),
            live_since: Mutex::new(None),
            last_error: Mutex::new(None),
        }
    }

    pub fn state(&self) -> OutputState {
        OutputState::from_u8(self.state.load(Ordering::Relaxed))
    }
    pub fn set_state(&self, s: OutputState) {
        self.state.store(s.to_u8(), Ordering::Relaxed);
    }
    pub fn add_bytes(&self, n: u64) {
        self.total_bytes.fetch_add(n, Ordering::Relaxed);
    }
    pub fn add_dropped(&self, n: u64) {
        self.dropped_frames.fetch_add(n, Ordering::Relaxed);
    }
    pub fn inc_reconnects(&self) {
        self.reconnects.fetch_add(1, Ordering::Relaxed);
    }
    pub fn mark_live(&self) {
        *self.live_since.lock().unwrap() = Some(Instant::now());
        self.set_state(OutputState::Live);
    }
    pub fn clear_live(&self) {
        *self.live_since.lock().unwrap() = None;
    }
    pub fn set_error(&self, msg: impl Into<String>) {
        *self.last_error.lock().unwrap() = Some(msg.into());
    }

    /// Sample the byte counter to compute kbps over `interval_secs`.
    pub fn sample_bitrate(&self, interval_secs: f64) {
        let cur = self.total_bytes.load(Ordering::Relaxed);
        let last = self.last_sample_bytes.swap(cur, Ordering::Relaxed);
        let delta = cur.saturating_sub(last);
        let kbps = ((delta as f64) * 8.0 / 1000.0 / interval_secs) as u32;
        self.bitrate_kbps.store(kbps, Ordering::Relaxed);
    }

    fn uptime_secs(&self) -> u64 {
        self.live_since
            .lock()
            .unwrap()
            .map(|t| t.elapsed().as_secs())
            .unwrap_or(0)
    }
}

/// Ingest-side live metrics.
pub struct IngestMetrics {
    live: AtomicBool,
    total_bytes: AtomicU64,
    bitrate_kbps: AtomicU32,
    last_sample_bytes: AtomicU64,
    live_since: Mutex<Option<Instant>>,
    client_addr: Mutex<Option<String>>,
    video_summary: Mutex<Option<String>>,
}

impl IngestMetrics {
    pub fn new() -> Self {
        Self {
            live: AtomicBool::new(false),
            total_bytes: AtomicU64::new(0),
            bitrate_kbps: AtomicU32::new(0),
            last_sample_bytes: AtomicU64::new(0),
            live_since: Mutex::new(None),
            client_addr: Mutex::new(None),
            video_summary: Mutex::new(None),
        }
    }

    pub fn mark_live(&self, addr: String) {
        self.live.store(true, Ordering::Relaxed);
        *self.live_since.lock().unwrap() = Some(Instant::now());
        *self.client_addr.lock().unwrap() = Some(addr);
    }
    pub fn mark_idle(&self) {
        self.live.store(false, Ordering::Relaxed);
        *self.live_since.lock().unwrap() = None;
        *self.client_addr.lock().unwrap() = None;
        *self.video_summary.lock().unwrap() = None;
    }
    pub fn add_bytes(&self, n: u64) {
        self.total_bytes.fetch_add(n, Ordering::Relaxed);
    }
    pub fn set_video_summary(&self, s: String) {
        *self.video_summary.lock().unwrap() = Some(s);
    }
    pub fn sample_bitrate(&self, interval_secs: f64) {
        let cur = self.total_bytes.load(Ordering::Relaxed);
        let last = self.last_sample_bytes.swap(cur, Ordering::Relaxed);
        let delta = cur.saturating_sub(last);
        let kbps = ((delta as f64) * 8.0 / 1000.0 / interval_secs) as u32;
        self.bitrate_kbps.store(kbps, Ordering::Relaxed);
    }

    pub fn is_live(&self) -> bool {
        self.live.load(Ordering::Relaxed)
    }

    pub fn snapshot(&self) -> IngestStatus {
        IngestStatus {
            live: self.is_live(),
            client_addr: self.client_addr.lock().unwrap().clone(),
            uptime_secs: self
                .live_since
                .lock()
                .unwrap()
                .map(|t| t.elapsed().as_secs())
                .unwrap_or(0),
            bitrate_kbps: self.bitrate_kbps.load(Ordering::Relaxed),
            video: self.video_summary.lock().unwrap().clone(),
        }
    }
}

impl Default for IngestMetrics {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct IngestStatus {
    pub live: bool,
    pub client_addr: Option<String>,
    pub uptime_secs: u64,
    pub bitrate_kbps: u32,
    pub video: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OutputStatus {
    pub id: String,
    pub name: String,
    pub url: String,
    pub key_hint: String,
    pub preset: String,
    pub enabled: bool,
    pub state: OutputState,
    pub bitrate_kbps: u32,
    pub uptime_secs: u64,
    pub dropped_frames: u64,
    pub reconnects: u64,
    pub last_error: Option<String>,
}

impl OutputMetrics {
    /// Serializable view, merged with static config fields.
    pub fn snapshot(
        &self,
        id: String,
        name: String,
        url: String,
        key_hint: String,
        preset: String,
        enabled: bool,
    ) -> OutputStatus {
        OutputStatus {
            id,
            name,
            url,
            key_hint,
            preset,
            enabled,
            state: self.state(),
            bitrate_kbps: self.bitrate_kbps.load(Ordering::Relaxed),
            uptime_secs: self.uptime_secs(),
            dropped_frames: self.dropped_frames.load(Ordering::Relaxed),
            reconnects: self.reconnects.load(Ordering::Relaxed),
            last_error: self.last_error.lock().unwrap().clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct StatusSnapshot {
    pub ingest: IngestStatus,
    pub outputs: Vec<OutputStatus>,
}

#[cfg(test)]
impl OutputMetrics {
    /// Test-only: last sampled bitrate.
    fn snapshot_bitrate(&self) -> u32 {
        self.bitrate_kbps.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_state_u8_roundtrips_all_variants() {
        for s in [
            OutputState::Disabled,
            OutputState::Idle,
            OutputState::Connecting,
            OutputState::Live,
            OutputState::Retrying,
        ] {
            assert_eq!(OutputState::from_u8(s.to_u8()), s);
        }
        // out-of-range -> Retrying (catch-all)
        assert_eq!(OutputState::from_u8(200), OutputState::Retrying);
    }

    #[test]
    fn output_state_serializes_lowercase() {
        assert_eq!(
            serde_json::to_string(&OutputState::Live).unwrap(),
            "\"live\""
        );
        assert_eq!(
            serde_json::to_string(&OutputState::Connecting).unwrap(),
            "\"connecting\""
        );
    }

    #[test]
    fn output_metrics_initial_state_and_transitions() {
        let m = OutputMetrics::new(OutputState::Disabled);
        assert_eq!(m.state(), OutputState::Disabled);
        m.set_state(OutputState::Connecting);
        assert_eq!(m.state(), OutputState::Connecting);
        m.mark_live();
        assert_eq!(m.state(), OutputState::Live);
        m.clear_live();
        // clear_live resets only the uptime clock, not the state
        assert_eq!(m.state(), OutputState::Live);
    }

    #[test]
    fn output_metrics_counters_and_bitrate_sampling() {
        let m = OutputMetrics::new(OutputState::Idle);
        m.add_dropped(3);
        m.add_dropped(2);
        m.inc_reconnects();
        m.inc_reconnects();
        m.add_bytes(1000); // 1000 bytes in a 1s window => 8 kbps
        m.sample_bitrate(1.0);

        let snap = m.snapshot(
            "id1".into(),
            "Name".into(),
            "rtmp://h/app".into(),
            "••••key".into(),
            "custom".into(),
            true,
        );
        assert_eq!(snap.id, "id1");
        assert_eq!(snap.name, "Name");
        assert_eq!(snap.dropped_frames, 5);
        assert_eq!(snap.reconnects, 2);
        assert_eq!(snap.bitrate_kbps, 8);
        assert_eq!(snap.state, OutputState::Idle);
        assert_eq!(snap.uptime_secs, 0); // not live => no uptime
        assert!(snap.enabled);
        assert!(snap.last_error.is_none());
    }

    #[test]
    fn output_metrics_bitrate_resets_when_no_new_bytes() {
        let m = OutputMetrics::new(OutputState::Idle);
        m.add_bytes(2000);
        m.sample_bitrate(1.0);
        assert_eq!(m.snapshot_bitrate(), 16);
        // no new bytes => 0 kbps
        m.sample_bitrate(1.0);
        assert_eq!(m.snapshot_bitrate(), 0);
    }

    #[test]
    fn output_metrics_error_is_surfaced() {
        let m = OutputMetrics::new(OutputState::Idle);
        m.set_error("connection refused");
        let snap = m.snapshot(
            "x".into(),
            "n".into(),
            "u".into(),
            "k".into(),
            "p".into(),
            false,
        );
        assert_eq!(snap.last_error.as_deref(), Some("connection refused"));
        assert!(!snap.enabled);
    }

    #[test]
    fn ingest_metrics_live_idle_lifecycle() {
        let m = IngestMetrics::new();
        assert!(!m.is_live());
        let snap = m.snapshot();
        assert!(!snap.live);
        assert!(snap.client_addr.is_none());
        assert!(snap.video.is_none());

        m.mark_live("203.0.113.5:5000".to_string());
        m.set_video_summary("1920x1080 @ 60fps".to_string());
        m.add_bytes(4000);
        m.sample_bitrate(1.0); // 4000 bytes => 32 kbps

        assert!(m.is_live());
        let snap = m.snapshot();
        assert!(snap.live);
        assert_eq!(snap.client_addr.as_deref(), Some("203.0.113.5:5000"));
        assert_eq!(snap.video.as_deref(), Some("1920x1080 @ 60fps"));
        assert_eq!(snap.bitrate_kbps, 32);

        m.mark_idle();
        assert!(!m.is_live());
        let snap = m.snapshot();
        assert!(!snap.live);
        assert!(snap.client_addr.is_none());
        assert!(snap.video.is_none());
        assert_eq!(snap.uptime_secs, 0);
    }

    #[test]
    fn ingest_metrics_default_matches_new() {
        let d = IngestMetrics::default();
        assert!(!d.is_live());
    }
}
