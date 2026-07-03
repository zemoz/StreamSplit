//! Built-in platform presets: convenience URL pre-fills. Any RTMP/RTMPS URL
//! works; the user always pastes their own stream key.

use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct Preset {
    pub id: &'static str,
    pub name: &'static str,
    pub url: &'static str,
    /// TLS scheme; informational, for the UI.
    pub rtmps: bool,
    pub note: &'static str,
}

pub const PRESETS: &[Preset] = &[
    Preset {
        id: "youtube",
        name: "YouTube",
        url: "rtmps://a.rtmps.youtube.com:443/live2",
        rtmps: true,
        note: "Create a live stream in YouTube Studio and copy its stream key.",
    },
    Preset {
        id: "twitch",
        name: "Twitch",
        url: "rtmp://live.twitch.tv/app",
        rtmps: false,
        note: "Pick the ingest server nearest you from Twitch's ingest list if needed.",
    },
    Preset {
        id: "tiktok",
        name: "TikTok",
        url: "rtmp://live-api-2.tiktok.com/live",
        rtmps: false,
        note: "Server URL and key come from TikTok LIVE Studio / the streaming permission page.",
    },
    Preset {
        id: "kick",
        name: "Kick",
        url: "rtmps://global-live.kick.com:443/app",
        rtmps: true,
        note: "Copy the stream URL and key from Kick's creator dashboard.",
    },
    Preset {
        id: "custom",
        name: "Custom RTMP/RTMPS",
        url: "",
        rtmps: false,
        note: "Any rtmp:// or rtmps:// URL plus a stream key.",
    },
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::RtmpUrl;
    use std::collections::HashSet;

    #[test]
    fn preset_ids_are_unique() {
        let mut seen = HashSet::new();
        for p in PRESETS {
            assert!(seen.insert(p.id), "duplicate preset id: {}", p.id);
        }
    }

    #[test]
    fn custom_preset_exists_and_has_empty_url() {
        let custom = PRESETS.iter().find(|p| p.id == "custom").unwrap();
        assert!(custom.url.is_empty(), "custom must not pre-fill a URL");
    }

    #[test]
    fn non_custom_urls_parse_and_their_rtmps_flag_matches_scheme() {
        for p in PRESETS.iter().filter(|p| p.id != "custom") {
            let url = RtmpUrl::parse(p.url)
                .unwrap_or_else(|e| panic!("preset {} has unparseable url {}: {e}", p.id, p.url));
            assert_eq!(
                url.tls, p.rtmps,
                "preset {} rtmps flag disagrees with its URL scheme",
                p.id
            );
        }
    }

    #[test]
    fn presets_have_names_and_notes() {
        for p in PRESETS {
            assert!(!p.name.is_empty(), "preset {} missing name", p.id);
            assert!(!p.note.is_empty(), "preset {} missing note", p.id);
        }
    }

    #[test]
    fn presets_serialize_to_json_array() {
        let json = serde_json::to_value(PRESETS).unwrap();
        assert!(json.is_array());
        assert_eq!(json.as_array().unwrap().len(), PRESETS.len());
    }
}
