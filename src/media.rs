//! Media plane: packets flowing ingest->outputs, plus the GOP cache that lets a
//! newly-enabled output start at a clean keyframe mid-stream.

use bytes::Bytes;
use rml_rtmp::sessions::StreamMetadata;
use std::sync::Arc;

/// A demuxed ingest packet. `seq` is monotonic so late joiners can de-dup the
/// GOP-cache prime against the live stream without gaps or repeats.
#[derive(Clone)]
pub struct MediaMessage {
    pub seq: u64,
    pub timestamp: u32,
    pub data: Bytes,
    pub kind: MediaKind,
}

#[derive(Clone)]
pub enum MediaKind {
    Metadata(StreamMetadata),
    Video { keyframe: bool, seq_header: bool },
    Audio,
}

// FLV tag classification (data = FLV tag body). Handles legacy FLV and the
// "enhanced RTMP" (FourCC/ex-header) layout used by HEVC/AV1.

/// Frame type is bits 4..6 of byte 0 in both legacy (`FrameType<<4|CodecId`) and
/// enhanced (`1<<7|FrameType<<4|PacketType`) encodings. `1` == keyframe.
pub fn is_video_keyframe(data: &[u8]) -> bool {
    match data.first() {
        Some(&b0) => ((b0 >> 4) & 0x07) == 1,
        None => false,
    }
}

/// True for the codec sequence header (config record), cached and re-sent to
/// every new output.
pub fn is_video_sequence_header(data: &[u8]) -> bool {
    let Some(&b0) = data.first() else {
        return false;
    };
    if b0 & 0x80 != 0 {
        // enhanced: low nibble = packet type; 0 == SequenceStart
        (b0 & 0x0f) == 0
    } else {
        // legacy: AVC(7)/HEVC(12) + AVCPacketType byte 0 == seq header
        let codec = b0 & 0x0f;
        (codec == 7 || codec == 12) && data.get(1) == Some(&0)
    }
}

/// True for the AAC AudioSpecificConfig sequence header.
pub fn is_audio_sequence_header(data: &[u8]) -> bool {
    let Some(&b0) = data.first() else {
        return false;
    };
    // high nibble = SoundFormat (10 == AAC); next byte 0 == seq header
    (b0 >> 4) == 10 && data.get(1) == Some(&0)
}

/// Snapshot for priming a freshly-connected output: metadata + codec headers +
/// the latest keyframe onward.
#[derive(Clone)]
pub struct GopSnapshot {
    /// Highest seq here; the output drops live msgs with `seq <= up_to_seq`.
    pub up_to_seq: u64,
    pub metadata: Option<StreamMetadata>,
    pub video_seq_header: Option<MediaMessage>,
    pub audio_seq_header: Option<MediaMessage>,
    /// Latest keyframe onward (keyframe first), interleaved a/v. Empty until the
    /// first keyframe.
    pub gop: Vec<Arc<MediaMessage>>,
}

pub struct GopCache {
    seq: u64,
    metadata: Option<StreamMetadata>,
    video_seq_header: Option<MediaMessage>,
    audio_seq_header: Option<MediaMessage>,
    gop: Vec<Arc<MediaMessage>>,
    max_gop_frames: usize,
}

impl GopCache {
    pub fn new() -> Self {
        Self {
            seq: 0,
            metadata: None,
            video_seq_header: None,
            audio_seq_header: None,
            gop: Vec::new(),
            // bound memory on keyframe-less streams
            max_gop_frames: 4096,
        }
    }

    /// Clear cached state (on ingest stop).
    pub fn reset(&mut self) {
        self.metadata = None;
        self.video_seq_header = None;
        self.audio_seq_header = None;
        self.gop.clear();
        // `seq` is NOT reset: stays monotonic across sessions for the process life.
    }

    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    pub fn push_metadata(&mut self, metadata: StreamMetadata) -> Arc<MediaMessage> {
        let seq = self.next_seq();
        self.metadata = Some(metadata.clone());
        Arc::new(MediaMessage {
            seq,
            timestamp: 0,
            data: Bytes::new(),
            kind: MediaKind::Metadata(metadata),
        })
    }

    pub fn push_video(&mut self, timestamp: u32, data: Bytes) -> Arc<MediaMessage> {
        let seq_header = is_video_sequence_header(&data);
        let keyframe = is_video_keyframe(&data);
        let seq = self.next_seq();
        let msg = Arc::new(MediaMessage {
            seq,
            timestamp,
            data,
            kind: MediaKind::Video {
                keyframe,
                seq_header,
            },
        });
        if seq_header {
            self.video_seq_header = Some((*msg).clone());
        } else if keyframe {
            self.gop.clear();
            self.gop.push(msg.clone());
        } else {
            self.append_to_gop(msg.clone());
        }
        msg
    }

    pub fn push_audio(&mut self, timestamp: u32, data: Bytes) -> Arc<MediaMessage> {
        let seq_header = is_audio_sequence_header(&data);
        let seq = self.next_seq();
        let msg = Arc::new(MediaMessage {
            seq,
            timestamp,
            data,
            kind: MediaKind::Audio,
        });
        if seq_header {
            self.audio_seq_header = Some((*msg).clone());
        } else {
            self.append_to_gop(msg.clone());
        }
        msg
    }

    fn append_to_gop(&mut self, msg: Arc<MediaMessage>) {
        // Buffer only after a keyframe anchors the GOP, and never past the cap.
        if !self.gop.is_empty() && self.gop.len() < self.max_gop_frames {
            self.gop.push(msg);
        }
    }

    pub fn snapshot(&self) -> GopSnapshot {
        GopSnapshot {
            up_to_seq: self.seq,
            metadata: self.metadata.clone(),
            video_seq_header: self.video_seq_header.clone(),
            audio_seq_header: self.audio_seq_header.clone(),
            gop: self.gop.clone(),
        }
    }
}

impl Default for GopCache {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn video_classification_legacy_avc() {
        // 0x17 = keyframe(1)<<4 | AVC(7); 0x27 = interframe(2)<<4 | AVC(7)
        assert!(is_video_keyframe(&[0x17, 0x01]));
        assert!(!is_video_keyframe(&[0x27, 0x01]));
        assert!(is_video_sequence_header(&[0x17, 0x00])); // AVCPacketType 0 = config
        assert!(!is_video_sequence_header(&[0x17, 0x01])); // NALU
    }

    #[test]
    fn video_classification_enhanced_exheader() {
        // 0x90 = exheader(1<<7) | keyframe(1<<4) | packet_type 0 (SequenceStart)
        let seq = [0x90u8, b'h', b'v', b'c', b'1'];
        assert!(is_video_keyframe(&seq));
        assert!(is_video_sequence_header(&seq));
        // 0x91 = ...packet_type 1 (CodedFrames) -> keyframe but not seq header
        let frame = [0x91u8];
        assert!(is_video_keyframe(&frame));
        assert!(!is_video_sequence_header(&frame));
    }

    #[test]
    fn audio_classification_aac() {
        assert!(is_audio_sequence_header(&[0xAF, 0x00])); // AAC config
        assert!(!is_audio_sequence_header(&[0xAF, 0x01])); // AAC raw
        assert!(!is_audio_sequence_header(&[0x2F, 0x00])); // not AAC
    }

    #[test]
    fn gop_cache_buffers_from_keyframe_and_keeps_headers() {
        let mut c = GopCache::new();
        c.push_audio(0, Bytes::from_static(&[0xAF, 0x00])); // audio seq header
        c.push_video(0, Bytes::from_static(&[0x17, 0x00])); // video seq header
        c.push_audio(10, Bytes::from_static(&[0xAF, 0x01, 1, 2])); // not buffered: no keyframe anchor yet
        c.push_video(10, Bytes::from_static(&[0x17, 0x01, 9, 9])); // keyframe NALU -> anchors GOP
        c.push_video(20, Bytes::from_static(&[0x27, 0x01, 8])); // inter frame
        c.push_audio(20, Bytes::from_static(&[0xAF, 0x01, 3]));

        let snap = c.snapshot();
        assert!(snap.video_seq_header.is_some());
        assert!(snap.audio_seq_header.is_some());
        // keyframe + inter + trailing audio = 3
        assert_eq!(snap.gop.len(), 3);
        assert!(matches!(
            snap.gop[0].kind,
            MediaKind::Video { keyframe: true, .. }
        ));
        assert_eq!(snap.up_to_seq, 6); // six pushes => seq 1..=6
    }

    #[test]
    fn gop_cache_resets_on_new_keyframe() {
        let mut c = GopCache::new();
        c.push_video(0, Bytes::from_static(&[0x17, 0x01, 1])); // keyframe
        c.push_video(1, Bytes::from_static(&[0x27, 0x01, 2])); // inter
        assert_eq!(c.snapshot().gop.len(), 2);
        c.push_video(2, Bytes::from_static(&[0x17, 0x01, 3])); // new keyframe -> reset
        assert_eq!(c.snapshot().gop.len(), 1);
    }

    #[test]
    fn classification_handles_empty_payloads() {
        assert!(!is_video_keyframe(&[]));
        assert!(!is_video_sequence_header(&[]));
        assert!(!is_audio_sequence_header(&[]));
    }

    #[test]
    fn push_metadata_is_cached_and_carried_in_snapshot() {
        let mut c = GopCache::new();
        let mut md = StreamMetadata::new();
        md.video_width = Some(1280);
        md.video_height = Some(720);
        let msg = c.push_metadata(md);
        assert_eq!(msg.seq, 1);
        assert!(matches!(msg.kind, MediaKind::Metadata(_)));
        assert!(c.snapshot().metadata.is_some());
    }

    #[test]
    fn reset_clears_media_but_keeps_seq_monotonic() {
        let mut c = GopCache::new();
        c.push_video(0, Bytes::from_static(&[0x17, 0x00])); // seq header
        c.push_video(0, Bytes::from_static(&[0x17, 0x01, 1])); // keyframe
        let before = c.snapshot().up_to_seq;
        assert_eq!(before, 2);

        c.reset();
        let snap = c.snapshot();
        assert!(snap.metadata.is_none());
        assert!(snap.video_seq_header.is_none());
        assert!(snap.audio_seq_header.is_none());
        assert!(snap.gop.is_empty());
        // seq must not rewind (no reused numbers for late joiners)
        assert_eq!(snap.up_to_seq, before);

        let next = c.push_video(0, Bytes::from_static(&[0x17, 0x01, 9]));
        assert_eq!(next.seq, before + 1);
    }

    #[test]
    fn gop_is_bounded_by_max_frames() {
        let mut c = GopCache::new();
        c.max_gop_frames = 3;
        c.push_video(0, Bytes::from_static(&[0x17, 0x01, 0])); // keyframe anchors gop (len 1)
        for i in 0..10u8 {
            c.push_video(i as u32, Bytes::from_static(&[0x27, 0x01, 1])); // inter frames
        }
        assert_eq!(c.snapshot().gop.len(), 3, "GOP must not grow past the cap");
    }

    #[test]
    fn default_cache_is_empty() {
        let c = GopCache::default();
        let snap = c.snapshot();
        assert_eq!(snap.up_to_seq, 0);
        assert!(snap.gop.is_empty());
    }
}
