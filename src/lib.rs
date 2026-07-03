//! StreamSplit: self-hosted single-user RTMP relay. Passes one OBS ingest
//! through, unchanged, to many RTMP/RTMPS destinations via a web dashboard.
//! Library crate so tests can drive the real servers over loopback.

pub mod auth;
pub mod config;
pub mod engine;
pub mod ingest;
pub mod media;
pub mod net;
pub mod output;
pub mod presets;
pub mod status;
pub mod web;
