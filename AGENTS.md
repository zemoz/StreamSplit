# AGENTS.md

Guidance for AI coding agents working in this repository. Humans should start with
[CONTRIBUTING.md](CONTRIBUTING.md); this file focuses on the non-obvious things that
will trip you up if you don't know them. Read it before touching the RTMP, engine,
or web-test code.

## What this project is

StreamSplit is a self-hosted, single-user RTMP relay written in Rust: ingest one
RTMP stream, fan it out (passthrough, no transcoding) to many RTMP/RTMPS outputs,
with an embedded `axum` web dashboard. ~4,000 LOC across
`src/{main,lib,config,presets,media,net,status,engine,ingest,output,auth,web}.rs`;
the UI is in `assets/`. The scope and non-goals are in
[CONTRIBUTING.md](CONTRIBUTING.md).

## Build & test commands

```bash
cargo build --release                          # -> target/release/streamsplit
cargo test                                     # ~90 tests, all pure Rust
cargo test -- --test-threads=2                 # use this if loopback ports congest
cargo fmt && cargo clippy
# Coverage (needs: rustup component add llvm-tools-preview; cargo install cargo-llvm-cov):
cargo llvm-cov --summary-only -- --test-threads=2
```

**Toolchain prerequisites (not vendored):** stable Rust via rustup, plus a C
toolchain (`build-essential`, `cmake`, and `nasm`) because `rustls` pulls in
`aws-lc-rs`, which compiles native crypto. If a build fails on `aws-lc-rs`, that
missing toolchain is almost always why.

## Landmines (read before editing)

### 1. `rml_rtmp` Set-Chunk-Size ordering: already fixed in `output.rs`, don't regress it

When the server accepts the connect, `rml_rtmp`'s `ClientSession` emits results in
this order: `[WindowAck event, ConnectionRequestAccepted, Set-Chunk-Size packet]`,
**and it has already switched its serializer to the new chunk size.** You must
process the *entire* result batch before proceeding. Returning early as soon as you
see `ConnectionRequestAccepted` skips sending the Set-Chunk-Size packet and desyncs
chunk framing; the symptom downstream is nginx logging "RTMP in chunk stream too
big". There is a comment marking this in `output.rs`; preserve it.

### 2. Library + binary split exists for testing, so keep it

`src/lib.rs` `pub mod`s everything; `src/main.rs` is a thin wrapper that
`use`s `streamsplit::…`. This lets `tests/` integration crates drive the real
ingest server / engine / output over loopback. Don't collapse logic back into
`main.rs`. Note that normal `[dependencies]` (rml_rtmp, tokio, bytes, anyhow) are
visible to `tests/`; only `tower` (util feature) and `tempfile` are dev-only.

### 3. WebSocket handler tests need a real server

Most `web.rs` handlers are tested via `tower::ServiceExt::oneshot`, but the
WebSocket path can't be: a synthetic `oneshot` request has no upgradable
connection, so the `WebSocketUpgrade` extractor returns 426 *before* auth runs. The
WS test in `web.rs` therefore spins up `axum::serve` on `127.0.0.1:0` and
hand-rolls the WebSocket handshake. Follow that pattern for new WS tests rather than
reaching for `oneshot`.

### 4. Ingest reject races a TCP RST

On a publish rejection, `ingest.rs` `bail!`s and closes the socket immediately, so
the reject `onStatus` message races the TCP RST. The publisher often observes
`Closed` instead of a clean `PublishRejected`. Tests assert "not Published" rather
than the exact variant; keep that tolerance if you touch the rejection path.

## Test harness map

- Inline `#[cfg(test)]` units in every `src/*.rs`. They legitimately reach private
  items (e.g. `OutputState::to_u8`, `match_entry`, `web::{router, AppState,
  load_tls, serve_asset}`).
- `tests/common/mod.rs`: pure-Rust RTMP harness, a `publish()` client (OBS
  stand-in) and mock sink servers (`run_sink` / `run_flaky_sink` /
  `run_rejecting_sink`) built on `rml_rtmp`.
- `tests/e2e_relay.rs`: wires publisher → ingest → engine → output → sink (happy
  relay, mid-stream add, and ingest rejects: bad key/app/IP/second publisher).
- `tests/output_relay.rs`: drives `output::run` directly (reconnect after drop,
  connect-rejected, connection-refused).

## Working agreement

- Make the smallest change that solves the problem; match surrounding style.
- Add/adjust tests for behavior changes and run `cargo test` before declaring done.
- Respect the non-goals in [CONTRIBUTING.md](CONTRIBUTING.md); don't add
  transcoding, accounts, platform OAuth, ingest-side RTMPS/SRT, or recording.
