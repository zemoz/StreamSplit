# Contributing to StreamSplit

Thanks for your interest in StreamSplit! This document covers how to build the
project, how it's put together, and how to run the tests. For an end-user
overview, see the [README](README.md). If you are working with an AI coding agent,
also read [AGENTS.md](AGENTS.md), which captures the non-obvious gotchas.

## Scope

StreamSplit is intentionally small and focused: a self-hosted, single-user RTMP
relay that fans one ingest out to many RTMP/RTMPS outputs without transcoding.

Before starting non-trivial work, please check that it fits the project's scope.
The following are **explicit non-goals** and PRs adding them are unlikely to be
merged:

- Re-encoding / per-platform transcoding (different bitrate/resolution per output)
- Multi-tenancy, user accounts, billing, or hosted-SaaS operation
- Platform API integration: OAuth, auto-creating broadcasts, fetching keys, chat
- SRT and RTMPS **ingest** (RTMP-only in; RTMPS is output-side only)
- Local recording / VOD / muxing to disk

Bug fixes, reliability improvements, test coverage, docs, and better platform
presets are all very welcome.

## Building from source

You need:

- A **stable Rust toolchain** (install via [rustup](https://rustup.rs)).
- A **C toolchain**: `build-essential` (or equivalent), plus `cmake` and `nasm`.
  These are required because `rustls` pulls in `aws-lc-rs`, which compiles native
  crypto code.

Then:

```bash
cargo build            # debug build
cargo build --release  # optimized build -> target/release/streamsplit
```

The web dashboard (`assets/`) is embedded into the binary at compile time via
`rust-embed`, so the release binary is fully self-contained, with no runtime asset
files needed.

## Project layout

The crate is split into a library (`src/lib.rs`, which `pub mod`s everything) and a
thin binary (`src/main.rs`) that wires the pieces together. The split exists so the
integration tests in `tests/` can drive the real ingest server, engine, and outputs
over loopback.

| Module          | Responsibility                                                                       |
| --------------- | ------------------------------------------------------------------------------------ |
| `main.rs`       | CLI parsing, config load, starts ingest + bitrate sampler + dashboard.               |
| `config.rs`     | TOML config load/init/save, `0600` permissions, defaults.                            |
| `presets.rs`    | Built-in platform presets (YouTube/Twitch/TikTok/Kick + Custom).                     |
| `media.rs`      | FLV tag classification (keyframes, codec sequence headers) and the GOP cache.        |
| `net.rs`        | RTMP/RTMPS URL parsing, TCP/TLS connection helpers, extra-CA trust.                   |
| `status.rs`     | Per-output status metrics (state, bitrate, uptime, drops, reconnects).               |
| `engine.rs`     | Owns the GOP cache and a `tokio::broadcast` fan-out; manages per-output task         |
|                 | lifecycle and reconciles live config edits.                                          |
| `ingest.rs`     | RTMP server: one publisher, validates ingest key + IP allowlist, demuxes into engine.|
| `output.rs`     | Per-destination task: connect (TCP/TLS), RTMP handshake + publish, prime from the    |
|                 | GOP cache, relay live, reconnect with backoff.                                       |
| `auth.rs`       | Argon2 password hashing/verification and session tokens.                             |
| `web.rs`        | Dashboard, REST API, sessions, WebSocket status push, TLS bootstrap.                 |

The dashboard frontend is plain HTML/CSS/JS in `assets/`.

## Running the tests

The whole suite is pure Rust and needs **no external services** (no ffmpeg, no
nginx):

```bash
cargo test                                   # unit + integration + e2e
cargo test -- --test-threads=2               # if loopback ports get congested
```

Tests are in two layers:

- **Unit tests** live inline in each module under `#[cfg(test)]` (stripped from
  release builds). They cover the engine lifecycle, config/auth, media
  classification + GOP cache, URL parsing, status metrics, and dashboard handlers.
- **Integration / end-to-end tests** in `tests/` drive the real ingest server,
  engine, and per-output relay over loopback RTMP. `tests/common/mod.rs` provides a
  synthetic publisher (an OBS stand-in) and mock platform sinks built on
  `rml_rtmp`. The tests verify passthrough fan-out, mid-stream destination add with
  a keyframe-aligned GOP join, auto-reconnect after a destination drops, and ingest
  rejection of bad keys/apps/IPs and a second publisher.

### Coverage

```bash
rustup component add llvm-tools-preview
cargo install cargo-llvm-cov
cargo llvm-cov --summary-only -- --test-threads=2
```

### Validating against a real RTMP server (optional)

The automated e2e tests cover CI. For extra confidence you can validate the relay
path against real software: an ffmpeg `lavfi testsrc` publisher → StreamSplit → an
`nginx` + `libnginx-mod-rtmp` recording sink, with `stunnel` in front to exercise
the RTMPS output path (trusted via `STREAMSPLIT_EXTRA_CA_FILE`).

## Coding conventions

- Match the style of the surrounding code; keep modules focused on their single
  responsibility above.
- Add or update tests for behavior changes; prefer inline unit tests for module
  internals and `tests/` for cross-component behavior.
- Run `cargo fmt`, `cargo clippy`, and `cargo test` before opening a PR.
- Read the relevant files (and [AGENTS.md](AGENTS.md)) before changing the RTMP
  handshake or chunk-framing code; there are subtle ordering requirements there.

## Submitting changes

1. Fork and branch from the default branch.
2. Make your change with tests and a clear commit message.
3. Ensure `cargo fmt --check`, `cargo clippy`, and `cargo test` all pass.
4. Open a PR describing the change and why it fits the project scope.
