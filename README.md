# StreamSplit

**Go live once, stream everywhere.** StreamSplit is a self-hosted live-stream
relay. Point OBS (or any RTMP encoder) at it once, and it fans that single stream
out, unchanged and without re-encoding, to as many platforms as you like: YouTube,
Twitch, TikTok, Kick, or any RTMP/RTMPS endpoint.

It is a single self-contained binary with the web dashboard built in. No database,
no cloud account, no Docker required. Run it on a VPS or a box at home and you own
the whole pipeline.

## Why StreamSplit?

- **One ingest, many outputs.** A single RTMP publish from OBS is republished to
  every destination you configure, simultaneously.
- **No re-encoding.** Your video is passed through untouched, so CPU overhead is
  tiny and there's no quality loss. (One caveat: every platform receives the *same*
  stream, so your OBS encoder settings must satisfy the strictest platform you
  target.)
- **Streams to TLS platforms.** RTMPS output is supported, so YouTube and Kick
  (which require TLS ingest) work out of the box.
- **Resilient.** If one platform drops or rejects you, it never affects your
  ingest or the other platforms. StreamSplit retries that destination in the
  background and rejoins it cleanly, on a keyframe, once it recovers.
- **Change destinations while live.** Enable, disable, add, or remove platforms
  mid-stream. A newly-enabled output starts on a clean keyframe so the platform
  gets a decodable picture from the first frame.
- **Secure by default.** A mandatory secret ingest key, an optional IP allowlist,
  and a password-protected dashboard served over HTTPS.
- **See everything at a glance.** A live dashboard shows per-platform connection
  state, bitrate, uptime, dropped frames, and reconnect counts in real time.

## Quick start

### 1. Get the binary

Until prebuilt releases are published, build it from source (you'll need a Rust
toolchain; see [CONTRIBUTING.md](CONTRIBUTING.md)):

```bash
cargo build --release
# -> target/release/streamsplit
```

The dashboard is embedded into the binary at compile time, so the result is a
single file you can copy to your server.

### 2. Run it

```bash
streamsplit                       # uses ./streamsplit.toml, HTTPS dashboard on :8443
streamsplit --config /etc/streamsplit.toml
streamsplit --port 9000           # override the dashboard port
streamsplit --no-tls              # plain HTTP (e.g. behind a TLS reverse proxy)
```

On first run, StreamSplit creates a config file with a random **ingest key** and
prints it to the log. Open the dashboard in your browser, set an admin password,
and you're ready.

### 3. Point OBS at it

In **OBS → Settings → Stream**:

- **Server:** `rtmp://YOUR-SERVER:1935/live`
- **Stream Key:** the ingest key shown on the dashboard

The dashboard's *Ingest* panel shows the exact server URL and key to copy.

### 4. Add your platforms

In the dashboard, pick a platform preset (YouTube, Twitch, TikTok, Kick) or
*Custom*, paste that platform's stream key, and enable it. Presets pre-fill the
ingest URL for you; with *Custom* you can point at any `rtmp://` or `rtmps://`
URL. You can add destinations before going live or while you're already streaming.

## TLS

The dashboard serves HTTPS by default. With no certificate configured it generates
and caches a self-signed certificate next to the config file (`selfsigned.crt` /
`selfsigned.key`). Your browser will warn once, which is expected for a
self-signed cert. To use your own certificate, set `tls_cert`/`tls_key` in the
config. To terminate TLS at a reverse proxy instead, run with `--no-tls`.

If you stream to a **private RTMPS endpoint** that uses an internal certificate
authority, point `STREAMSPLIT_EXTRA_CA_FILE` at a PEM bundle of extra trust
anchors. Public platforms are trusted automatically via the bundled Mozilla root
set.

## Configuration

StreamSplit stores its state in a single TOML file, written with `0600`
permissions because it holds your plaintext stream keys. You normally never edit
it by hand (the dashboard manages it), but for reference the shape is:

```toml
[server]
bind = "0.0.0.0"
port = 8443
tls = true
tls_cert = ""      # optional PEM path; empty = self-signed
tls_key = ""

[ingest]
bind = "0.0.0.0"
port = 1935
app = "live"
key = "…secret…"          # OBS must send this as its stream key
allowlist_enabled = false
allowlist = []            # e.g. ["203.0.113.4", "10.0.0.0/24"]

[auth]
password_hash = "…argon2…"

[[outputs]]
id = "ab12cd"
name = "YouTube"
url = "rtmps://a.rtmps.youtube.com:443/live2"
key = "xxxx-xxxx-xxxx-xxxx"
enabled = true
preset = "youtube"
```

## A note on bandwidth

Because StreamSplit passes your stream through without re-encoding, your total
upload is roughly `ingest_bitrate × number_of_enabled_outputs`. Streaming a
6 Mbps feed to three platforms needs ~18 Mbps of sustained upload from wherever
StreamSplit runs. There's no hard cap on outputs; your upstream bandwidth is the
practical limit.

## What StreamSplit does *not* do

So you know whether it fits your use case, these are currently out of scope:

- Re-encoding or per-platform transcoding (different bitrate/resolution per output)
- Multi-user accounts, multi-tenancy, or hosted/SaaS operation
- Platform API integration (OAuth, auto-creating broadcasts, fetching keys, chat)
- SRT or RTMPS *ingest* (RTMP-only in; RTMPS is supported on the output side)
- Local recording or saving to disk (OBS can record locally)

## Contributing

Bug reports, fixes, and improvements are welcome. See
[CONTRIBUTING.md](CONTRIBUTING.md) for how to build from source, the architecture,
and how to run the tests. If you're using an AI coding agent on this repo, start
with [AGENTS.md](AGENTS.md).

## License

MIT
