<div align="center">

# Cantus

**your bot's audio node - light, fast, zero drama.**

[![Rust](https://img.shields.io/badge/Rust-2024-000000?logo=rust&logoColor=white)](https://www.rust-lang.org)
[![Lavalink](https://img.shields.io/badge/Lavalink-v4-5865F2)](https://lavalink.dev)
[![Discord Voice](https://img.shields.io/badge/voice%20gateway-v8-5865F2?logo=discord&logoColor=white)](https://docs.discord.com/developers/topics/voice-connections)
[![DAVE](https://img.shields.io/badge/E2EE-DAVE-2ea44f)](https://daveprotocol.com)
[![License](https://img.shields.io/badge/license-AGPL--3.0-blue)](LICENSE)

[Why Cantus](#why-cantus) · [Features](#features) · [Quick Start](#quick-start) · [Configuration](#configuration) · [Plugins](#plugins) · [Development](#development)

</div>

---

Cantus is a drop-in audio node for Discord bots. Point any existing Lavalink v4 client (`lavalink-client`, `Shoukaku`, `Lavalink.py`, `Wavelink`, `disgolink`, etc.) at it and it handles track resolution, audio decoding, DSP filters, Opus encoding, DAVE E2EE, and Discord voice transport with no bot code changes.

> [!WARNING]
> Cantus is in **alpha** — expect rough edges and breaking changes. Report issues at [github.com/CantusDev/Cantus/issues](https://github.com/CantusDev/Cantus/issues).

## Why Cantus

| Area | How Cantus handles it |
| --- | --- |
| **Runtime footprint** | Single native Rust binary (`tokio` + `axum`) — no JVM, GC pauses, or multi-GB heap overhead |
| **Drop-in Lavalink v4** | REST v4, WebSocket v4, session resuming, track codec, lyrics endpoints, and RoutePlanner out of the box |
| **Zero-port plugins** | Plugins run over `stdin`/`stdout` JSON-RPC, in-process C ABI, or sandboxed Wasm — no extra TCP ports or registries |
| **Voice & DAVE E2EE** | Paced 20 ms RTP sender (`rtp_pacer`), `aead_aes256_gcm_rtpsize` & `aead_xchacha20_poly1305_rtpsize`, and Discord DAVE via `davey` |
| **Native HLS & decoding** | Built-in HLS segment fetcher and `symphonia` + `rubato` + `audiopus` pipeline in one process |

## Features

- **Lavalink v4 API** — `/v4/loadtracks`, `/v4/loadsearch`, `/v4/decodetrack`, `/v4/sessions`, `/v4/lyrics`, `/v4/routeplanner`, `/v4/plugins`, and `/v4/websocket`
- **Audio Engine** — `symphonia` decoding, `rubato` resampling, `audiopus` 48 kHz stereo encoding, and 10 built-in DSP filters (`volume`, `equalizer`, `karaoke`, `timescale`, `tremolo`, `vibrato`, `distortion`, `rotation`, `channelMix`, `lowPass`)
- **Built-in Sources** — HTTP, local files, SoundCloud, and Bandcamp (extensible via plugins like [`cantus-yt`](https://github.com/CantusDev/cantus-yt) and [`cantus-src`](https://github.com/CantusDev/cantus-src))
- **Discord Voice** — Voice Gateway v8, AEAD RTP encryption, paced 20 ms frame loop, and DAVE E2EE
- **RoutePlanner** — IPv4/IPv6 CIDR rotation (`Rotating`, `Nano`, `RotatingNano`, `Balancing`)
- **Observability** — Structured `tracing` logs and optional Prometheus `/metrics`

## Quick Start

```bash
cp cantus.example.toml cantus.toml
cargo run --release
```

Place plugins inside `plugins/<name>/` (or drop compiled `.wasm` / `.so` / executable binaries directly in `plugins/`) and restart Cantus.

## Configuration

Configured via `cantus.toml` (auto-created from [`cantus.example.toml`](cantus.example.toml) on first run).

<details>
<summary>View example cantus.toml</summary>

```toml
[server]
port = 2333
address = "0.0.0.0"

[cantus.server]
password = "youshallnotpass"
playerUpdateInterval = 5
trackStuckThresholdMs = 10000

[cantus.server.sources]
http = true
local = false
soundcloud = true
bandcamp = true

[metrics.prometheus]
enabled = false
endpoint = "/metrics"
```

</details>

## Plugins

Plugins live under `plugins/` with an optional `plugin.toml` manifest (compiled executables, `.wasm`, and `.so`/`.dll`/`.dylib` files are also auto-detected).

| Runtime (`kind`) | Mechanism | Best For |
| --- | --- | --- |
| `ipc_process` | `stdin`/`stdout` JSON-RPC | Audio sources & custom REST endpoints in any language (Rust, Go, Bun/TS, Python) |
| `dsp_cdylib` | In-process C ABI (`.so`/`.dll`/`.dylib`) | Zero-overhead real-time 20 ms PCM DSP filters |
| `wasm` | Sandboxed WebAssembly (`wasmi`) | Portable, sandboxed source & event plugins |
| `script` | Managed interpreter (`node`, `bun`, `python3`, `lua`, `sh`) | Quick source resolvers without compilation |

See [`plugins-sdk/README.md`](plugins-sdk/README.md) for the plugin protocol and manifest spec.

## Development

```bash
cargo check --workspace
cargo test --workspace
```

## Credits

Cantus is built around the **[Lavalink](https://github.com/lavalink-devs/Lavalink)** v4 protocol, with references from:

- **[Lavaplayer](https://github.com/lavalink-devs/lavaplayer)** — Audio player lifecycle, track codec, and DSP filter design
- **[Koe](https://github.com/KyokoBot/koe)** — Discord Voice Gateway v8 handshake and UDP/RTP flow
- **[Songbird](https://github.com/serenity-rs/songbird)** & **[libdave](https://github.com/discord/libdave)** (`davey`) — Rust Discord voice and DAVE E2EE

## License

Licensed under **AGPL-3.0** — see [`LICENSE`](LICENSE).
