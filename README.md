# Cantus

*cantus* (Latin) means song or melody — from *cantus firmus*, the core melody that keeps everything else in sync.

Basically, it's a Discord audio node written in pure Rust so it stays light, fast, and out of your way.

> [!WARNING]
> Still in **alpha**, so expect rough edges and breaking changes here and there. Found a bug? Open an issue at [github.com/CantusDev/Cantus/issues](https://github.com/CantusDev/Cantus/issues).

> [!NOTE]
> Any existing **Lavalink v4 client** (`lavalink-client`, `Shoukaku`, `Lavalink.py`, `Wavelink`, `disgolink`, etc.) works right out of the box without touching your bot code. Audio decoding, DSP filters, Opus, DAVE E2EE, and Discord voice transport are all handled here.

## Architecture

```mermaid
flowchart LR
    Bot["Discord Bot (WS + REST v4)"] <--> Server["Cantus Core (Axum)"]
    Server --> Sources["Source Registry (HTTP / SoundCloud / Bandcamp)"]
    Server --> Plugins["Plugin Host (IPC / cdylib / Wasm / Script)"]
    Sources --> Audio["Audio Engine (Symphonia + Rubato + 10 DSP Filters + Opus)"]
    Plugins --> Audio
    Audio --> Voice["Voice Transport (Gateway v8 + DAVE E2EE + AEAD RTP)"]
    Voice --> Discord["Discord Voice Server (UDP)"]
```

## Features

| Component | Implementation |
| :--- | :--- |
| **API & Transport** | REST v4 & WebSocket v4 protocol (`axum`, `tokio`) |
| **Audio Engine** | `symphonia` decoding, `rubato` Sinc resampling, `audiopus` encoding (48 kHz stereo) |
| **Track Codec** | Base64 binary track serialization & `userData` support |
| **DSP Filters** | Volume, Equalizer, Karaoke, Timescale, Tremolo, Vibrato, Distortion, Rotation, ChannelMix, LowPass |
| **RoutePlanner** | IPv4/IPv6 CIDR rotation (`Rotating`, `NanoSwitch`, `RotatingNanoSwitch`, `LoadBalance`) |
| **Voice Protocol** | Discord Voice Gateway v8, UDP IP discovery, `aead_aes256_gcm_rtpsize`, DAVE E2EE (`davey`) |
| **Plugin System** | Zero-port local plugins (`ipc_process`, `dsp_cdylib`, `wasm`, `script`) |
| **Observability** | Structured logging (`tracing`) and optional Prometheus `/metrics` endpoint |

## Quick Start

```bash
cp cantus.example.toml cantus.toml
cargo run --release
```

## Configuration (`cantus.toml`)

<details>
<summary>View example configuration</summary>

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

## Local Plugin System

Plugins live in subdirectories under `plugins/` with a `plugin.toml` manifest — no TCP ports or external registries required.

| Runtime (`kind`) | Mechanism | Best For |
| :--- | :--- | :--- |
| `ipc_process` | `stdin`/`stdout` JSON-RPC | Custom audio sources in any language (Node/Bun, Python, Go, Rust) |
| `dsp_cdylib` | In-process C ABI (`.so`/`.dll`) | Zero-overhead real-time DSP audio filters |
| `wasm` | WebAssembly module (`.wasm`) | Sandboxed cross-platform plugins |
| `script` | Embedded script (`.rhai`/`.lua`/`.js`) | Lightweight source resolvers without compilation |

## Development

```bash
cargo check --workspace
cargo test --workspace
```

## Credits

Cantus is primarily based on **[Lavalink](https://github.com/lavalink-devs/Lavalink)** (v4 REST/WebSocket API design and server architecture), with additional references from:

- **[Lavaplayer](https://github.com/lavalink-devs/lavaplayer)** — Audio player lifecycle, track codec, and DSP filter concepts
- **[Koe](https://github.com/KyokoBot/koe)** — Discord Voice Gateway v8 handshake & UDP/RTP transport flow
- **[Songbird](https://github.com/serenity-rs/songbird)** & **[libdave](https://github.com/discord/libdave)** (`davey`) — Rust Discord voice & DAVE E2EE implementation

## License

Licensed under the **GNU Affero General Public License v3.0 (AGPL-3.0)** — see [`LICENSE`](LICENSE) for details.
