<div align="center">

# Cantus

**your bot's audio node - light, fast, zero drama.**

[![Rust](https://img.shields.io/badge/Rust-2024-000000?logo=rust&logoColor=white)](https://www.rust-lang.org)
[![Lavalink](https://img.shields.io/badge/Lavalink-v4-5865F2)](https://lavalink.dev)
[![Discord Voice](https://img.shields.io/badge/voice%20gateway-v8-5865F2?logo=discord&logoColor=white)](https://docs.discord.com/developers/topics/voice-connections)
[![DAVE](https://img.shields.io/badge/E2EE-DAVE-2ea44f)](https://daveprotocol.com)
[![License](https://img.shields.io/badge/license-AGPL--3.0-blue)](LICENSE)

[What is Cantus?](#what-is-cantus) · [Why Cantus?](#why-cantus) · [Quick Start](#quick-start) · [Configuration](#configuration) · [Plugins](#plugins) · [Docs](#docs) · [Development](#development)

</div>

---

> [!WARNING]
> **Cantus is still in alpha.** Expect rough edges and breaking changes.
> Found a bug? [Open an issue](https://github.com/CantusDev/Cantus/issues).

## What is Cantus?

Cantus is an audio server for Discord bots. It joins voice channels, plays music, and handles the messy audio work for you.

It speaks Lavalink v4, the standard audio protocol for Discord music bots. If your bot already supports Lavalink, just change the address and password. No bot code changes.

## Why Cantus?

| | |
| --- | --- |
| 🚀 **Plug and play** | Use it with existing Lavalink v4 bots. Just point them at Cantus. |
| 🪶 **Light on resources** | One small Rust program. No Java, no huge RAM bill. Great for cheap VPS. |
| 🎵 **Plays from many places** | HTTP/HLS, local files, SoundCloud, Bandcamp, Twitch, Vimeo, and NicoNico. |
| 🎛️ **Sound controls built in** | Volume, equalizer, karaoke, speed/pitch, and more — no extra plugin needed. |
| 🎙️ **Modern Discord voice** | Supports Discord Voice v8 and encrypted voice with DAVE E2EE. |
| 🧩 **Plugins, your way** | Add sources, routes, or filters — written in any language you like. No extra servers or ports. |

## Quick Start

**1. Create a config**

```bash
cp cantus.example.toml cantus.toml
```

**2. Run Cantus**

```bash
cargo run --release
```

**3. Point your bot at it**

| Setting | Default |
| --- | --- |
| Host | `localhost` |
| Port | `2333` |
| Password | value from `cantus.toml` |

## Configuration

Cantus reads `cantus.toml`. On first run it creates one from [`cantus.example.toml`](cantus.example.toml).

Minimal config:

```toml
[server]
port = 2333
address = "0.0.0.0"

[cantus.server]
password = "youshallnotpass"
```

Change the password before exposing Cantus to the network.

## Plugins

Want YouTube or Spotify? Drop an official plugin in `plugins/<name>/` and restart Cantus.

- [`cantus-yt`](https://github.com/CantusDev/cantus-yt) — YouTube
- [`cantus-src`](https://github.com/CantusDev/cantus-src) — Spotify, Deezer, and more

Want to write your own? Use any language you're comfortable with — see [`plugins-sdk/README.md`](plugins-sdk/README.md).

## Docs

| Document | What's inside |
| --- | --- |
| [`cantus.example.toml`](cantus.example.toml) | Every config option with comments |
| [`docs/compat.md`](docs/compat.md) | Lavalink v4 parity, routes, metrics, and gaps |
| [`docs/plugin-ecosystem.md`](docs/plugin-ecosystem.md) | Plugin runtimes and ecosystem notes |
| [`plugins-sdk/README.md`](plugins-sdk/README.md) | Plugin protocol and manifest spec |

## Development

```bash
cargo check --workspace
cargo test --workspace
```

Test a plugin against the conformance suite:

```bash
cargo run -p cantus-plugin-conformance -- ./plugins/my-plugin/run
```

Run the full local livetest:

```bash
./scripts/livetest.sh
```

## Credits

Built around the **[Lavalink](https://github.com/lavalink-devs/Lavalink)** v4 protocol, with references from:

- **[Lavaplayer](https://github.com/lavalink-devs/lavaplayer)** — player lifecycle, track codec, DSP filters
- **[Koe](https://github.com/KyokoBot/koe)** — Discord Voice Gateway v8 and UDP/RTP flow
- **[Songbird](https://github.com/serenity-rs/songbird)** & **[libdave](https://github.com/discord/libdave)** ([davey](https://github.com/Snazzah/davey)) — Rust voice and DAVE E2EE

## License

Licensed under **AGPL-3.0** — see [`LICENSE`](LICENSE).
