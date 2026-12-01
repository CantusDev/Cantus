# Cantus Polyglot Plugin SDK

Cantus supports plugins written in **any language** via two complementary mechanisms:

## 1. Out-of-Process JSON-RPC Stdio Plugins (`ipc_stdio`)
Ideal for **SourceManagers**, **Search providers**, and **Custom REST endpoints** (`/v4/plugins/<name>/*`).

- **Supported Languages**: **TypeScript (Bun / Node.js)**, **Rust**, **Python**, **Go** *(or any language that can read/write newline-delimited JSON on `stdin`/`stdout`)*.
- **Discovery**: Place a folder in `plugins/<your-plugin>/` with `plugin.toml`:

```toml
name = "my-source-plugin"
version = "0.1.0"
author = "You"
description = "Custom audio source in TypeScript/Python/Go/Rust"
capabilities = ["source_manager"]

[runtime]
kind = "ipc_stdio"
command = ["bun", "run", "index.ts"]
```

- **JSON-RPC Methods**:
  - **`handshake`**: receives `params.config` from `cantus.toml` (`[plugins.<name>]`) and returns `{ "name", "version", "source_names": [...] }`.
  - **`load_item`**: receives `params.identifier` and returns a Lavalink v4 `LoadResult` (`track`, `playlist`, `search`, `empty`, `error`). Plugins may leave `track.encoded` as `""` — `Cantus` automatically encodes `TrackInfo` into Lavalink v4 base64.
  - **`open_stream`**: receives `params.identifier` (and `params.uri`) and returns `{ "url": "...", "hint_ext": "mp4" | "mkv", "headers": { ... } }` (`headers` is optional and forwarded by `Cantus` when fetching the stream).

## 2. In-Process C ABI DSP Plugins (`dsp_cdylib`)
Ideal for custom **20ms PCM audio filters** (`left`, `right` f32 planar buffers at 48kHz).

- **Header**: [`crates/cantus-plugin-api/include/cantus_dsp.h`](../crates/cantus-plugin-api/include/cantus_dsp.h)
- **Supported Languages**: **Rust** (`#[no_mangle] extern "C"`), **C / C++**, **Zig**, **Go** (`cgo -buildmode=c-shared`).

```toml
name = "my-dsp-filter"
version = "0.1.0"

[runtime]
kind = "dsp_cdylib"
library = "libmy_dsp.so"
```
