# Cantus Plugin SDK

Cantus supports polyglot plugins under `plugins/<name>/` via `plugin.toml` manifests (or auto-detected compiled binaries, `.wasm`, and `.so`/`.dll`/`.dylib` files).

## 1. Out-of-Process JSON-RPC (`ipc_process`)

Ideal for **source managers**, **search providers**, and **custom REST endpoints** (`/v4/plugins/<name>/*`) in any language that reads/writes newline-delimited JSON on `stdin`/`stdout` (Rust, Go, Bun/TypeScript, Node.js, Python, etc.).

```toml
name = "my-source-plugin"
version = "0.1.0"
author = "You"
description = "Custom audio source plugin"
capabilities = ["source"]

[runtime]
kind = "ipc_process"
command = ["bun", "run", "index.ts"]
```

- **`handshake`** — receives `params.config` from `[plugins.<name>]` in `cantus.toml`, returns `{ "name", "version", "source_names": [...] }`
- **`load_item`** — receives `params.identifier`, returns a Lavalink v4 `LoadResult` (`track`, `playlist`, `search`, `empty`, `error`); `track.encoded` may be `""` (Cantus encodes it automatically)
- **`open_stream`** — receives `params.identifier` / `params.uri`, returns `{ "url", "hint_ext", "headers"? }`

## 2. In-Process C ABI DSP (`dsp_cdylib`)

Ideal for real-time **20 ms PCM audio filters** (`left`, `right` `f32` planar buffers at 48 kHz) in Rust, C/C++, Zig, or Go (`cgo -buildmode=c-shared`).

- **C Header**: [`crates/cantus-plugin-api/include/cantus_dsp.h`](../crates/cantus-plugin-api/include/cantus_dsp.h)

```toml
name = "my-dsp-filter"
version = "0.1.0"

[runtime]
kind = "dsp_cdylib"
library = "libmy_dsp.so"
```
