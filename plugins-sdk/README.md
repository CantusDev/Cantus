# Cantus Plugin SDK

Cantus supports polyglot plugins under `plugins/<name>/` via `plugin.toml` manifests (or auto-detected compiled binaries, `.wasm`, and `.so`/`.dll`/`.dylib` files).

## 1. Out-of-Process JSON-RPC (`ipc_process`)

Ideal for **source managers**, **search providers**, **root REST endpoints**, and **custom endpoints** (`/v4/plugins/<name>/*`) in any language that reads/writes newline-delimited JSON on `stdin`/`stdout` (Rust, Go, Bun/TypeScript, Node.js, Python, etc.).

```toml
name = "my-source-plugin"
manifest_version = 1
version = "0.1.0"
author = "You"
description = "Custom audio source plugin"

[runtime]
kind = "ipc_process"
command = ["bun", "run", "index.ts"]
```

`kind = "ipc_stdio"` is not accepted. There is one runtime kind for stdio plugins: `ipc_process`.

### Protocol

There is exactly one protocol version: `1`. A plugin that declares any other version, or omits it, is rejected at handshake with a log line naming both values.

Every message is one JSON object per line on `stdin`/`stdout`. Cantus sends:

```json
{ "id": 7, "method": "load_item", "params": { "identifier": "..." }, "timeoutMs": 30000 }
```

Reply with the same `id`:

```json
{ "id": 7, "result": null }
{ "id": 7, "error": { "code": "not_found", "message": "no such track" } }
```

- `id` is required on every response. There is no FIFO fallback; a response without an id is a protocol violation and is logged.
- `timeoutMs` is advisory. Cantus enforces its own timeout and sends `{ "method": "cancel", "params": { "id": 7 } }` on expiry. A late reply with a cancelled id is ignored silently.
- `ping` is required. It is used as the health check.
- `handshake` receives `params.protocol` and `params.config` (`[plugins.<name>]` from `cantus.toml`) and returns:

```json
{
  "name": "my-source-plugin",
  "version": "0.1.0",
  "source_names": ["my-source"],
  "roles": [],
  "protocol": 1,
  "capabilities": { "routeplanner": true, "http_proxy": false, "mirrors": false },
  "limits": { "max_inflight": 32, "max_response_bytes": 8388608 },
  "routes": [
    { "path": "/v4/loadstream", "methods": ["GET"], "streaming": true },
    { "path": "/v4/tracks/{id}", "methods": ["GET"] }
  ]
}
```

`limits.max_inflight` caps concurrent requests (default `1`) and `limits.max_response_bytes` caps a single response (default 8 MiB). Unknown capability keys are warned about and ignored. `roles` is optional; `["service"]` registers the plugin with the host broker.

### Root routes

A plugin can expose routes outside `/v4/plugins/<name>/` by returning them in the handshake's `routes` array. Buffered routes are handled through the plugin's `handle_http` method, streaming routes through `handle_http_stream`, and all routes require the normal `Authorization` header and never override a core route; core routes always win and unmatched requests fall through to the plugin table.

- `path` must start with `/`. `{name}` captures one segment and a trailing `{*name}` captures the remaining path (possibly empty).
- `methods` is optional; omitted or empty accepts every method. A path that matches another method returns `405` with `Allow`.
- The request passed to `handle_http` contains the actual root `path`, `query`, `headers`, `body`, and a `params` object with captured path parameters.
- `status`, response `headers`, and `body` returned by `handle_http` are forwarded to the HTTP client. Responses are buffered and size-limited.
- Set `"streaming": true` on a route to handle it with `handle_http_stream` instead. The host sends the same request object plus a host-assigned `stream_id`. Reply to the RPC with a response head, then send body chunks as notifications:

```json
{ "id": 7, "result": { "status": 200, "headers": { "content-type": "audio/mpeg" } } }
{ "method": "http_stream_chunk", "params": { "stream_id": "stream-1", "data": [1, 2, 3] } }
{ "method": "http_stream_chunk", "params": { "stream_id": "stream-1", "data": [4, 5] } }
{ "method": "http_stream_end", "params": { "stream_id": "stream-1" } }
```

`data` is a JSON byte array. A chunk is limited to one quarter of `limits.max_response_bytes` and at most 1 MiB. Send `http_stream_error` with `{ "stream_id", "message" }` to abort a stream after the head; the HTTP client sees a truncated body. If the client disconnects or the response body is dropped, Cantus sends `{ "method": "http_cancel", "params": { "stream_id": "..." } }`; stop producing chunks for that stream. Streaming routes are currently supported by `ipc_process` plugins only.

- Invalid route declarations are logged and ignored. Route changes on re-handshake are not hot-reloaded.

### Host functions

Plugins can call the node's source registry without reimplementing it by sending a `host_call` notification with their own id:

```json
{ "id": "h:1", "method": "host_call", "params": { "function": "sources.load_item", "params": { "identifier": "ytsearch:never gonna give you up" }, "timeoutMs": 5000 } }
```

The host replies with the same id and `result` or `error`:

```json
{ "id": "h:1", "result": { "loadType": "search", "data": [] } }
```

Available functions:

- **`sources.load_item`** — `{ "identifier": "..." }` returns a Lavalink v4 `LoadResult`.
- **`sources.load_search`** — `{ "query": "...", "types": ["track", "playlist"] }` returns a `SearchResult` or `null`.
- **`sources.load_lyrics`** — `{ "track": "<encoded track>", "skipTrackSource": false }` returns `Lyrics` or `null`.
- **`sources.open_stream`** — `{ "track": "<encoded track>" }` returns `{ "url", "headers", "hintExt" }` for URL-backed streams. Non-URL streams return `unsupported`.
- **`sources.open_stream_bytes`** — `{ "track": "<encoded track>", "maxBytes"?: int }` reads a non-URL source into `{ "bytesBase64", "byteLength", "hintExt", "url", "headers" }`. `maxBytes` defaults to 4 MiB and is capped at 8 MiB.
- **`audio.open`** — opens a plugin-owned decode session from exactly one of `track`, `url`, or `bytesBase64` (plus optional `hintExt`, `headers`, `startMs`, `endMs`, and `filters`). Returns `{ "id", "sampleRate", "channels", "frameSamples", "frameDurationMs", "seekable", "positionMs", "endMs", "durationMs", "hintExt" }`. Output is normalized to 48 kHz stereo with 20 ms frames. Starting a non-seekable stream after 0 ms returns `invalid_request`.
- **`audio.read`** — `{ "id", "frames"?: 1-50, "format"?: "s16le"|"f32le"|"opus", "quality"?: 0-10 }` returns `{ "format", "frames", "sampleRate", "channels", "frameSamples", "frameDurationMs", "positionMs", "nextPositionMs", "eof", "data"|"packets", "bytes" }`. PCM `data` and Opus `packets` are base64; `s16le`/`f32le` return interleaved stereo bytes and may end with a shorter partial block.
- **`audio.seek`** — `{ "id", "positionMs" }` seeks a seekable session and returns `{ "positionMs" }`.
- **`audio.update`** — `{ "id", "filters"?, "endMs"?: int|null }` replaces the filter chain when `filters` is present and updates or clears (`null`) the end limit, returning `{ "id", "positionMs", "endMs" }`.
- **`audio.close`** — `{ "id" }` releases a session and returns `{ "closed": bool }`.
- **`audio.list`** — `{}` returns the caller's active sessions with `id`, `seekable`, `positionMs`, `endMs`, and `durationMs`.
- **`audio.process`** — stateless PCM processing: `{ "pcmBase64", "format"?: "s16le"|"f32le", "outputFormat"?, "filters"?, "flush"? }` returns base64 PCM plus `bytes` and `frames`. Input is capped at 1 MiB and output at 8 MiB.
- **`audio.encode_opus`** — `{ "pcmBase64", "format"?: "s16le"|"f32le", "quality"?: 0-10 }` encodes whole 20 ms stereo frames and returns base64 Opus `packets`.
- **`sessions.list`** — `{}` returns an array of sessions with `sessionId`, `resuming`, `timeout`, and `players` (guild id list).
- **`sessions.get`** — `{ "sessionId": "..." }` returns one session summary, or `not_found`.
- **`sessions.update`** — `{ "sessionId": "...", "resuming"?: bool, "timeout"?: int }` applies session updates and returns `{ "resuming", "timeout" }`.
- **`players.list`** — `{ "sessionId"?: "..." }` returns an array of `{ "sessionId", "player" }` objects; omit `sessionId` to list every session.
- **`players.get`** — `{ "sessionId": "...", "guildId": "..." }` returns the Lavalink v4 `Player` object.
- **`players.update`** — `{ "sessionId": "...", "guildId": "...", "noReplace"?: bool, "body": PlayerUpdate }` creates or updates a player using the same fields and validation as `PATCH /v4/sessions/{session}/players/{guild}`, then returns the updated `Player`. Track changes decode and start playback asynchronously.
- **`players.destroy`** — `{ "sessionId": "...", "guildId": "..." }` disconnects and removes the player, returning `{ "destroyed": bool }`.

Audio sessions are owned by the calling plugin, capped at 16 concurrent sessions per plugin, expire after 300 seconds idle, and are released when the plugin restarts. `filters` uses the same `Filters` object as the player API, including equalizer/karaoke/timescale/vibrato/etc. and host-registered DSP plugin filters. Opening from `url` uses the host HTTP client and honors the stream egress policy below; `track` resolution excludes the caller's own source and also validates any returned URL.

Host call failures use `{ "code", "message" }` with `invalid_request`, `forbidden`, `not_found`, `unknown_method`, `source_error`, `unsupported`, `unavailable`, or `internal`. Host calls are independent of the service broker and are available to every plugin runtime. WASM guests use the equivalent `env.host_call(ptr, len)` import with `{ "function", "params", "timeoutMs"? }`; it returns `{ "result": ... }` or `{ "error": { "code", "message" } }`.

A plugin's host function access can be restricted in `cantus.toml`. Patterns match exact names or a trailing `*` prefix, and `denyHostFunctions` always wins:

```toml
[plugins.my-plugin.host]
allowHostFunctions = ["sources.*", "audio.*", "players.get", "players.update"]
denyHostFunctions = ["players.destroy"]
```

The defaults allow every host function (`allowHostFunctions = ["*"]`).

### Services

A plugin with `roles: ["service"]` exposes methods to other plugins instead of a source. A caller sends a notification with its own id:

```json
{ "id": "p:1", "method": "call_service", "params": { "service": "cantus-js-utils", "method": "js.eval", "params": { "code": "1+1" }, "timeoutMs": 5000 } }
```

The host replies with the same id and `result` or `error`. Provider methods are namespaced by the provider (for example `js.*`). Broker depth is one: a service plugin cannot call another service. The host may reject a call with `service_unknown`, `service_unavailable`, `service_denied`, `service_busy`, `service_depth`, `service_timeout`, `service_request_too_large`, or `service_invalid_request`.

Caller access is per provider:

```toml
[plugins.cantus-js-utils.host]
allowCallers = ["*"]          # default: every plugin
maxRequestBytes = 8388608     # default: 8 MiB
```

### Stream egress policy

The node fetches URLs returned by `open_stream` and `open_stream_bytes`, and URLs supplied to `audio.open` directly or returned while resolving an audio `track`. A plugin can be limited to an explicit host set; deny entries win and the policy is checked before any request is made:

```toml
[plugins.cantus-yt.host]
allowStreamHosts = ["*"]                 # default: every HTTP(S) host
denyStreamHosts = ["localhost", "*.internal"]
```

`*.example.com` matches subdomains only. Non-HTTP(S) URLs are rejected. The check covers the URL returned by the plugin; HLS playlists and HTTP redirects can still reference other hosts. Wasm plugins currently run with the default policy.

### Errors

Every error is `{ "code", "message" }`. The known codes are `invalid_request`, `unknown_method`, `unsupported`, `not_found`, `cancelled`, `forbidden`, `unavailable`, `internal`, and `source_error`.

### Source methods

- **`load_item`** — receives `params.identifier`, returns a Lavalink v4 `LoadResult` (`track`, `playlist`, `search`, `empty`, `error`); `track.encoded` may be `""` (Cantus encodes it automatically).
- **`open_stream`** — receives `params.identifier` / `params.uri`, returns `{ "url", "hint_ext", "headers"? }`. `is_hls` and `bytes_base64` are also supported. Plugins that only resolve metadata can return `{ "mirror": ["query", ...] }` and Cantus searches those queries through the registered mirror sources.
- **`load_lyrics`** — optional; return `null` when the source has no lyrics.

### Route planner

When the node has a route planner and the plugin advertises `capabilities.routeplanner`, Cantus injects `params.routePlannerAddress` into `load_item`, `open_stream`, and `load_lyrics`. The plugin must bind its outbound HTTP client to that address and echo the actual address as `local_address` in the response. Cantus logs a warning on a mismatch and binds its own media fetch to the same address.

Plugins without the capability keep working with a one-time warning, unless `strictPluginRoutePlanner = true` is set in `[cantus.server.ratelimit]`, in which case the call fails instead.

### Logging contract

- `stdout` is protocol-only. Non-JSON output is still forwarded to the main log as a warning, never discarded.
- Write human logs to `stderr`. Cantus parses `TRACE`/`DEBUG`/`INFO`/`WARN`/`ERROR` prefixes, JSON logs (`{"level","message"}`), logfmt (`level=...`), panic/stack-trace continuation lines, and strips ANSI colors.
- Structured logs can also be sent on `stdout` without blocking RPC:

```json
{ "method": "log", "params": { "level": "warn", "message": "rate limited" } }
```

- Every line is forwarded to the main Cantus log at target `cantus::plugin` with the plugin name and PID, and a raw timestamped copy is appended to `logs/plugins/<name>.log`.
- Plugin log verbosity defaults to `trace`; set `pluginLevel` in `[logging]` or `plugin` / `"cantus::plugin"` in `[logging.level]` to change it. Plugin tables under `[plugins.<name>]` carry functional configuration only, never logging levels.

### Diagnostics

- `GET /v4/plugins/status` returns protocol, PID, state, log path, restarts, RPC errors, last error, and route planner capability per plugin. `GET /v4/plugins/<name>/logs` returns the last 200 captured lines.
- Prometheus exposes `cantus_plugin_up`, `cantus_plugin_restarts_total`, and `cantus_plugin_rpc_errors_total`.
- A plugin that exits or stops answering `ping` is restarted with exponential backoff. After five failed attempts it is quarantined and reported in the status endpoint and metrics.

### Conformance suite

`cantus-plugin-conformance` runs an executable spec against any IPC plugin command. It checks the handshake, protocol version, typed capabilities, limits, route declarations, error shape, `ping`, unknown-method errors, `load_item`, `open_stream`, optional methods, `handle_http` and streaming `handle_http_stream`, concurrent request IDs, cancellation, clean stdout, process health, and stderr capture. Plugins that declare a streaming route must implement `handle_http_stream`.

```bash
cargo run -p cantus-plugin-conformance -- ./my-plugin
cargo run -p cantus-plugin-conformance -- --json --timeout-secs 5 -- python3 plugin.py
```

Exit code `0` means no failures. Add the command to CI so a plugin cannot regress silently.

The repository also ships `scripts/livetest.sh`, which boots a real Cantus node with a mock plugin and verifies the status endpoint, log capture, HTTP proxy, buffered and streaming root routes, metrics, raw log file, and the conformance suite end to end.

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

## 3. WebAssembly (`wasm`)

Wasm plugins use the same JSON-RPC methods as IPC plugins and can declare root `routes` in their handshake. They can import `env.log(level, ptr, len)` (0 trace, 1 debug, 2 info, 3 warn, 4 error) to write to the main log and `env.host_call(ptr, len)` to call the host functions. They can only perform HTTP through the host `env.http_request` import, so host-mediated media fetch is bound to the route planner address, but the guest's own sockets cannot be.
