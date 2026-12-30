# Plugin ecosystem

Cantus does not run Lavalink JVM plugins. This is a deliberate decision: a JVM
runtime embedded in the node would add hundreds of megabytes of resident memory,
GC pauses on the audio path, and a native crash surface that an out-of-process
design avoids entirely.

Plugins are supported through the Cantus plugin protocol instead. That protocol
runs each plugin in its own process, so a crashing or leaking plugin is
quarantined rather than taking the node down.

## Mapping

| Lavalink plugin | What it provides | Cantus equivalent |
| --- | --- | --- |
| LavaSrc | Spotify, Deezer, Apple Music, Yandex sources | `cantus-src` |
| youtube-source | YouTube source | `cantus-yt` |
| LavaLyrics | `GET /v4/lyrics` | Built in |
| LavaSearch | `GET /v4/loadsearch` | Built in |
| skybot | PornHub source, `pluginInfo` | Source covered; `pluginInfo` comes from the plugin's own load result |
| `AudioPluginInfoModifier` | Adds `pluginInfo` to items from other sources | Plugin load results already carry `pluginInfo`; no cross-source hook |

## Plugin API surface

| Lavalink interface | Covered by |
| --- | --- |
| `PluginEventHandler` | Plugin lifecycle and player events |
| `AudioFilterExtension` | `pluginFilters` and the DSP plugin ABI |
| `RestInterceptor`, custom Spring controllers | Plugin-owned routes via `ANY /v4/plugins/{name}/{path}`, plus declared root routes handled by buffered `handle_http` or streaming `handle_http_stream`; core routes cannot be intercepted |
| `AudioPluginInfoModifier` | Plugin load results carry `pluginInfo`; cross-source modification is not part of the out-of-process model |
| `AudioSourceManager`, `MediaContainerProbe` | Cantus source managers |
| Cross-plugin services (shared JS runtime, cipher solver) | Host service broker: `roles: ["service"]` plus `call_service` |

Plugins can also declare root HTTP routes (`routes` in the handshake) so new
node endpoints do not have to be hard-coded in core. Root routes share the
normal auth middleware, support captured path parameters, and never shadow core
routes. Buffered routes use `handle_http`; routes marked `streaming` use
`handle_http_stream`, which returns a response head and then emits body chunks
until `http_stream_end` or `http_stream_error` (currently IPC plugins only).
Small plugins can delegate work back to the node with `host_call` functions:
source lookups and byte reads (`sources.*`), PCM decoding, processing, seeking,
and Opus encoding through stateful `audio.*` sessions, session inspection and
updates (`sessions.*`), and player inspection, updates, and destruction
(`players.*`). Host function access can be restricted per plugin with
`allowHostFunctions` and `denyHostFunctions` under `[plugins.<name>.host]`;
deny wins. Audio filters use Cantus' full filter chain, including DSP plugin
filters loaded by the host.

Services are out-of-process too. A plugin declares `roles: ["service"]` in its
handshake and is registered by name; other plugins call it through the host
instead of spawning their own sidecar. Access is limited by
`[plugins.<name>.host]` (`allowCallers`, `maxRequestBytes`) and service plugins
cannot call other services, so the broker depth stays at one.

The same policy table gates stream egress. `allowStreamHosts` and
`denyStreamHosts` are enforced before the node fetches a URL returned by
`open_stream` / `open_stream_bytes` or opened by `audio.open`, so a plugin
cannot turn the node into an SSRF proxy for arbitrary hosts. Deny entries win,
and only HTTP(S) URLs are accepted.

## If JVM support is ever revisited

Only as a separate process, never in-process. Gate it behind a manifest runtime
kind so the core stays free of JVM dependencies, and keep it opt-in.
