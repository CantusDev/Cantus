# Lavalink v4 parity

Cantus targets the Lavalink v4 protocol surface. This file tracks what is
implemented, what is intentionally delegated to plugins, and what is still
missing.

## HTTP API

| Route | Status | Notes |
| --- | --- | --- |
| `GET /version` | done | Returns the Lavalink-compatible API version. |
| `GET /v4/info` | done | Version, build time, git data, source managers, filters, plugins. |
| `GET /v4/stats` | done | `frameStats` is omitted while no frame data is tracked, matching Lavalink. |
| `GET /v4/loadtracks` | done | Track, playlist, search, empty, and error results. |
| `GET /v4/decodetrack` | done | Accepts `encodedTrack` and the legacy `track` alias. |
| `POST /v4/decodetracks` | done | Batch decoding. |
| `GET /v4/lyrics` | done | Track-source lyrics with `skipTrackSource`. |
| `POST /v4/sessions/{id}/players/{guild}/lyrics/subscribe` | done | Emits `LyricsFoundEvent`/`LyricsNotFoundEvent` and streams `LyricsLineEvent`. |
| `DELETE /v4/sessions/{id}/players/{guild}/lyrics/subscribe` | done | |
| `GET /v4/sessions/{id}/players/{guild}/track/lyrics` | done | |
| `GET /v4/sessions/{id}/players` | done | |
| `GET /v4/sessions/{id}/players/{guild}` | done | |
| `PATCH /v4/sessions/{id}/players/{guild}` | done | `track`, legacy `encodedTrack`/`identifier`, `noReplace`, `endTime`, filters, voice. |
| `DELETE /v4/sessions/{id}/players/{guild}` | done | |
| `PATCH /v4/sessions/{id}` | done | Resuming and timeout. |
| `GET /v4/routeplanner/status` | done | All four strategies. |
| `POST /v4/routeplanner/free/address` | done | |
| `POST /v4/routeplanner/free/all` | done | |
| `GET /v4/websocket` | done | `ready`, `playerUpdate`, `stats`, `event`. |
| `GET /health` | extension | Unauthenticated liveness probe: `status`, `version`, `uptimeSeconds`, `players`. |
| Error responses | done | `timestamp`, `status`, `error`, `message`, `path`, plus `trace` when `?trace=true`. |

Cantus also exposes `GET /v4/loadsearch` and the plugin diagnostics routes
`GET /v4/plugins/status`, `GET /v4/plugins/{name}/logs`, and
`/v4/plugins/{name}/{*path}`. `loadsearch` returns the LavaSearch shape; the
built-in fallback fills `tracks` and `playlists`, so `albums`, `artists`, and
`texts` stay empty until a source plugin implements native multi-type search.
The plugin diagnostics routes are extensions, not Lavalink routes.

`/v4/stats` reports process memory, not a JVM heap. By default `used` is the
resident set of Cantus plus its plugin processes, `allocated` and `reservable`
are host RAM, and `free` is host-available memory. Setting
`memoryBudget = "512MB"` under `[cantus.server]` replaces `allocated` and
`reservable` with that budget, which makes `used / allocated` behave like a JVM
heap ratio for clients that compute memory pressure.

## WebSocket

| Feature | Status | Notes |
| --- | --- | --- |
| `ready` with `sessionId` | done | |
| Resuming and replay | done | Header `Session-Id`, `session-resumed` response header. |
| `playerUpdate` interval | done | Configurable with `playerUpdateInterval`. |
| `stats` every 60s | done | Includes frame stats. |
| Track events | done | Start, end, exception, stuck. |
| Lyrics events | done | `LyricsFoundEvent`, `LyricsNotFoundEvent`, `LyricsLineEvent`. |
| `WebSocketClosedEvent` | done | |
| Client-to-server ops | not required | Lavalink v4 is server-push; player commands use REST. |

## Track codec

| Feature | Status | Notes |
| --- | --- | --- |
| Version 1/2/3 decode | done | |
| Version 3 encode | done | |
| Java modified UTF-8 | done | |
| Unicode and emoji | done | Covered by tests. |
| Malformed payload handling | done | Returns errors instead of panicking. |
| Property-based roundtrip | done | `crates/cantus-protocol/tests/track_codec_props.rs`. |

## Filters

All Lavalink v4 filters are implemented: `volume`, `equalizer`, `karaoke`,
`timescale`, `tremolo`, `vibrato`, `distortion`, `rotation`, `channelMix`,
`lowPass`, plus plugin filters.

## Sources

| Source | Status | Notes |
| --- | --- | --- |
| `http` | done | Includes M3U playlists and HLS. |
| `local` | done | |
| `soundcloud` | done | |
| `bandcamp` | done | |
| `twitch` | done | GraphQL metadata and live HLS audio-only playback. |
| `vimeo` | done | API metadata with player-config and HLS fallback. |
| `niconico` | done | Guest watch API, domand access rights, and HLS playback. Lavalink's `nico` key is accepted as an alias; the default is `false`. |
| `youtube` | plugin | Provided by `cantus-yt`; not built into the node. |
| `spotify`, `deezer`, etc. | plugin | Provided by `cantus-src` and similar source plugins. |

## Route planner

| Strategy | Status | Notes |
| --- | --- | --- |
| `Rotating` | done | Switches on ban, keeps the current address otherwise. |
| `Nano` | done | Nanosecond offset, clock-driven. |
| `RotatingNano` | done | Nanosecond offset with `/64` block rotation on ban. |
| `Balancing` | done | Random address per request. |

The planner is applied to plugin source managers that advertise the
`routeplanner` capability: the node picks the address and passes it to the
plugin. Built-in source managers fetch directly and do not select a planner
address, and failures are not fed back with `mark_failing`, so
`searchTriggersFail` has no effect yet. The REST surface (`/status`,
`/free/address`, `/free/all`) behaves like Lavalink.

## Client plugin-name gating

`lavalink-client` and similar clients decide whether to call the lyrics and
LavaSearch APIs by looking for plugin names in `/v4/info`. Cantus implements
those APIs natively, so `plugins` also lists `lavasrc-plugin`,
`lavalyrics-plugin`, and `lavasearch-plugin` as compatibility descriptors
(version `0.1.0`). Real out-of-process plugins are listed next to them. These
entries advertise the HTTP surface only; no JVM plugin is loaded. Set
`search = false` or `lyrics = false` under
`[cantus.server.internalPlugins]` to hide the matching descriptor and disable
the `/v4/loadsearch` or `/v4/lyrics` routes respectively. Both default to
`true`.
| `retryLimit` | done | Retries source calls on ban before returning the error. |
| `free/address`, `free/all` | done | |

## Plugin runtime

| Feature | Status | Notes |
| --- | --- | --- |
| Protocol `1` | done | IDs, deadlines, cancellation, `max_inflight`; legacy FIFO replies are rejected. |
| Conformance suite | done | `cargo run -p cantus-plugin-conformance`. |
| Restart, backoff, quarantine | done | |
| Route planner injection | done | Capability-gated, optional strict mode. |
| Logs and status | done | `/v4/plugins/status`, `/v4/plugins/{name}/logs`. |
| Wasm and C ABI | done | Separate runtimes. |

## Observability

| Metric | Type | Meaning |
| --- | --- | --- |
| `lavalink_players_total` | gauge | Connected players. |
| `lavalink_playing_players_total` | gauge | Players currently playing audio. |
| `lavalink_sessions_total` | gauge | Active and resumable sessions. |
| `lavalink_session_pending_events` | gauge | Events buffered for resume replay. |
| `lavalink_events_sent_total` | counter | Events queued for session delivery. |
| `lavalink_session_event_drops_total` | counter | Resume events dropped from a full buffer. |
| `lavalink_tracks_played_total` | counter | Played tracks by source and guild. |
| `lavalink_item_load_results_total` | counter | Load results by source and result type. |
| `cantus_plugin_up` | gauge | Plugin availability per plugin. |
| `cantus_plugin_restarts_total` | counter | Plugin restarts per plugin. |
| `cantus_plugin_rpc_errors_total` | counter | Failed plugin RPC calls per plugin. |

## Plugin protocol

Cantus plugins speak a single protocol version, `1`, over newline-delimited
JSON on stdin/stdout. Handshake declares typed `capabilities`
(`routeplanner`, `http_proxy`, `mirrors`), `roles` (`service`), `limits`
(`max_inflight`, `max_response_bytes`), and optional root HTTP `routes`
(including an optional `streaming` flag); errors are `{"code","message"}`
objects; every response carries the request `id`; timed-out calls are
cancelled and late replies are dropped. A plugin that declares a different
version is rejected at handshake with the declared and expected versions in the
main log. The manifest schema is also versioned (`manifest_version = 1`);
`kind = "ipc_stdio"` is gone.

Plugins with the `service` role are registered with the host broker. Any other
plugin calls one with a `call_service` notification carrying its own `p:*` id;
the provider namespaces its methods (for example `js.eval`). Broker depth is one:
service plugins cannot call services. The host returns `service_timeout`,
`service_unavailable`, `service_unknown`, `service_denied`, `service_busy`,
`service_depth`, `service_request_too_large`, or `service_invalid_request`.
Caller access is configured per provider with `allowCallers` (default `["*"]`)
and `maxRequestBytes` (default 8 MiB) under `[plugins.<name>.host]`. The same
table controls stream egress: `allowStreamHosts` (default `["*"]`) and
`denyStreamHosts` (deny wins) are checked before the node fetches an
`open_stream`/`open_stream_bytes` URL or an `audio.open` URL, and non-HTTP(S)
URLs are rejected. Plugins can call host functions through a `host_call`
notification: `sources.load_item`, `sources.load_search`, `sources.load_lyrics`,
`sources.open_stream`, `sources.open_stream_bytes`, `audio.open`, `audio.read`,
`audio.seek`, `audio.update`, `audio.close`, `audio.list`, `audio.process`,
`audio.encode_opus`, `sessions.list`, `sessions.get`, `sessions.update`,
`players.list`, `players.get`, `players.update`, and `players.destroy`. Host
access is gated by `allowHostFunctions` / `denyHostFunctions` (default `["*"]`,
deny wins).
Plugins can mount authenticated root endpoints declared in handshake `routes`
without editing core; buffered routes use `handle_http` and routes with
`"streaming": true` use `handle_http_stream` with `http_stream_chunk`,
`http_stream_end`, `http_stream_error`, and `http_cancel`.

## Not implemented or out of scope

All audited items are done or mapped to an equivalent except two partial
items: `logging` (`tracing` versus logback) and route-planner coverage for
built-in source managers. `AudioPluginInfoModifier` is not applicable because
Cantus plugins return their own complete track/playlist JSON, including
`pluginInfo`.
Unknown configuration keys are ignored, so old audio tuning keys no longer
appear in the schema or produce startup warnings.

SoundCloud search and preview filtering are configured with
`soundcloudSearchEnabled` and `soundcloudFilterOutPreviewTracks`.
`soundcloudFilterOutPreviewTracks` removes preview-only (`SUB_HIGH_TIER`)
tracks from searches and single-track loads. `httpConfig` applies an HTTP proxy
(with optional basic auth) to the `http` source.

- Lavalink JVM plugins are not supported; see
  [`docs/plugin-ecosystem.md`](plugin-ecosystem.md).
- SponsorBlock and similar playback extensions are plugin territory.
- Built-in YouTube playback is intentionally not compiled into Cantus.
- Discord voice and DAVE behavior requires a real voice gateway and is not
  covered by offline CI.

## Live verification status

Offline conformance and fixture tests cover the protocol. Live probes are
best-effort and recorded separately because third-party services change.

| Probe | Last result |
| --- | --- |
| `cantus-yt` search | pass |
| `cantus-yt` stream | blocked by YouTube 403 on the test IP |
| `cantus-src` Spotify/Deezer metadata | pass |
| `cantus-src` Deezer/Spotify mirror stream | pass |
| `cantus-src` lyrics | pass |
| Service broker (`cantus-js-utils` via a probe plugin) | pass |
| Stream egress policy | pass (denied before any fetch) |
| `lavalink-client` lyrics/search gating | pass (compat plugin names in `/v4/info`) |
| `cantus-yt` cipher calls via broker | pass (emits `call_service`; stream stays 403 on the test IP) |
| Twitch live channel | pass (best-effort) |
| Vimeo video | pass (best-effort) |
| NicoNico video | pass (best-effort) |
