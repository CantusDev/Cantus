# Gap report

Source of truth: `docs/parity.json` (100 items: 80 done, 2 partial, 0 missing, 2 plugin, 16 not applicable).
Reference: Lavalink 4.3.0 (`/tmp/opencode/Lavalink-ref`), Lavaplayer 2.2.7.

## Missing

None. Every audited Lavalink item is implemented, provided by an out-of-process
plugin, or documented as not applicable below.

## Partial

| # | Gap | Perbedaan | Dampak |
| --- | --- | --- | --- |
| 1 | `logging` | Cantus memakai `tracing`, bukan logback | Konfigurasi tidak portabel, perilaku setara |
| 2 | `ratelimit.*` / route planner | Route planner dipakai source plugin (IPC/Wasm); source built-in fetch langsung, `mark_failing` dan `searchTriggersFail` belum tersambung | Blokir IP untuk source built-in tidak berputar otomatis |

## Streaming (pengganti buffer penuh)

| Item | Perilaku |
| --- | --- |
| Source HTTP progresif | `HttpRangeSource` memakai `Range` + antrean 8 chunk; seek lewat reconnect, RSS datar |
| HLS TS (`niconico`, Vimeo TS) | `HlsMediaSource` streaming; seek memakai restart + skip, jadi lompatan jauh lebih lambat dari buffer penuh |
| HLS fMP4 (fallback SoundCloud, sebagian Vimeo) | tidak seekable; `seek` dan `position` mengembalikan error 400 alih-alih memuat seluruh file |
| Live HLS (Twitch) | tidak seekable |
| SoundCloud | transcoding `progressive` dipilih lebih dulu agar seekable; `hls` fMP4 hanya dipakai bila tidak ada progressive |

## Not applicable (keputusan sadar)

| Item | Alasan |
| --- | --- |
| `nonAllocatingFrameBuffer`, `resamplingQuality` | Pipeline audio Rust tidak punya padanan; key tidak lagi dikenali |
| `bufferDurationMs`, `frameBufferDurationMs`, `useSeekGhosting` | Knob buffer/seek JVM; tidak ada padanan, key tidak lagi dikenali |
| `youtubeSearchEnabled`, `youtubePlaylistLoadLimit`, `youtubeConfig` | Disediakan `cantus-yt`; key tidak lagi dikenali |
| `koe.*`, `plugins.*`, `@LavalinkPlugin` | Keputusan: tanpa plugin JVM |
| `AudioPluginInfoModifier` | Plugin Cantus mengembalikan track/playlist lengkap termasuk `pluginInfo`; tidak ada hook lintas-source |
| `AudioSourceManager`, `MediaContainerProbe`, `AudioFilterExtension` | Sudah ada padanan di protokol plugin Cantus |

## Implemented in this round

| Item | Behaviour |
| --- | --- |
| `soundcloudSearchEnabled` | `false` membuat `scsearch:` tidak lagi dikenali source SoundCloud |
| `soundcloudFilterOutPreviewTracks` | Menyaring track `SUB_HIGH_TIER` dari pencarian dan load tunggal |
| `httpConfig` | Proxy HTTP + basic auth untuk source `http` |

## Extensions beyond Lavalink

| Endpoint | Kegunaan |
| --- | --- |
| `GET /health` | Liveness probe tanpa auth (`status`, `version`, `uptimeSeconds`, `players`) |
| `GET /v4/loadsearch` | Padanan LavaSearch |
| `GET /v4/lyrics` | Padanan LavaLyrics |
| `GET /v4/plugins/status` | Status runtime plugin |
| `GET /v4/plugins/{name}/logs` | Tail log mentah plugin |
| `ANY /v4/plugins/{name}/{path}` | Proxy REST ke plugin |
