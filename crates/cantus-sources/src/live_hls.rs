use std::collections::{HashSet, VecDeque};
use std::io::{self, Read, Seek, SeekFrom};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use symphonia::core::io::MediaSource;
use tokio::runtime::Handle;
use tokio::sync::watch;

const QUEUE: usize = 8;

#[derive(Default)]
struct HlsFlags {
    finite: Mutex<Option<bool>>,
    known: Condvar,
}

impl HlsFlags {
    fn set_finite(&self, finite: bool) {
        let mut state = self
            .finite
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.is_none() || finite {
            *state = Some(finite);
            drop(state);
            self.known.notify_all();
        }
    }

    fn is_finite(&self) -> bool {
        let state = self
            .finite
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(finite) = *state {
            return finite;
        }
        self.known
            .wait_timeout_while(state, Duration::from_secs(3), |value| value.is_none())
            .is_ok_and(|(state, _)| *state == Some(true))
    }
}

struct HlsState {
    rx: Receiver<Vec<u8>>,
    cancel: Option<watch::Sender<bool>>,
    buf: Vec<u8>,
    pos: usize,
    skip: u64,
}

pub struct HlsMediaSource {
    http: reqwest::Client,
    manifest_url: String,
    headers: Vec<(String, String)>,
    variant_hint: Option<String>,
    runtime: Handle,
    restart: bool,
    flags: Arc<HlsFlags>,
    state: Mutex<HlsState>,
}

impl HlsMediaSource {
    #[must_use]
    pub fn spawn(
        http: reqwest::Client,
        manifest_url: String,
        headers: Vec<(String, String)>,
    ) -> Self {
        Self::build(http, manifest_url, headers, None, false)
    }

    #[must_use]
    pub fn spawn_seekable(
        http: reqwest::Client,
        manifest_url: String,
        headers: Vec<(String, String)>,
    ) -> Self {
        Self::build(http, manifest_url, headers, None, true)
    }

    #[must_use]
    pub fn spawn_with_variant(
        http: reqwest::Client,
        manifest_url: String,
        headers: Vec<(String, String)>,
        variant_hint: Option<String>,
    ) -> Self {
        Self::build(http, manifest_url, headers, variant_hint, false)
    }

    fn build(
        http: reqwest::Client,
        manifest_url: String,
        headers: Vec<(String, String)>,
        variant_hint: Option<String>,
        restart: bool,
    ) -> Self {
        let flags = Arc::new(HlsFlags::default());
        let runtime = Handle::current();
        let (rx, cancel) = spawn_fetcher(
            &runtime,
            &http,
            &manifest_url,
            &headers,
            variant_hint.as_deref(),
            &flags,
        );
        Self {
            http,
            manifest_url,
            headers,
            variant_hint,
            runtime,
            restart,
            flags,
            state: Mutex::new(HlsState {
                rx,
                cancel: Some(cancel),
                buf: Vec::new(),
                pos: 0,
                skip: 0,
            }),
        }
    }

    fn restart_from_start(&self, state: &mut HlsState, skip: u64) {
        if let Some(cancel) = state.cancel.take() {
            let _ = cancel.send(true);
        }
        let (rx, cancel) = spawn_fetcher(
            &self.runtime,
            &self.http,
            &self.manifest_url,
            &self.headers,
            self.variant_hint.as_deref(),
            &self.flags,
        );
        state.rx = rx;
        state.cancel = Some(cancel);
        state.buf.clear();
        state.pos = 0;
        state.skip = skip;
    }
}

fn spawn_fetcher(
    runtime: &Handle,
    http: &reqwest::Client,
    manifest_url: &str,
    headers: &[(String, String)],
    variant_hint: Option<&str>,
    flags: &Arc<HlsFlags>,
) -> (Receiver<Vec<u8>>, watch::Sender<bool>) {
    let (tx, rx) = sync_channel(QUEUE);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    runtime.spawn(run_hls_fetcher(
        http.clone(),
        manifest_url.to_string(),
        headers.to_vec(),
        variant_hint.map(str::to_string),
        Arc::clone(flags),
        tx,
        cancel_rx,
    ));
    (rx, cancel_tx)
}

impl Read for HlsMediaSource {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("HLS receiver lock poisoned"))?;
        loop {
            if state.pos < state.buf.len() {
                let avail = &state.buf[state.pos..];
                if state.skip > 0 {
                    let skip = usize::try_from(state.skip.min(avail.len() as u64)).unwrap_or(0);
                    state.skip -= u64::try_from(skip).unwrap_or(0);
                    state.pos += skip;
                    continue;
                }
                let n = avail.len().min(out.len());
                out[..n].copy_from_slice(&avail[..n]);
                state.pos += n;
                return Ok(n);
            }
            match state.rx.recv_timeout(Duration::from_secs(15)) {
                Ok(chunk) => {
                    if !chunk.is_empty() {
                        state.buf = chunk;
                        state.pos = 0;
                    }
                }
                Err(_) => return Ok(0),
            }
        }
    }
}

impl Seek for HlsMediaSource {
    fn seek(&mut self, target: SeekFrom) -> io::Result<u64> {
        if !self.restart {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "HLS stream is not seekable",
            ));
        }
        let SeekFrom::Start(position) = target else {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "HLS stream only supports absolute seeks",
            ));
        };
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("HLS receiver lock poisoned"))?;
        self.restart_from_start(&mut state, position);
        Ok(position)
    }
}

impl MediaSource for HlsMediaSource {
    fn is_seekable(&self) -> bool {
        self.restart && self.flags.is_finite()
    }

    fn byte_len(&self) -> Option<u64> {
        None
    }
}

async fn fetch_text(
    http: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
) -> Option<String> {
    let mut req = http.get(url);
    for (k, v) in headers {
        req = req.header(k.as_str(), v.as_str());
    }
    req.send().await.ok()?.text().await.ok()
}

async fn fetch_bytes(
    http: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
) -> Result<Vec<u8>, reqwest::Error> {
    let mut req = http.get(url);
    for (k, v) in headers {
        req = req.header(k.as_str(), v.as_str());
    }
    req.send()
        .await?
        .error_for_status()?
        .bytes()
        .await
        .map(|b| b.to_vec())
}

async fn send_chunk(
    tx: &SyncSender<Vec<u8>>,
    cancel: &watch::Receiver<bool>,
    mut chunk: Vec<u8>,
) -> bool {
    loop {
        match tx.try_send(chunk) {
            Ok(()) => return true,
            Err(TrySendError::Full(returned)) => {
                chunk = returned;
                if *cancel.borrow() {
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(TrySendError::Disconnected(_)) => return false,
        }
    }
}

fn resolve_m3u8_url(base: &str, line: &str) -> String {
    if line.starts_with("http://") || line.starts_with("https://") {
        return line.to_string();
    }
    reqwest::Url::parse(base)
        .and_then(|u| u.join(line))
        .map_or_else(|_| line.to_string(), |u| u.to_string())
}

fn extract_attr<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let needle = format!("{key}=\"");
    let start = line.find(&needle)? + needle.len();
    let rest = &line[start..];
    let end = rest.find('"')?;
    Some(&rest[..end])
}

fn pick_media_playlist(master_url: &str, body: &str, variant_hint: Option<&str>) -> Option<String> {
    if let Some(hint) = variant_hint {
        let mut lines = body.lines().map(str::trim);
        while let Some(line) = lines.next() {
            if line.starts_with("#EXT-X-STREAM-INF")
                && line.contains(hint)
                && let Some(next) = lines.find(|l| !l.is_empty() && !l.starts_with('#'))
            {
                return Some(resolve_m3u8_url(master_url, next));
            }
        }
    }

    let mut audio_uri: Option<String> = None;
    for line in body.lines().map(str::trim) {
        if line.starts_with("#EXT-X-MEDIA:")
            && line.contains("TYPE=AUDIO")
            && let Some(uri) = extract_attr(line, "URI")
        {
            audio_uri = Some(resolve_m3u8_url(master_url, uri));
        }
    }
    if audio_uri.is_some() {
        return audio_uri;
    }

    let mut lines = body.lines().map(str::trim);
    while let Some(line) = lines.next() {
        if line.starts_with("#EXT-X-STREAM-INF")
            && let Some(next) = lines.find(|l| !l.is_empty() && !l.starts_with('#'))
        {
            return Some(resolve_m3u8_url(master_url, next));
        }
    }
    None
}

fn extract_ts_audio(data: &[u8], audio_pid: &mut Option<u16>) -> Vec<u8> {
    if data.first() != Some(&0x47) {
        if data.starts_with(b"ID3") && data.len() >= 10 {
            let size = (usize::from(data[6] & 0x7F) << 21)
                | (usize::from(data[7] & 0x7F) << 14)
                | (usize::from(data[8] & 0x7F) << 7)
                | usize::from(data[9] & 0x7F);
            let start = 10 + size;
            return if start < data.len() {
                data[start..].to_vec()
            } else {
                Vec::new()
            };
        }
        return data.to_vec();
    }
    let mut out = Vec::new();
    for pkt in data.as_chunks::<188>().0 {
        if pkt[0] != 0x47 {
            continue;
        }
        let pid = u16::from_be_bytes([pkt[1] & 0x1F, pkt[2]]);
        let pusi = (pkt[1] & 0x40) != 0;
        let afc = (pkt[3] >> 4) & 0x03;
        let offset = match afc {
            1 => 4,
            3 => 5 + usize::from(pkt[4]),
            _ => continue,
        };
        if offset >= 188 {
            continue;
        }
        let payload = &pkt[offset..];
        if pusi && payload.len() >= 9 && payload[0..3] == [0x00, 0x00, 0x01] {
            let stream_id = payload[3];
            if (0xC0..=0xDF).contains(&stream_id) {
                *audio_pid = Some(pid);
                let hdr_len = 9 + usize::from(payload[8]);
                if hdr_len < payload.len() {
                    out.extend_from_slice(&payload[hdr_len..]);
                }
            }
        } else if Some(pid) == *audio_pid {
            out.extend_from_slice(payload);
        }
    }
    out
}

fn parse_playlist(playlist: &str, media_url: &str) -> (u64, Vec<String>, Option<String>) {
    let mut target_secs = 2u64;
    let mut segments = Vec::new();
    let mut init = None;
    for raw in playlist.lines().map(str::trim) {
        if let Some(val) = raw.strip_prefix("#EXT-X-TARGETDURATION:")
            && let Ok(secs) = val.parse::<u64>()
        {
            target_secs = secs.clamp(1, 10);
        } else if raw.starts_with("#EXT-X-MAP:") {
            if let Some(uri) = extract_attr(raw, "URI") {
                init = Some(resolve_m3u8_url(media_url, uri));
            }
        } else if !raw.is_empty() && !raw.starts_with('#') {
            segments.push(resolve_m3u8_url(media_url, raw));
        }
    }
    (target_secs, segments, init)
}

async fn run_hls_fetcher(
    http: reqwest::Client,
    manifest_url: String,
    headers: Vec<(String, String)>,
    variant_hint: Option<String>,
    flags: Arc<HlsFlags>,
    tx: SyncSender<Vec<u8>>,
    cancel: watch::Receiver<bool>,
) {
    tracing::debug!("HLS fetcher started");
    let master_body = fetch_text(&http, &manifest_url, &headers).await;
    tracing::debug!(
        has_body = master_body.is_some(),
        "HLS master fetch completed"
    );
    let media_url = if let Some(body) = master_body
        && (body.contains("#EXT-X-STREAM-INF") || body.contains("#EXT-X-MEDIA"))
        && let Some(sub) = pick_media_playlist(&manifest_url, &body, variant_hint.as_deref())
    {
        tracing::debug!("HLS picked media playlist");
        sub
    } else {
        tracing::debug!("HLS using manifest URL directly");
        manifest_url.clone()
    };

    let mut seen = HashSet::new();
    let mut order = VecDeque::new();
    let mut audio_pid: Option<u16> = None;
    let mut sent_any = false;
    let mut init_sent = false;

    loop {
        if *cancel.borrow() {
            return;
        }
        let Some(playlist) = fetch_text(&http, &media_url, &headers).await else {
            break;
        };
        let (target_secs, mut segments, init_url) = parse_playlist(&playlist, &media_url);
        flags.set_finite(
            playlist.contains("#EXT-X-ENDLIST") || playlist.contains("#EXT-X-PLAYLIST-TYPE:VOD"),
        );
        if !init_sent
            && let Some(init_url) = init_url
            && let Ok(bytes) = fetch_bytes(&http, &init_url, &headers).await
            && !bytes.is_empty()
            && send_chunk(&tx, &cancel, bytes).await
        {
            init_sent = true;
        }

        if seen.is_empty() && !playlist.contains("#EXT-X-ENDLIST") && segments.len() > 3 {
            let skip_count = segments.len() - 3;
            for old in segments.drain(..skip_count) {
                if seen.insert(old.clone()) {
                    order.push_back(old);
                }
            }
        }

        for seg_url in segments {
            if *cancel.borrow() {
                return;
            }
            if !seen.insert(seg_url.clone()) {
                continue;
            }
            order.push_back(seg_url.clone());
            if order.len() > 1024
                && let Some(old) = order.pop_front()
            {
                seen.remove(&old);
            }

            let mut req = http.get(&seg_url);
            for (k, v) in &headers {
                req = req.header(k.as_str(), v.as_str());
            }
            match req.send().await {
                Ok(resp) if resp.status().is_success() => {
                    if let Ok(bytes) = resp.bytes().await {
                        let audio = extract_ts_audio(&bytes, &mut audio_pid);
                        if !audio.is_empty() {
                            if !send_chunk(&tx, &cancel, audio).await {
                                return;
                            }
                            sent_any = true;
                        }
                    }
                }
                Ok(resp) => {
                    tracing::warn!(status = %resp.status(), "HLS segment HTTP failure");
                    if !sent_any {
                        return;
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "HLS segment request error");
                    if !sent_any {
                        return;
                    }
                }
            }
        }

        if playlist.contains("#EXT-X-ENDLIST") {
            break;
        }
        tokio::time::sleep(Duration::from_secs(target_secs)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn variant_hint_prefers_the_matching_stream() {
        let master = "#EXTM3U\n\
            #EXT-X-STREAM-INF:BANDWIDTH=2000000\n\
            video.m3u8\n\
            #EXT-X-STREAM-INF:BANDWIDTH=128000,VIDEO=\"audio_only\"\n\
            audio.m3u8\n";
        assert_eq!(
            pick_media_playlist(
                "https://cdn.example/master.m3u8",
                master,
                Some("audio_only")
            )
            .as_deref(),
            Some("https://cdn.example/audio.m3u8")
        );
    }

    #[test]
    fn extracts_audio_pes_from_ts_packet() {
        let mut pkt = [0u8; 188];
        pkt[0] = 0x47;
        pkt[1] = 0x41; // PUSI + PID high 1
        pkt[2] = 0x00; // PID = 0x100
        pkt[3] = 0x10; // payload only
        pkt[4..8].copy_from_slice(&[0x00, 0x00, 0x01, 0xC0]); // audio stream_id
        pkt[12] = 0; // PES header data length = 0
        pkt[13..17].copy_from_slice(&[0xFF, 0xF1, 0x50, 0x80]); // ADTS header bytes
        let mut pid = None;
        let out = extract_ts_audio(&pkt, &mut pid);
        assert_eq!(pid, Some(0x100));
        assert_eq!(&out[..4], &[0xFF, 0xF1, 0x50, 0x80]);
    }

    #[test]
    fn keeps_audio_continuation_across_interleaved_video_pes() {
        let mut audio_start = [0u8; 188];
        audio_start[0] = 0x47;
        audio_start[1] = 0x41;
        audio_start[2] = 0x00;
        audio_start[3] = 0x10;
        audio_start[4..8].copy_from_slice(&[0x00, 0x00, 0x01, 0xC0]);
        audio_start[12] = 0;
        audio_start[13..17].copy_from_slice(&[0xFF, 0xF1, 0x50, 0x80]);

        let mut video = [0u8; 188];
        video[0] = 0x47;
        video[1] = 0x41;
        video[2] = 0x01;
        video[3] = 0x10;
        video[4..8].copy_from_slice(&[0x00, 0x00, 0x01, 0xE0]);

        let mut audio_rest = [0u8; 188];
        audio_rest[0] = 0x47;
        audio_rest[1] = 0x01;
        audio_rest[2] = 0x00;
        audio_rest[3] = 0x10;
        audio_rest[4..8].copy_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);

        let mut stream = Vec::new();
        stream.extend_from_slice(&audio_start);
        stream.extend_from_slice(&video);
        stream.extend_from_slice(&audio_rest);

        let mut pid = None;
        let out = extract_ts_audio(&stream, &mut pid);
        assert_eq!(pid, Some(0x100));
        assert_eq!(&out[..4], &[0xFF, 0xF1, 0x50, 0x80]);
        assert!(
            out.windows(4)
                .any(|window| window == [0xDE, 0xAD, 0xBE, 0xEF])
        );
    }
}
