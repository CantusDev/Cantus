use std::collections::{HashSet, VecDeque};
use std::io::{self, Read, Seek, SeekFrom};
use std::sync::Mutex;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::time::Duration;
use symphonia::core::io::MediaSource;

pub struct HlsMediaSource {
    rx: Mutex<Receiver<Vec<u8>>>,
    buf: Vec<u8>,
    pos: usize,
}

impl HlsMediaSource {
    pub fn spawn(
        http: reqwest::Client,
        manifest_url: String,
        headers: Vec<(String, String)>,
    ) -> Self {
        let (tx, rx) = sync_channel::<Vec<u8>>(8);
        tokio::spawn(async move {
            run_hls_fetcher(http, manifest_url, headers, tx).await;
        });
        Self {
            rx: Mutex::new(rx),
            buf: Vec::new(),
            pos: 0,
        }
    }
}

impl Read for HlsMediaSource {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        while self.pos >= self.buf.len() {
            let chunk = self
                .rx
                .lock()
                .map_err(|_| io::Error::other("HLS receiver lock poisoned"))?
                .recv_timeout(Duration::from_secs(15));
            match chunk {
                Ok(chunk) => {
                    if !chunk.is_empty() {
                        self.buf = chunk;
                        self.pos = 0;
                    }
                }
                Err(_) => return Ok(0),
            }
        }
        let avail = &self.buf[self.pos..];
        let n = avail.len().min(out.len());
        out[..n].copy_from_slice(&avail[..n]);
        self.pos += n;
        Ok(n)
    }
}

impl Seek for HlsMediaSource {
    fn seek(&mut self, _pos: SeekFrom) -> io::Result<u64> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "HLS stream is not seekable",
        ))
    }
}

impl MediaSource for HlsMediaSource {
    fn is_seekable(&self) -> bool {
        false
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

fn pick_media_playlist(master_url: &str, body: &str) -> Option<String> {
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
    let mut skip_non_audio = false;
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
                skip_non_audio = false;
                let hdr_len = 9 + usize::from(payload[8]);
                if hdr_len < payload.len() {
                    out.extend_from_slice(&payload[hdr_len..]);
                }
            } else {
                skip_non_audio = true;
            }
        } else if Some(pid) == *audio_pid && !skip_non_audio {
            out.extend_from_slice(payload);
        }
    }
    out
}

async fn run_hls_fetcher(
    http: reqwest::Client,
    manifest_url: String,
    headers: Vec<(String, String)>,
    tx: SyncSender<Vec<u8>>,
) {
    tracing::debug!("HLS fetcher started");
    let master_body = fetch_text(&http, &manifest_url, &headers).await;
    tracing::debug!(
        has_body = master_body.is_some(),
        "HLS master fetch completed"
    );
    let media_url = if let Some(body) = master_body
        && (body.contains("#EXT-X-STREAM-INF") || body.contains("#EXT-X-MEDIA"))
        && let Some(sub) = pick_media_playlist(&manifest_url, &body)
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

    loop {
        let Some(playlist) = fetch_text(&http, &media_url, &headers).await else {
            break;
        };
        let mut target_secs = 2u64;
        let mut segments = Vec::new();
        for raw in playlist.lines().map(str::trim) {
            if let Some(val) = raw.strip_prefix("#EXT-X-TARGETDURATION:")
                && let Ok(secs) = val.parse::<u64>()
            {
                target_secs = secs.clamp(1, 10);
            } else if !raw.is_empty() && !raw.starts_with('#') {
                segments.push(resolve_m3u8_url(&media_url, raw));
            }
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
                            if tx.send(audio).is_err() {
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
}
