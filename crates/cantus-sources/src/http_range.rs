use crate::registry::SourceError;
use futures_util::StreamExt;
use reqwest::header::{CONTENT_RANGE, CONTENT_TYPE, RANGE};
use reqwest::{Client, Response, StatusCode};
use std::io::{self, Read, Seek, SeekFrom};
use std::sync::Mutex;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError, sync_channel};
use std::time::Duration;
use symphonia::core::io::MediaSource;
use tokio::runtime::Handle;
use tokio::sync::watch;

const CHUNK_QUEUE: usize = 48;
const WINDOW_CAP: usize = 2 * 1024 * 1024;
const BACK_KEEP: usize = 1024 * 1024;
const FORWARD_SKIP_MAX: u64 = 2 * 1024 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(20);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const CHUNK_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_ATTEMPTS: u32 = 5;
/// Bounded Range requests stay within 1 MiB so signed media URLs that reject
/// open-ended ranges still stream in chunks.
const RANGE_CHUNK_BYTES: u64 = 1024 * 1024;

fn range_header(start: u64) -> String {
    let end = start.saturating_add(RANGE_CHUNK_BYTES).saturating_sub(1);
    format!("bytes={start}-{end}")
}

enum FetchEvent {
    Data(Vec<u8>),
    Eof,
    Error(String),
}

struct RangeState {
    rx: Receiver<FetchEvent>,
    cancel: Option<watch::Sender<bool>>,
    /// Sliding window of fetched bytes; `base` is the absolute offset of `buf[0]`.
    buf: Vec<u8>,
    pos: usize,
    base: u64,
    total: Option<u64>,
    content_type: Option<String>,
    eof: bool,
    restarts: u32,
}

pub struct HttpRangeSource {
    http: Client,
    url: String,
    headers: Vec<(String, String)>,
    runtime: Handle,
    state: Mutex<RangeState>,
}

impl HttpRangeSource {
    /// Opens a progressive HTTP source backed by `Range` requests.
    ///
    /// # Errors
    /// Returns [`SourceError::Http`] when the initial request fails or the server rejects it.
    pub async fn open(
        http: Client,
        url: String,
        headers: Vec<(String, String)>,
    ) -> Result<Self, SourceError> {
        let mut request = http.get(&url).header(RANGE, range_header(0));
        for (key, value) in &headers {
            request = request.header(key.as_str(), value.as_str());
        }
        let started = std::time::Instant::now();
        let response = request
            .send()
            .await
            .map_err(|e| SourceError::Http(e.to_string()))?;
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            let preview: String = body.chars().take(200).collect();
            return Err(SourceError::Http(format!("HTTP {status} ({preview})")));
        }
        let total = total_bytes(&response);
        tracing::debug!(
            elapsed = ?started.elapsed(),
            total = ?total,
            "HTTP range source opened"
        );
        let (tx, rx) = sync_channel(CHUNK_QUEUE);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let runtime = Handle::current();
        runtime.spawn(run_fetcher(
            http.clone(),
            url.clone(),
            headers.clone(),
            0,
            Some(response),
            tx,
            cancel_rx,
        ));
        Ok(Self {
            http,
            url,
            headers,
            runtime,
            state: Mutex::new(RangeState {
                rx,
                cancel: Some(cancel_tx),
                buf: Vec::new(),
                pos: 0,
                base: 0,
                total,
                content_type,
                eof: false,
                restarts: 0,
            }),
        })
    }

    #[must_use]
    pub fn content_type(&self) -> Option<String> {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.content_type.clone())
    }

    fn restart(&self, state: &mut RangeState, start: u64) {
        state.restarts = state.restarts.saturating_add(1);
        tracing::debug!(
            restarts = state.restarts,
            position = start,
            "HTTP range source reconnected"
        );
        if let Some(cancel) = state.cancel.take() {
            let _ = cancel.send(true);
        }
        state.buf.clear();
        state.pos = 0;
        state.base = start;
        state.eof = false;
        if let Some(total) = state.total
            && start >= total
        {
            state.eof = true;
            return;
        }
        let (tx, rx) = sync_channel(CHUNK_QUEUE);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        state.rx = rx;
        state.cancel = Some(cancel_tx);
        self.runtime.spawn(run_fetcher(
            self.http.clone(),
            self.url.clone(),
            self.headers.clone(),
            start,
            None,
            tx,
            cancel_rx,
        ));
    }

    fn absolute_position(state: &RangeState) -> u64 {
        state
            .base
            .saturating_add(u64::try_from(state.pos).unwrap_or(u64::MAX))
    }
}

impl Read for HttpRangeSource {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("HTTP range source lock poisoned"))?;
        let result = fill_buffer(&mut state, out);
        drop(state);
        result
    }
}

fn fill_buffer(state: &mut RangeState, out: &mut [u8]) -> io::Result<usize> {
    loop {
        if state.pos < state.buf.len() {
            let available = &state.buf[state.pos..];
            let n = available.len().min(out.len());
            out[..n].copy_from_slice(&available[..n]);
            state.pos += n;
            return Ok(n);
        }
        if state.eof {
            return Ok(0);
        }
        match state.rx.recv_timeout(READ_TIMEOUT) {
            Ok(FetchEvent::Data(chunk)) => {
                state.buf.extend_from_slice(&chunk);
                if state.buf.len() > WINDOW_CAP {
                    let drop = state.pos.saturating_sub(BACK_KEEP);
                    if drop > 0 {
                        state.buf.drain(..drop);
                        state.pos -= drop;
                        state.base = state
                            .base
                            .saturating_add(u64::try_from(drop).unwrap_or(u64::MAX));
                    }
                }
            }
            Ok(FetchEvent::Eof) => {
                state.eof = true;
                return Ok(0);
            }
            Ok(FetchEvent::Error(message)) => return Err(io::Error::other(message)),
            Err(RecvTimeoutError::Timeout) => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out waiting for HTTP stream data",
                ));
            }
            Err(RecvTimeoutError::Disconnected) => return Ok(0),
        }
    }
}

impl Seek for HttpRangeSource {
    fn seek(&mut self, target: SeekFrom) -> io::Result<u64> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("HTTP range source lock poisoned"))?;
        let result = seek_locked(self, &mut state, target);
        drop(state);
        result
    }
}

fn seek_locked(
    source: &HttpRangeSource,
    state: &mut RangeState,
    target: SeekFrom,
) -> io::Result<u64> {
    let current = HttpRangeSource::absolute_position(state);
    let requested = match target {
        SeekFrom::Start(pos) => pos,
        SeekFrom::Current(delta) => offset_position(current, delta)?,
        SeekFrom::End(delta) => {
            let total = state.total.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::Unsupported,
                    "stream length is unknown, cannot seek from the end",
                )
            })?;
            offset_position(total, delta)?
        }
    };
    let position = state.total.map_or(requested, |total| requested.min(total));
    if position == current && !state.eof {
        return Ok(position);
    }
    let window_end = state
        .base
        .saturating_add(u64::try_from(state.buf.len()).unwrap_or(u64::MAX));
    if position >= state.base && position <= window_end {
        state.pos = usize::try_from(position.saturating_sub(state.base)).unwrap_or(0);
        return Ok(position);
    }
    if position > window_end && !state.eof && position.saturating_sub(current) <= FORWARD_SKIP_MAX {
        skip_forward(state, position)?;
        return Ok(position);
    }
    source.restart(state, position);
    Ok(position)
}

fn skip_forward(state: &mut RangeState, target: u64) -> io::Result<()> {
    let mut scratch = [0u8; 16 * 1024];
    state.pos = state.buf.len();
    while HttpRangeSource::absolute_position(state) < target {
        let remaining = target - HttpRangeSource::absolute_position(state);
        let want = usize::try_from(remaining)
            .unwrap_or(usize::MAX)
            .min(scratch.len());
        if fill_buffer(state, &mut scratch[..want])? == 0 {
            break;
        }
    }
    Ok(())
}

impl MediaSource for HttpRangeSource {
    fn is_seekable(&self) -> bool {
        self.state.lock().is_ok_and(|state| state.total.is_some())
    }

    fn byte_len(&self) -> Option<u64> {
        self.state.lock().ok().and_then(|state| state.total)
    }
}

fn offset_position(base: u64, delta: i64) -> io::Result<u64> {
    let result = if delta >= 0 {
        base.checked_add(delta.cast_unsigned())
    } else {
        base.checked_sub(delta.unsigned_abs())
    };
    result.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek outside stream"))
}

fn total_bytes(response: &Response) -> Option<u64> {
    if let Some(total) = response
        .headers()
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|value| value.rsplit('/').next())
        .and_then(|value| value.trim().parse::<u64>().ok())
    {
        return Some(total);
    }
    if response.status() == StatusCode::OK {
        response.content_length()
    } else {
        None
    }
}

fn backoff(attempt: u32) -> Duration {
    Duration::from_millis(250u64.saturating_mul(1u64 << attempt.min(5)))
}

async fn send_event(
    tx: &SyncSender<FetchEvent>,
    cancel: &mut watch::Receiver<bool>,
    mut event: FetchEvent,
) -> bool {
    loop {
        match tx.try_send(event) {
            Ok(()) => return true,
            Err(TrySendError::Full(returned)) => {
                event = returned;
                tokio::select! {
                    _ = cancel.changed() => return false,
                    () = tokio::time::sleep(Duration::from_millis(5)) => {}
                }
            }
            Err(TrySendError::Disconnected(_)) => return false,
        }
    }
}

enum PumpOutcome {
    Finished,
    Interrupted,
    Cancelled,
}

async fn pump_stream(
    response: Response,
    start: &mut u64,
    tx: &SyncSender<FetchEvent>,
    cancel: &mut watch::Receiver<bool>,
) -> PumpOutcome {
    let skip = if response.status() == StatusCode::OK {
        *start
    } else {
        0
    };
    let mut skipped = 0u64;
    let mut stream = response.bytes_stream();
    loop {
        let next = tokio::select! {
            _ = cancel.changed() => return PumpOutcome::Cancelled,
            result = tokio::time::timeout(CHUNK_TIMEOUT, stream.next()) => if let Ok(next) = result {
                next
            } else {
                tracing::warn!(position = *start, "HTTP stream chunk timed out");
                return PumpOutcome::Interrupted;
            },
        };
        match next {
            Some(Ok(chunk)) => {
                let mut data: &[u8] = &chunk;
                if skipped < skip {
                    let need = skip.saturating_sub(skipped);
                    let len = u64::try_from(data.len()).unwrap_or(u64::MAX);
                    if len <= need {
                        skipped = skipped.saturating_add(len);
                        continue;
                    }
                    let offset = usize::try_from(need).unwrap_or(usize::MAX);
                    data = &data[offset..];
                    skipped = skip;
                }
                if data.is_empty() {
                    continue;
                }
                *start = start.saturating_add(u64::try_from(data.len()).unwrap_or(0));
                if !send_event(tx, cancel, FetchEvent::Data(data.to_vec())).await {
                    return PumpOutcome::Cancelled;
                }
            }
            Some(Err(error)) => {
                tracing::warn!(error = %error, position = *start, "HTTP stream chunk failed");
                return PumpOutcome::Interrupted;
            }
            None => return PumpOutcome::Finished,
        }
    }
}

async fn request_range(
    http: &Client,
    url: &str,
    headers: &[(String, String)],
    start: u64,
    tx: &SyncSender<FetchEvent>,
    cancel: &mut watch::Receiver<bool>,
) -> Option<Response> {
    let mut failures = 0u32;
    loop {
        if *cancel.borrow() {
            return None;
        }
        let mut request = http.get(url).header(RANGE, range_header(start));
        for (key, value) in headers {
            request = request.header(key.as_str(), value.as_str());
        }
        match tokio::time::timeout(REQUEST_TIMEOUT, request.send()).await {
            Ok(Ok(response)) if response.status().is_success() => return Some(response),
            Ok(Ok(response)) if response.status() == StatusCode::RANGE_NOT_SATISFIABLE => {
                send_event(tx, cancel, FetchEvent::Eof).await;
                return None;
            }
            Ok(Ok(response)) => {
                tracing::warn!(status = %response.status(), position = start, "HTTP range request failed");
                failures += 1;
                if failures >= MAX_ATTEMPTS {
                    send_event(
                        tx,
                        cancel,
                        FetchEvent::Error(format!("HTTP {}", response.status())),
                    )
                    .await;
                    return None;
                }
            }
            Ok(Err(error)) => {
                tracing::warn!(error = %error, position = start, "HTTP range request error");
                failures += 1;
                if failures >= MAX_ATTEMPTS {
                    send_event(tx, cancel, FetchEvent::Error(error.to_string())).await;
                    return None;
                }
            }
            Err(_) => {
                failures += 1;
                if failures >= MAX_ATTEMPTS {
                    send_event(
                        tx,
                        cancel,
                        FetchEvent::Error("HTTP range request timed out".into()),
                    )
                    .await;
                    return None;
                }
            }
        }
        tokio::time::sleep(backoff(failures)).await;
    }
}

async fn run_fetcher(
    http: Client,
    url: String,
    headers: Vec<(String, String)>,
    mut start: u64,
    mut initial: Option<Response>,
    tx: SyncSender<FetchEvent>,
    mut cancel: watch::Receiver<bool>,
) {
    let mut failures = 0u32;
    loop {
        if *cancel.borrow() {
            return;
        }
        let response = if let Some(response) = initial.take() {
            response
        } else {
            let Some(response) =
                request_range(&http, &url, &headers, start, &tx, &mut cancel).await
            else {
                return;
            };
            response
        };

        let partial = response.status() == StatusCode::PARTIAL_CONTENT;
        let total = total_bytes(&response);
        let before = start;
        match pump_stream(response, &mut start, &tx, &mut cancel).await {
            PumpOutcome::Cancelled => return,
            PumpOutcome::Finished => {
                let exhausted = total.is_some_and(|total| start >= total);
                if start > before {
                    failures = 0;
                }
                if !partial || exhausted {
                    send_event(&tx, &mut cancel, FetchEvent::Eof).await;
                    return;
                }
                if start == before {
                    failures += 1;
                    if failures >= MAX_ATTEMPTS {
                        send_event(
                            &tx,
                            &mut cancel,
                            FetchEvent::Error("HTTP range request returned no data".into()),
                        )
                        .await;
                        return;
                    }
                    tokio::time::sleep(backoff(failures)).await;
                }
                continue;
            }
            PumpOutcome::Interrupted => {}
        }
        failures += 1;
        if failures >= MAX_ATTEMPTS {
            send_event(
                &tx,
                &mut cancel,
                FetchEvent::Error("HTTP stream interrupted".into()),
            )
            .await;
            return;
        }
        tokio::time::sleep(backoff(failures)).await;
    }
}
