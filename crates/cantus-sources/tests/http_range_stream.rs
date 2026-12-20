use cantus_audio::format::{FRAME_SAMPLES, PcmBuffer};
use cantus_sources::HttpRangeSource;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use symphonia::core::io::MediaSource;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn make_wav(duration_ms: u32) -> Vec<u8> {
    let sample_rate = 48_000u32;
    let num_samples = usize::try_from(sample_rate * duration_ms / 1000).unwrap();
    let data_size = u32::try_from(num_samples * 4).unwrap();
    let mut buf = Vec::with_capacity(44 + usize::try_from(data_size).unwrap());
    buf.extend_from_slice(b"RIFF");
    buf.extend_from_slice(&(36 + data_size).to_le_bytes());
    buf.extend_from_slice(b"WAVEfmt ");
    buf.extend_from_slice(&16u32.to_le_bytes());
    buf.extend_from_slice(&1u16.to_le_bytes());
    buf.extend_from_slice(&2u16.to_le_bytes());
    buf.extend_from_slice(&sample_rate.to_le_bytes());
    buf.extend_from_slice(&(sample_rate * 4).to_le_bytes());
    buf.extend_from_slice(&4u16.to_le_bytes());
    buf.extend_from_slice(&16u16.to_le_bytes());
    buf.extend_from_slice(b"data");
    buf.extend_from_slice(&data_size.to_le_bytes());
    for i in 0..num_samples {
        let sample = i16::try_from(i % 2000).unwrap();
        buf.extend_from_slice(&sample.to_le_bytes());
        buf.extend_from_slice(&sample.to_le_bytes());
    }
    buf
}

fn range_start(request: &str) -> Option<usize> {
    let line = request
        .lines()
        .find(|line| line.to_ascii_lowercase().starts_with("range:"))?;
    let value = line.split_once('=')?.1.trim();
    let start = value.split_once('-')?.0.trim();
    start.parse().ok()
}

async fn respond(
    mut stream: TcpStream,
    data: Arc<Vec<u8>>,
    honor_range: bool,
    requests: Arc<AtomicUsize>,
    chunk_delay_ms: u64,
) {
    requests.fetch_add(1, Ordering::Relaxed);
    let mut request = Vec::new();
    let mut buf = [0u8; 1024];
    while !request.windows(4).any(|window| window == b"\r\n\r\n") {
        let Ok(n) = stream.read(&mut buf).await else {
            return;
        };
        if n == 0 {
            return;
        }
        request.extend_from_slice(&buf[..n]);
    }
    let text = String::from_utf8_lossy(&request);
    let requested = range_start(&text).unwrap_or(0).min(data.len());
    let start = if honor_range { requested } else { 0 };
    let body = &data[start..];
    let (status, extra) = if honor_range && requested > 0 {
        (
            "206 Partial Content",
            format!(
                "Content-Range: bytes {requested}-{}/{}\r\n",
                data.len().saturating_sub(1),
                data.len()
            ),
        )
    } else {
        ("200 OK", "Accept-Ranges: bytes\r\n".to_string())
    };
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: audio/wav\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes()).await;
    for chunk in body.chunks(8192) {
        if stream.write_all(chunk).await.is_err() {
            return;
        }
        if chunk_delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(chunk_delay_ms)).await;
        }
    }
    let _ = stream.shutdown().await;
}

async fn start_server(data: Vec<u8>, honor_range: bool) -> (String, Arc<AtomicUsize>) {
    start_server_with_delay(data, honor_range, 0).await
}

async fn start_server_with_delay(
    data: Vec<u8>,
    honor_range: bool,
    chunk_delay_ms: u64,
) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let data = Arc::new(data);
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&requests);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let data = Arc::clone(&data);
            let requests = Arc::clone(&counter);
            tokio::spawn(respond(stream, data, honor_range, requests, chunk_delay_ms));
        }
    });
    (format!("http://{addr}/audio.wav"), requests)
}

#[tokio::test(flavor = "multi_thread")]
async fn range_source_streams_seeks_and_decodes() {
    let wav = make_wav(100);
    let total = wav.len();
    let (url, _requests) = start_server(wav.clone(), true).await;
    let mut source = HttpRangeSource::open(reqwest::Client::new(), url, Vec::new())
        .await
        .unwrap();

    assert_eq!(source.byte_len(), Some(u64::try_from(total).unwrap()));
    let mut head = [0u8; 44];
    source.read_exact(&mut head).unwrap();
    assert_eq!(&head[..4], b"RIFF");

    source.seek(SeekFrom::Start(4096)).unwrap();
    let mut probe = [0u8; 64];
    source.read_exact(&mut probe).unwrap();
    assert_eq!(&probe[..], &wav[4096..4160]);
}

#[tokio::test(flavor = "multi_thread")]
async fn range_source_recovers_when_server_ignores_range() {
    let wav = make_wav(60);
    let (url, _requests) = start_server(wav.clone(), false).await;
    let mut source = HttpRangeSource::open(reqwest::Client::new(), url, Vec::new())
        .await
        .unwrap();

    let mut probe = [0u8; 32];
    source.seek(SeekFrom::Start(1024)).unwrap();
    source.read_exact(&mut probe).unwrap();
    assert_eq!(&probe[..], &wav[1024..1056]);
}

#[tokio::test(flavor = "multi_thread")]
async fn range_source_decodes_audio_through_symphonia() {
    let wav = make_wav(100);
    let (url, _requests) = start_server(wav, true).await;
    let source = HttpRangeSource::open(reqwest::Client::new(), url, Vec::new())
        .await
        .unwrap();
    let mut decoder =
        cantus_audio::open_decoder(Box::new(source), Some("wav"), None, Vec::new(), None).unwrap();
    let mut pcm = PcmBuffer::with_capacity(FRAME_SAMPLES);
    assert!(decoder.read_frame(&mut pcm).unwrap());
    assert_eq!(pcm.len(), FRAME_SAMPLES);
}

#[tokio::test(flavor = "multi_thread")]
async fn range_source_serves_nearby_seeks_without_reconnecting() {
    let wav = make_wav(20_000);
    let (url, requests) = start_server(wav.clone(), true).await;
    let mut source = HttpRangeSource::open(reqwest::Client::new(), url, Vec::new())
        .await
        .unwrap();

    let mut head = vec![0u8; 131_072];
    source.read_exact(&mut head).unwrap();
    assert_eq!(head, wav[..131_072]);

    source.seek(SeekFrom::Current(-65_536)).unwrap();
    let mut back = [0u8; 32];
    source.read_exact(&mut back).unwrap();
    assert_eq!(&back[..], &wav[131_072 - 65_536..131_072 - 65_536 + 32]);
    assert_eq!(
        requests.load(Ordering::Relaxed),
        1,
        "backward seek inside the window must not reconnect"
    );

    source.seek(SeekFrom::Start(3_500_000)).unwrap();
    let mut far = [0u8; 32];
    source.read_exact(&mut far).unwrap();
    assert_eq!(&far[..], &wav[3_500_000..3_500_032]);
    assert_eq!(
        requests.load(Ordering::Relaxed),
        2,
        "seek beyond the skip bound must open one new range request"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn forward_seek_reuses_the_open_stream() {
    let wav = make_wav(8000);
    let (url, requests) = start_server_with_delay(wav.clone(), true, 1).await;
    let mut source = HttpRangeSource::open(reqwest::Client::new(), url, Vec::new())
        .await
        .unwrap();

    let mut head = vec![0u8; 65_536];
    source.read_exact(&mut head).unwrap();
    assert_eq!(head, wav[..65_536]);

    source.seek(SeekFrom::Start(1_200_000)).unwrap();
    let mut far = [0u8; 4096];
    source.read_exact(&mut far).unwrap();
    assert_eq!(&far[..], &wav[1_200_000..1_204_096]);
    assert_eq!(
        requests.load(Ordering::Relaxed),
        1,
        "forward seek within the skip bound must reuse the stream"
    );
}

async fn respond_bounded(mut stream: TcpStream, data: Arc<Vec<u8>>, requests: Arc<AtomicUsize>) {
    requests.fetch_add(1, Ordering::Relaxed);
    let mut request = Vec::new();
    let mut buf = [0u8; 1024];
    while !request.windows(4).any(|window| window == b"\r\n\r\n") {
        let Ok(n) = stream.read(&mut buf).await else {
            return;
        };
        if n == 0 {
            return;
        }
        request.extend_from_slice(&buf[..n]);
    }
    let text = String::from_utf8_lossy(&request);
    let range = text
        .lines()
        .find(|line| line.to_ascii_lowercase().starts_with("range:"))
        .and_then(|line| line.split_once('='))
        .map(|(_, value)| value.trim());
    let Some((start, end)) = range.and_then(|value| value.split_once('-')) else {
        let _ = stream
            .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
            .await;
        return;
    };
    let Ok(start) = start.trim().parse::<usize>() else {
        return;
    };
    let Some(end) = end.trim().parse::<usize>().ok() else {
        let _ = stream
            .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
        return;
    };
    let end = end.min(data.len().saturating_sub(1));
    if start > end || start >= data.len() {
        let _ = stream
            .write_all(b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
        return;
    }
    let body = &data[start..=end];
    let header = format!(
        "HTTP/1.1 206 Partial Content\r\nContent-Type: audio/wav\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        data.len(),
        body.len()
    );
    let _ = stream.write_all(header.as_bytes()).await;
    let _ = stream.write_all(body).await;
    let _ = stream.shutdown().await;
}

async fn start_bounded_server(data: Vec<u8>) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let data = Arc::new(data);
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&requests);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let data = Arc::clone(&data);
            let requests = Arc::clone(&counter);
            tokio::spawn(respond_bounded(stream, data, requests));
        }
    });
    (format!("http://{addr}/audio.wav"), requests)
}

#[tokio::test(flavor = "multi_thread")]
async fn range_source_streams_bounded_chunks_when_open_range_is_rejected() {
    let wav = make_wav(6500);
    let (url, requests) = start_bounded_server(wav.clone()).await;
    let mut source = HttpRangeSource::open(reqwest::Client::new(), url, Vec::new())
        .await
        .unwrap();

    assert_eq!(source.byte_len(), Some(u64::try_from(wav.len()).unwrap()));
    let mut got = vec![0u8; wav.len()];
    source.read_exact(&mut got).unwrap();
    assert_eq!(got, wav);
    assert!(requests.load(Ordering::Relaxed) >= 2);
}
