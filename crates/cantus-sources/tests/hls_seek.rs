use cantus_sources::HlsMediaSource;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;
use symphonia::core::io::MediaSource;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct Fixture {
    playlist: String,
    segment_a: Vec<u8>,
    segment_b: Vec<u8>,
}

async fn respond(mut stream: TcpStream, path: &str, fixture: &Fixture) {
    let (status, content_type, body): (&str, &str, &[u8]) = match path {
        "/audio.m3u8" => (
            "200 OK",
            "application/vnd.apple.mpegurl",
            fixture.playlist.as_bytes(),
        ),
        "/seg0.bin" => ("200 OK", "application/octet-stream", &fixture.segment_a),
        "/seg1.bin" => ("200 OK", "application/octet-stream", &fixture.segment_b),
        _ => ("404 Not Found", "text/plain", &[]),
    };
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes()).await;
    let _ = stream.write_all(body).await;
    let _ = stream.shutdown().await;
}

async fn start_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fixture = Arc::new(Fixture {
        playlist: "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:2\n\
#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:2.0,\nseg0.bin\n#EXTINF:2.0,\nseg1.bin\n#EXT-X-ENDLIST\n"
            .to_string(),
        segment_a: vec![b'A'; 64],
        segment_b: vec![b'B'; 64],
    });
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let fixture = Arc::clone(&fixture);
            let mut request = Vec::new();
            let mut buf = [0u8; 512];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let Ok(n) = stream.read(&mut buf).await else {
                    break;
                };
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..n]);
            }
            let text = String::from_utf8_lossy(&request);
            let path = text
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .unwrap_or("/")
                .to_string();
            tokio::spawn(async move {
                respond(stream, &path, &fixture).await;
            });
        }
    });
    format!("http://{addr}/audio.m3u8")
}

#[tokio::test(flavor = "multi_thread")]
async fn seekable_hls_restarts_and_skips() {
    let url = start_server().await;
    let mut source = HlsMediaSource::spawn_seekable(reqwest::Client::new(), url, Vec::new());
    assert!(source.is_seekable());
    let mut head = [0u8; 10];
    source.read_exact(&mut head).unwrap();
    assert_eq!(&head, b"AAAAAAAAAA");
    assert_eq!(source.seek(SeekFrom::Start(70)).unwrap(), 70);
    let mut probe = [0u8; 5];
    source.read_exact(&mut probe).unwrap();
    assert_eq!(&probe, b"BBBBB");
    let mut rest = Vec::new();
    source.read_to_end(&mut rest).unwrap();
    assert_eq!(rest.len(), 53);
    assert!(rest.iter().all(|b| *b == b'B'));
}

#[tokio::test(flavor = "multi_thread")]
async fn live_hls_is_not_seekable() {
    let url = start_server().await;
    let mut source = HlsMediaSource::spawn(reqwest::Client::new(), url, Vec::new());
    assert!(!source.is_seekable());
    let mut head = [0u8; 4];
    source.read_exact(&mut head).unwrap();
    assert_eq!(&head, b"AAAA");
    let error = source.seek(SeekFrom::Start(10)).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
}
