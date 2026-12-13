use cantus_protocol::{DecodedTrackData, LoadResult};
use cantus_sources::{
    NicoAudioSourceManager, SourceManager, TwitchAudioSourceManager, VimeoAudioSourceManager,
};
use std::io::Read;
use std::time::Duration;

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

fn read_head(source: &mut dyn Read, want: usize) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    while out.len() < want {
        match source.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => out.extend_from_slice(&buf[..n]),
        }
    }
    out
}

fn decoded(track: &cantus_protocol::Track) -> DecodedTrackData {
    DecodedTrackData::decode_base64(&track.encoded).unwrap()
}

async fn load(manager: &dyn SourceManager, uri: &str) -> Option<cantus_protocol::Track> {
    match manager.load_item(uri).await.unwrap() {
        Some(LoadResult::Track(track)) => Some(track),
        _ => None,
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires network access"]
async fn vimeo_loads_and_opens_a_stream() {
    let manager = VimeoAudioSourceManager::new(client());
    let track = load(&manager, "https://vimeo.com/76979871").await.unwrap();
    assert_eq!(track.info.source_name, "vimeo");
    assert!(track.info.length > 0);

    let mut stream = manager.open_stream(&decoded(&track)).await.unwrap();
    let head = read_head(stream.source.as_mut(), 32 * 1024);
    assert!(head.len() > 1024, "got {} bytes", head.len());
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires network access"]
async fn niconico_loads_and_opens_a_stream() {
    let manager = NicoAudioSourceManager::new(client());
    let track = load(&manager, "https://www.nicovideo.jp/watch/sm9")
        .await
        .unwrap();
    assert_eq!(track.info.source_name, "niconico");
    assert!(track.info.length > 0);

    let mut stream = manager.open_stream(&decoded(&track)).await.unwrap();
    let head = read_head(stream.source.as_mut(), 32 * 1024);
    assert!(head.len() > 1024, "got {} bytes", head.len());
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires network access"]
async fn twitch_streams_live_audio() {
    let manager = TwitchAudioSourceManager::new(client());
    let Some(track) = load(&manager, "https://www.twitch.tv/amazonmusic").await else {
        return;
    };
    assert_eq!(track.info.source_name, "twitch");
    assert!(track.info.is_stream);

    let mut stream = manager.open_stream(&decoded(&track)).await.unwrap();
    let head = read_head(stream.source.as_mut(), 16 * 1024);
    assert!(head.len() > 1024, "got {} bytes", head.len());
}
