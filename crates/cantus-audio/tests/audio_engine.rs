use cantus_audio::decoder::{NextFrame, OpusFrameEncoder};
use cantus_audio::filters::FilterChain;
use cantus_audio::format::{FRAME_SAMPLES, PcmBuffer, SAMPLE_RATE};
use cantus_audio::{AudioPlayer, PlayerEvent, SymphoniaDecoder};
use cantus_audio::{SharedAudioPlayer, spawn_playback_clock};
use cantus_protocol::{
    AudioTrackEndReason, Band, ChannelMix, Distortion, Filters, Karaoke, LowPass, Omissible,
    Rotation, Timescale, Track, TrackInfo, Tremolo, Vibrato,
};
use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

fn make_sine_wav(freq_hz: u32, duration_ms: u32) -> Vec<u8> {
    let num_samples = usize::try_from(SAMPLE_RATE * duration_ms / 1000).unwrap();
    let data_size = u32::try_from(num_samples * 2 * 2).unwrap();
    let mut buf = Vec::with_capacity(44 + usize::try_from(data_size).unwrap());
    buf.extend_from_slice(b"RIFF");
    buf.extend_from_slice(&(36 + data_size).to_le_bytes());
    buf.extend_from_slice(b"WAVEfmt ");
    buf.extend_from_slice(&16u32.to_le_bytes());
    buf.extend_from_slice(&1u16.to_le_bytes()); // PCM
    buf.extend_from_slice(&2u16.to_le_bytes()); // stereo
    buf.extend_from_slice(&SAMPLE_RATE.to_le_bytes());
    buf.extend_from_slice(&(SAMPLE_RATE * 4).to_le_bytes());
    buf.extend_from_slice(&4u16.to_le_bytes());
    buf.extend_from_slice(&16u16.to_le_bytes());
    buf.extend_from_slice(b"data");
    buf.extend_from_slice(&data_size.to_le_bytes());

    let period = usize::try_from((SAMPLE_RATE / freq_hz.max(1)).max(2)).unwrap();
    for i in 0..num_samples {
        let phase = i32::try_from(i % period).unwrap();
        let period_i32 = i32::try_from(period).unwrap();
        let sample = i16::try_from((phase * 16000 / period_i32) - 8000).unwrap();
        buf.extend_from_slice(&sample.to_le_bytes());
        buf.extend_from_slice(&sample.to_le_bytes());
    }
    buf
}

#[test]
fn all_ten_filters_process_without_nan_or_panic() {
    let filters = Filters {
        volume: 0.8f32.into(),
        equalizer: vec![
            Band {
                band: 0,
                gain: 0.25,
            },
            Band {
                band: 5,
                gain: -0.15,
            },
        ]
        .into(),
        karaoke: Some(Karaoke::default()).into(),
        timescale: Some(Timescale {
            speed: 1.1,
            pitch: 0.95,
            rate: 1.0,
        })
        .into(),
        tremolo: Some(Tremolo::default()).into(),
        vibrato: Some(Vibrato::default()).into(),
        distortion: Some(Distortion {
            scale: 0.5,
            ..Default::default()
        })
        .into(),
        rotation: Some(Rotation { rotation_hz: 0.5 }).into(),
        channel_mix: Some(ChannelMix::default()).into(),
        low_pass: Some(LowPass::default()).into(),
        plugin_filters: HashMap::new(),
    };

    let mut chain = FilterChain::from_protocol(filters, &HashMap::new());
    assert!(chain.is_enabled());

    let mut pcm = PcmBuffer::zeroed(FRAME_SAMPLES);
    for i in 0..FRAME_SAMPLES {
        let s = (f32::from(u16::try_from(i).unwrap()) * 0.05).sin() * 0.5;
        pcm.channels[0][i] = s;
        pcm.channels[1][i] = s;
    }

    chain.process(&mut pcm.channels, 0, FRAME_SAMPLES);
    assert!(pcm.channels[0].iter().all(|s| s.is_finite()));
    assert!(pcm.channels[1].iter().all(|s| s.is_finite()));
}

#[test]
fn timescale_rate_resamples_continuously_without_frame_discontinuities() {
    let frames = 50usize;
    let input_samples = frames * FRAME_SAMPLES;
    let mut chain = FilterChain::from_protocol(
        Filters {
            timescale: Some(Timescale {
                speed: 1.0,
                pitch: 1.0,
                rate: 0.9,
            })
            .into(),
            ..Filters::default()
        },
        &HashMap::new(),
    );
    let mut pending = PcmBuffer::with_capacity(FRAME_SAMPLES * 2);
    let mut frame = PcmBuffer::zeroed(FRAME_SAMPLES);
    for frame_index in 0..frames {
        for i in 0..FRAME_SAMPLES {
            let sample_index = frame_index * FRAME_SAMPLES + i;
            let index = f32::from(u16::try_from(sample_index).unwrap());
            let sample = (std::f32::consts::TAU * 440.0 * index / 48_000.0).sin() * 0.5;
            frame.channels[0][i] = sample;
            frame.channels[1][i] = sample;
        }
        chain.process_input(&mut frame.channels, 0, FRAME_SAMPLES, &mut pending);
    }
    chain.flush(&mut pending);

    let expected_len = (input_samples * 10).div_ceil(9);
    assert!(
        pending.len().abs_diff(expected_len) <= 1,
        "rate 0.9 should stretch duration: got {}, expected {expected_len}",
        pending.len()
    );
    let max_step = pending.channels[0]
        .windows(2)
        .map(|pair| (pair[1] - pair[0]).abs())
        .fold(0.0f32, f32::max);
    assert!(
        max_step < 0.1,
        "resampled waveform must stay continuous across frame boundaries, max step {max_step}"
    );
}

#[test]
fn wav_decode_and_opus_encode_pipeline() {
    let wav = make_sine_wav(440, 100);
    let mut decoder = SymphoniaDecoder::open(Box::new(Cursor::new(wav)), Some("wav")).unwrap();
    let mut encoder = OpusFrameEncoder::new(10).unwrap();
    let mut pcm = PcmBuffer::with_capacity(FRAME_SAMPLES);

    let mut frames = 0;
    while decoder.read_frame(&mut pcm).unwrap() {
        assert_eq!(pcm.len(), FRAME_SAMPLES);
        let opus = encoder.encode_pcm(&pcm).unwrap();
        assert_ne!(opus, [0u8; 0]);
        frames += 1;
    }
    assert_eq!(frames, 5); // 100ms / 20ms = 5 frames
}

#[test]
fn player_timescale_slows_track_and_finishes_cleanly() {
    let wav = make_sine_wav(440, 300);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut player = AudioPlayer::new(
        "session".into(),
        "999".into(),
        Arc::new(HashMap::new()),
        tx,
        5000,
        10,
    )
    .unwrap();
    player.set_filters(Filters {
        timescale: Some(Timescale {
            speed: 1.0,
            pitch: 1.0,
            rate: 0.9,
        })
        .into(),
        ..Filters::default()
    });
    player
        .play(
            test_track(300),
            Box::new(Cursor::new(wav)),
            Some("wav"),
            None,
            None,
        )
        .unwrap();
    let frames = drain_player(&mut player, 1000);
    assert_eq!(frames, 17);
    let events = collect_events(&mut rx);
    assert!(events.iter().any(|event| matches!(
        event,
        PlayerEvent::TrackEnd {
            reason: AudioTrackEndReason::Finished,
            ..
        }
    )));
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, PlayerEvent::TrackException { .. }))
    );
}

#[test]
fn audio_player_lifecycle_emits_start_and_end() {
    let wav = make_sine_wav(440, 60);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut player = AudioPlayer::new(
        "session".into(),
        "999".into(),
        Arc::new(HashMap::new()),
        tx,
        5000,
        10,
    )
    .unwrap();

    let track = Track {
        encoded: "test".into(),
        info: TrackInfo {
            identifier: "test".into(),
            is_seekable: true,
            author: "Tester".into(),
            length: 60,
            is_stream: false,
            position: 0,
            title: "Sine".into(),
            uri: None,
            source_name: "local".into(),
            artwork_url: None,
            isrc: None,
        },
        plugin_info: serde_json::Map::default(),
        user_data: serde_json::Map::default(),
    };

    player
        .play(track, Box::new(Cursor::new(wav)), Some("wav"), None, None)
        .unwrap();

    let mut opus_packets = 0;
    while let Some(pkt) = player.provide_opus_frame() {
        assert_ne!(pkt, [0u8; 0]);
        opus_packets += 1;
    }
    assert_eq!(opus_packets, 3); // 60ms / 20ms = 3 frames

    match rx.try_recv().unwrap() {
        PlayerEvent::TrackStart {
            session_id,
            guild_id,
            ..
        } => {
            assert_eq!(session_id, "session");
            assert_eq!(guild_id, "999");
        }
        other => panic!("expected TrackStart, got {other:?}"),
    }
    assert!(matches!(
        rx.try_recv().unwrap(),
        PlayerEvent::TrackEnd { .. }
    ));
}

fn test_track(length_ms: i64) -> Track {
    Track {
        encoded: "test".into(),
        info: TrackInfo {
            identifier: "test".into(),
            is_seekable: true,
            author: "Tester".into(),
            length: length_ms,
            is_stream: false,
            position: 0,
            title: "Sine".into(),
            uri: None,
            source_name: "local".into(),
            artwork_url: None,
            isrc: None,
        },
        plugin_info: serde_json::Map::default(),
        user_data: serde_json::Map::default(),
    }
}

fn drain_player(player: &mut AudioPlayer, limit: usize) -> usize {
    let mut frames = 0;
    while player.current_track().is_some() && frames < limit {
        if player.provide_opus_frame().is_some() {
            frames += 1;
        } else {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    frames
}

fn collect_events(rx: &mut mpsc::UnboundedReceiver<PlayerEvent>) -> Vec<PlayerEvent> {
    let mut events = Vec::new();
    while let Ok(event) = rx.try_recv() {
        events.push(event);
    }
    events
}

#[test]
fn volume_and_filter_updates_keep_buffered_audio() {
    let wav = make_sine_wav(440, 6000);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut player = AudioPlayer::new(
        "session".into(),
        "999".into(),
        Arc::new(HashMap::new()),
        tx,
        5000,
        10,
    )
    .unwrap();
    player
        .play(
            test_track(6000),
            Box::new(Cursor::new(wav)),
            Some("wav"),
            None,
            None,
        )
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let mut frames = 0;
    for _ in 0..10 {
        assert!(player.provide_opus_frame().is_some());
        frames += 1;
    }
    player.set_volume(80);
    player.set_filters(Filters {
        volume: Omissible::Present(0.5),
        ..Filters::default()
    });
    frames += drain_player(&mut player, 1000);
    assert_eq!(frames, 300);
    let events = collect_events(&mut rx);
    assert!(events.iter().any(|event| matches!(
        event,
        PlayerEvent::TrackEnd {
            reason: AudioTrackEndReason::Finished,
            ..
        }
    )));
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, PlayerEvent::TrackException { .. }))
    );
}

#[test]
fn volume_update_after_worker_eof_finishes_cleanly() {
    let wav = make_sine_wav(440, 60);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut player = AudioPlayer::new(
        "session".into(),
        "999".into(),
        Arc::new(HashMap::new()),
        tx,
        5000,
        10,
    )
    .unwrap();
    player
        .play(
            test_track(60),
            Box::new(Cursor::new(wav)),
            Some("wav"),
            None,
            None,
        )
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    player.set_volume(80);
    let frames = drain_player(&mut player, 100);
    assert_eq!(frames, 3);
    let events = collect_events(&mut rx);
    assert!(events.iter().any(|event| matches!(
        event,
        PlayerEvent::TrackEnd {
            reason: AudioTrackEndReason::Finished,
            ..
        }
    )));
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, PlayerEvent::TrackException { .. }))
    );
}

#[tokio::test]
async fn playback_clock_advances_without_voice_and_yields_to_pacer() {
    let wav = make_sine_wav(440, 2000);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let player: SharedAudioPlayer = Arc::new(parking_lot::Mutex::new(
        AudioPlayer::new(
            "session".into(),
            "999".into(),
            Arc::new(HashMap::new()),
            tx,
            5000,
            10,
        )
        .unwrap(),
    ));
    spawn_playback_clock(&player);
    player
        .lock()
        .play(
            test_track(2000),
            Box::new(Cursor::new(wav)),
            Some("wav"),
            None,
            None,
        )
        .unwrap();

    tokio::time::sleep(Duration::from_millis(300)).await;
    let position = player.lock().position_ms();
    assert!(
        (100..=900).contains(&position),
        "playback should advance in real time without a voice pacer, got {position}ms"
    );

    player.lock().pacer_attached();
    let frozen = player.lock().position_ms();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        player.lock().position_ms(),
        frozen,
        "offline clock must not consume frames while an RTP pacer owns the player"
    );

    player.lock().pacer_detached();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let resumed = player.lock().position_ms();
    assert!(
        resumed >= frozen + 120,
        "clock should resume after the voice pacer detaches: frozen={frozen} resumed={resumed}"
    );

    player.lock().set_paused(true);
    let paused_at = player.lock().position_ms();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        player.lock().position_ms(),
        paused_at,
        "paused playback must not advance while offline"
    );

    player.lock().stop();
    let _ = collect_events(&mut rx);
}

#[tokio::test]
async fn playback_clock_finishes_track_without_voice() {
    let wav = make_sine_wav(440, 300);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let player: SharedAudioPlayer = Arc::new(parking_lot::Mutex::new(
        AudioPlayer::new(
            "session".into(),
            "999".into(),
            Arc::new(HashMap::new()),
            tx,
            5000,
            10,
        )
        .unwrap(),
    ));
    spawn_playback_clock(&player);
    player
        .lock()
        .play(
            test_track(300),
            Box::new(Cursor::new(wav)),
            Some("wav"),
            None,
            None,
        )
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while player.lock().current_track().is_some() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        player.lock().current_track().is_none(),
        "track should reach the end without a voice connection"
    );
    let events = collect_events(&mut rx);
    assert!(events.iter().any(|event| matches!(
        event,
        PlayerEvent::TrackEnd {
            reason: AudioTrackEndReason::Finished,
            ..
        }
    )));
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, PlayerEvent::TrackException { .. }))
    );
}

const OPUS_WEBM: &[u8] = include_bytes!("fixtures/opus_1s.webm");

fn raw_opus_packets() -> Vec<Vec<u8>> {
    let mut decoder =
        SymphoniaDecoder::open(Box::new(Cursor::new(OPUS_WEBM.to_vec())), Some("webm")).unwrap();
    let mut pcm = PcmBuffer::with_capacity(FRAME_SAMPLES);
    let mut packets = Vec::new();
    loop {
        match decoder.read_next(&mut pcm, true).unwrap() {
            NextFrame::Opus(packet) => packets.push(packet),
            NextFrame::Pcm => panic!("opus webm must stay in passthrough"),
            NextFrame::Eof => break,
        }
    }
    packets
}

fn drain_until_end(player: &mut AudioPlayer, limit: usize) -> Vec<Vec<u8>> {
    let mut frames = Vec::new();
    while player.current_track().is_some() && frames.len() < limit {
        if let Some(frame) = player.provide_opus_frame() {
            frames.push(frame);
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    frames
}

#[test]
fn opus_passthrough_forwards_source_packets_until_volume_changes() {
    let expected = raw_opus_packets();
    assert!(expected.len() >= 50);
    assert!(expected.iter().all(|packet| packet.len() > 1));

    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut player = AudioPlayer::new(
        "session".into(),
        "999".into(),
        Arc::new(HashMap::new()),
        tx,
        5000,
        10,
    )
    .unwrap();
    player
        .play(
            test_track(1000),
            Box::new(Cursor::new(OPUS_WEBM.to_vec())),
            Some("webm"),
            None,
            None,
        )
        .unwrap();
    std::thread::sleep(Duration::from_millis(120));

    let mut sent = Vec::new();
    for _ in 0..5 {
        let frame = loop {
            if let Some(frame) = player.provide_opus_frame() {
                break frame;
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        sent.push(frame);
    }
    assert_eq!(sent, expected[..5]);

    player.set_volume(80);
    sent.extend(drain_until_end(&mut player, 200));
    assert_eq!(sent.len(), expected.len());
    assert_eq!(sent[..5], expected[..5]);
    assert_ne!(sent[5..], expected[5..]);

    let events = collect_events(&mut rx);
    assert!(events.iter().any(|event| matches!(
        event,
        PlayerEvent::TrackEnd {
            reason: AudioTrackEndReason::Finished,
            ..
        }
    )));
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, PlayerEvent::TrackException { .. }))
    );
}

#[test]
fn opus_passthrough_seeks_and_falls_back_when_filters_are_enabled() {
    let webm = OPUS_WEBM.to_vec();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut player = AudioPlayer::new(
        "session".into(),
        "999".into(),
        Arc::new(HashMap::new()),
        tx,
        5000,
        10,
    )
    .unwrap();
    player
        .play(
            test_track(1000),
            Box::new(Cursor::new(webm)),
            Some("webm"),
            None,
            None,
        )
        .unwrap();
    std::thread::sleep(Duration::from_millis(80));

    let first = loop {
        if let Some(frame) = player.provide_opus_frame() {
            break frame;
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    assert!(first.len() > 1);

    player.seek(100).unwrap();
    player.set_filters(Filters {
        volume: Omissible::Present(0.5),
        ..Filters::default()
    });
    let sent = drain_until_end(&mut player, 200);
    assert!(
        !sent.is_empty(),
        "seek with filters should still emit frames"
    );
    let events = collect_events(&mut rx);
    assert!(events.iter().any(|event| matches!(
        event,
        PlayerEvent::TrackEnd {
            reason: AudioTrackEndReason::Finished,
            ..
        }
    )));
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, PlayerEvent::TrackException { .. }))
    );
}
