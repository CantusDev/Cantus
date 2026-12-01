use cantus_audio::decoder::OpusFrameEncoder;
use cantus_audio::filters::FilterChain;
use cantus_audio::format::{FRAME_SAMPLES, PcmBuffer, SAMPLE_RATE};
use cantus_audio::{AudioPlayer, PlayerEvent, SymphoniaDecoder};
use cantus_protocol::{
    Band, ChannelMix, Distortion, Filters, Karaoke, LowPass, Rotation, Timescale, Track, TrackInfo,
    Tremolo, Vibrato,
};
use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;
use tokio::sync::mpsc;

fn make_sine_wav(freq_hz: f32, duration_ms: u32) -> Vec<u8> {
    let num_samples = (SAMPLE_RATE * duration_ms / 1000) as usize;
    let data_size = (num_samples * 2 * 2) as u32;
    let mut buf = Vec::with_capacity(44 + data_size as usize);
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

    for i in 0..num_samples {
        let t = i as f32 / SAMPLE_RATE as f32;
        let sample = ((t * freq_hz * std::f32::consts::TAU).sin() * 16000.0) as i16;
        buf.extend_from_slice(&sample.to_le_bytes());
        buf.extend_from_slice(&sample.to_le_bytes());
    }
    buf
}

#[test]
fn all_ten_filters_process_without_nan_or_panic() {
    let filters = Filters {
        volume: 0.8f32.into(),
        equalizer: vec![Band { band: 0, gain: 0.25 }, Band { band: 5, gain: -0.15 }].into(),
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
        let s = (i as f32 * 0.05).sin() * 0.5;
        pcm.channels[0][i] = s;
        pcm.channels[1][i] = s;
    }

    chain.process(&mut pcm.channels, 0, FRAME_SAMPLES);
    assert!(pcm.channels[0].iter().all(|s| s.is_finite()));
    assert!(pcm.channels[1].iter().all(|s| s.is_finite()));
}

#[test]
fn wav_decode_and_opus_encode_pipeline() {
    let wav = make_sine_wav(440.0, 100);
    let mut decoder = SymphoniaDecoder::open(Box::new(Cursor::new(wav)), Some("wav")).unwrap();
    let mut encoder = OpusFrameEncoder::new().unwrap();
    let mut pcm = PcmBuffer::with_capacity(FRAME_SAMPLES);

    let mut frames = 0;
    while decoder.read_frame(&mut pcm).unwrap() {
        assert_eq!(pcm.len(), FRAME_SAMPLES);
        let opus = encoder.encode_pcm(&pcm).unwrap();
        assert!(!opus.is_empty());
        frames += 1;
    }
    assert_eq!(frames, 5); // 100ms / 20ms = 5 frames
}

#[test]
fn audio_player_lifecycle_emits_start_and_end() {
    let wav = make_sine_wav(440.0, 60);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut player = AudioPlayer::new("999".into(), Arc::new(HashMap::new()), tx, 5000).unwrap();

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
        plugin_info: Default::default(),
        user_data: Default::default(),
    };

    player
        .play(track, Box::new(Cursor::new(wav)), Some("wav"), None, None)
        .unwrap();

    let mut opus_packets = 0;
    while let Some(pkt) = player.provide_opus_frame() {
        assert!(!pkt.is_empty());
        opus_packets += 1;
    }
    assert_eq!(opus_packets, 3); // 60ms / 20ms = 3 frames

    assert!(matches!(rx.try_recv().unwrap(), PlayerEvent::TrackStart { .. }));
    assert!(matches!(rx.try_recv().unwrap(), PlayerEvent::TrackEnd { .. }));
}
