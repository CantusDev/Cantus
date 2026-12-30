use crate::format::{CHANNELS, FRAME_SAMPLES, PcmBuffer, SAMPLE_RATE};
use audiopus::coder::Encoder as OpusEncoder;
use audiopus::{Application, Bitrate, Channels, SampleRate};
use rubato::audioadapter_buffers::direct::{SequentialSliceOfSlices, SequentialSliceOfVecs};
use rubato::{
    Async, FixedAsync, Resampler, SincInterpolationParameters, SincInterpolationType,
    WindowFunction,
};
use symphonia::core::codecs::audio::well_known::CODEC_ID_OPUS;
use symphonia::core::codecs::audio::{AudioCodecParameters, AudioDecoder, AudioDecoderOptions};
use symphonia::core::errors::Error as SymphoniaError;
use symphonia::core::formats::probe::Hint;
use symphonia::core::formats::{FormatOptions, FormatReader, SeekMode, SeekTo, Track};
use symphonia::core::io::{MediaSource, MediaSourceStream, MediaSourceStreamOptions};
use symphonia::core::meta::MetadataOptions;
use symphonia::core::packet::Packet;
use symphonia::core::units::Time;
use thiserror::Error;

#[path = "opus_decoder.rs"]
mod opus_decoder;

#[derive(Debug, Error)]
pub enum AudioDecodeError {
    #[error("failed to probe media stream: {0}")]
    Probe(#[from] SymphoniaError),
    #[error("no supported audio track found")]
    NoAudioTrack,
    #[error("resampler error: {0}")]
    Resampler(String),
    #[error("seek failed: {0}")]
    Seek(String),
    #[error("decode worker error: {0}")]
    Worker(String),
    #[error("opus encoder error: {0}")]
    Opus(#[from] audiopus::Error),
}

pub struct SymphoniaDecoder {
    format: Box<dyn FormatReader>,
    decoder: Box<dyn AudioDecoder>,
    track_id: u32,
    source_channels: usize,
    source_sample_rate: u32,
    resampler: Option<Async<f32>>,
    decode_buf: Vec<f32>,
    resample_in_left: Vec<f32>,
    resample_in_right: Vec<f32>,
    resample_out: [Vec<f32>; CHANNELS],
    pending_left: Vec<f32>,
    pending_right: Vec<f32>,
    eof: bool,
    seekable: bool,
    duration_ms: Option<u64>,
    rates_logged: bool,
    mode: DecodeMode,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DecodeMode {
    Passthrough,
    Pcm,
}

pub enum NextFrame {
    Opus(Vec<u8>),
    Pcm,
    Eof,
}

pub enum AnyDecoder {
    Symphonia(SymphoniaDecoder),
}

fn decode_mode(params: &AudioCodecParameters) -> DecodeMode {
    let supported = params.codec == CODEC_ID_OPUS
        && params.sample_rate == Some(SAMPLE_RATE)
        && params
            .channels
            .as_ref()
            .is_some_and(|channels| channels.count() == CHANNELS);
    if supported {
        DecodeMode::Passthrough
    } else {
        DecodeMode::Pcm
    }
}

/// Returns whether `data` is one Opus packet covering exactly a 20ms Discord frame.
fn opus_packet_is_20ms(data: &[u8]) -> bool {
    let Some(&toc) = data.first() else {
        return false;
    };
    let config = toc >> 3;
    let frame_half_ms: u32 = if config < 12 {
        [20, 40, 80, 120][usize::from(config % 4)]
    } else if config < 16 {
        [20, 40][usize::from(config % 2)]
    } else {
        [5, 10, 20, 40][usize::from(config % 4)]
    };
    let frames: u32 = match toc & 0x03 {
        0 => 1,
        1 | 2 => 2,
        _ => match data.get(1) {
            Some(&count) => u32::from(count & 0x3F),
            None => return false,
        },
    };
    frames > 0 && frame_half_ms * frames == 40
}

/// Splits interleaved PCM into stereo left/right buffers without per-sample
/// channel branching in the common mono/stereo paths.
fn split_channels(samples: &[f32], channels: usize, left: &mut Vec<f32>, right: &mut Vec<f32>) {
    match channels {
        1 => {
            left.extend_from_slice(samples);
            right.extend_from_slice(samples);
        }
        2 => {
            let pairs = samples.as_chunks::<2>().0;
            left.extend(pairs.iter().map(|pair| pair[0]));
            right.extend(pairs.iter().map(|pair| pair[1]));
        }
        _ => {
            for frame in samples.chunks_exact(channels) {
                left.push(frame[0]);
                right.push(frame[1]);
            }
        }
    }
}

fn track_duration_ms(track: &Track, sample_rate: u32) -> Option<u64> {
    if let (Some(duration), Some(time_base)) = (track.duration, track.time_base) {
        let time = time_base.calc_duration(duration)?;
        let millis = time.as_millis();
        if millis > 0 {
            return u64::try_from(millis).ok();
        }
    }
    if let Some(frames) = track.num_frames
        && sample_rate > 0
    {
        let millis = frames.saturating_mul(1000) / u64::from(sample_rate);
        if millis > 0 {
            return Some(millis);
        }
    }
    None
}

impl SymphoniaDecoder {
    /// Opens and probes a media stream for audio decoding.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError`] if probing fails or no supported audio track is found.
    pub fn open(
        source: Box<dyn MediaSource>,
        hint_ext: Option<&str>,
    ) -> Result<Self, AudioDecodeError> {
        let seekable = source.is_seekable();
        let mss = MediaSourceStream::new(source, MediaSourceStreamOptions::default());
        let mut hint = Hint::new();
        if let Some(ext) = hint_ext {
            hint.with_extension(ext);
        }

        let format = symphonia::default::get_probe().probe(
            &hint,
            mss,
            FormatOptions::default(),
            MetadataOptions::default(),
        )?;
        let track = format
            .tracks()
            .iter()
            .find(|t| t.codec_params.as_ref().is_some_and(|p| p.audio().is_some()))
            .ok_or(AudioDecodeError::NoAudioTrack)?;

        let track_id = track.id;
        let audio_params = track
            .codec_params
            .as_ref()
            .and_then(|p| p.audio())
            .ok_or(AudioDecodeError::NoAudioTrack)?;
        let source_sample_rate = audio_params.sample_rate.unwrap_or(SAMPLE_RATE);
        let source_channels = audio_params
            .channels
            .as_ref()
            .map_or(2, symphonia::core::audio::Channels::count);
        let decoder =
            codec_registry().make_audio_decoder(audio_params, &AudioDecoderOptions::default())?;
        let mode = decode_mode(audio_params);
        let duration_ms = track_duration_ms(track, source_sample_rate);

        Ok(Self {
            format,
            decoder,
            track_id,
            source_channels,
            source_sample_rate,
            resampler: None,
            decode_buf: Vec::new(),
            resample_in_left: Vec::with_capacity(FRAME_SAMPLES * 4),
            resample_in_right: Vec::with_capacity(FRAME_SAMPLES * 4),
            resample_out: [Vec::new(), Vec::new()],
            pending_left: Vec::with_capacity(FRAME_SAMPLES * 4),
            pending_right: Vec::with_capacity(FRAME_SAMPLES * 4),
            eof: false,
            seekable,
            duration_ms,
            rates_logged: false,
            mode,
        })
    }

    #[must_use]
    pub const fn is_seekable(&self) -> bool {
        self.seekable
    }

    /// Seeks the stream to `position_ms`.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError`] if the underlying format reader fails to seek.
    pub fn seek(&mut self, position_ms: u64) -> Result<(), AudioDecodeError> {
        if !self.seekable {
            return Err(AudioDecodeError::Seek("stream is not seekable".into()));
        }
        let time =
            Time::try_from_nanos_u128(u128::from(position_ms) * 1_000_000).unwrap_or_default();
        self.format.seek(
            SeekMode::Accurate,
            SeekTo::Time {
                time,
                track_id: Some(self.track_id),
            },
        )?;
        self.decoder.reset();
        self.pending_left.clear();
        self.pending_right.clear();
        self.eof = false;
        Ok(())
    }

    /// Decodes the next 20ms PCM frame (960 samples/channel at 48 kHz stereo),
    /// returning `Ok(false)` on clean EOF when no samples remain.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError`] if packet reading, decoding, or resampling fails.
    fn ensure_resampler(&mut self, input_rate: u32) -> Result<(), AudioDecodeError> {
        if input_rate == SAMPLE_RATE {
            self.resampler = None;
            return Ok(());
        }
        let needs_new = self.resampler.as_ref().is_none() || self.source_sample_rate != input_rate;
        if needs_new {
            let params = SincInterpolationParameters {
                sinc_len: 128,
                f_cutoff: Some(0.95),
                interpolation: SincInterpolationType::Linear,
                oversampling_factor: 128,
                window: WindowFunction::BlackmanHarris2,
            };
            let resampler = Async::<f32>::new_sinc(
                f64::from(SAMPLE_RATE) / f64::from(input_rate),
                2.0,
                &params,
                FRAME_SAMPLES,
                CHANNELS,
                FixedAsync::Input,
            )
            .map_err(|e| AudioDecodeError::Resampler(e.to_string()))?;
            let max_out = resampler.output_frames_max();
            self.resample_out[0].resize(max_out, 0.0);
            self.resample_out[1].resize(max_out, 0.0);
            self.resampler = Some(resampler);
            self.source_sample_rate = input_rate;
            self.resample_in_left.clear();
            self.resample_in_right.clear();
        }
        Ok(())
    }

    fn resolved_input_rate(spec_rate: u32, container_rate: u32) -> u32 {
        if spec_rate > 0 && container_rate > 0 && container_rate == spec_rate.saturating_mul(2) {
            tracing::debug!(
                spec_rate,
                container_rate,
                "using container rate for SBR/HE-AAC decoded output"
            );
            container_rate
        } else if (spec_rate == 22050 || spec_rate == 24000)
            && (container_rate == 0 || container_rate == spec_rate)
        {
            let out = spec_rate * 2;
            tracing::debug!(
                spec_rate,
                chosen_rate = out,
                container_rate,
                "assuming SBR upsampled AAC output rate"
            );
            out
        } else if spec_rate > 0 {
            spec_rate
        } else {
            container_rate
        }
    }

    fn next_track_packet(&mut self) -> Result<Option<Packet>, AudioDecodeError> {
        loop {
            match self.format.next_packet() {
                Ok(Some(packet)) => {
                    if packet.track_id == self.track_id {
                        return Ok(Some(packet));
                    }
                }
                Ok(None) => {
                    self.eof = true;
                    return Ok(None);
                }
                Err(SymphoniaError::IoError(ref e))
                    if e.kind() == std::io::ErrorKind::UnexpectedEof =>
                {
                    self.eof = true;
                    return Ok(None);
                }
                Err(SymphoniaError::ResetRequired) => {
                    self.decoder.reset();
                }
                Err(e) => return Err(AudioDecodeError::Probe(e)),
            }
        }
    }

    fn decode_packet_to_pending(&mut self, packet: &Packet) -> Result<(), AudioDecodeError> {
        let decoded = match self.decoder.decode(packet) {
            Ok(decoded) if decoded.frames() > 0 => {
                let frames = decoded.frames();
                let (spec_rate, ch_count) = {
                    let spec = decoded.spec();
                    (spec.rate(), spec.channels().count().max(1))
                };
                let mut samples = std::mem::take(&mut self.decode_buf);
                samples.clear();
                samples.resize(frames * ch_count, 0.0);
                decoded.copy_to_slice_interleaved(&mut samples);
                Some((samples, spec_rate, ch_count))
            }
            Ok(_) | Err(SymphoniaError::DecodeError(_)) => None,
            Err(e) => return Err(AudioDecodeError::Probe(e)),
        };
        let Some((samples, spec_rate, ch_count)) = decoded else {
            return Ok(());
        };
        let container_rate = self.source_sample_rate;
        let input_rate = Self::resolved_input_rate(spec_rate, container_rate);
        let should_log = !self.rates_logged
            && self.resampler.is_none()
            && self.pending_left.is_empty()
            && self.pending_right.is_empty();
        if should_log {
            self.rates_logged = true;
            tracing::debug!(
                spec_rate,
                input_rate,
                container_rate,
                ch_count,
                "audio decode rates"
            );
        }
        self.ensure_resampler(input_rate)?;
        self.push_pcm_samples(&samples, ch_count);
        self.decode_buf = samples;
        let _ = self.source_channels;
        Ok(())
    }

    fn decode_next_packet(&mut self) -> Result<bool, AudioDecodeError> {
        let Some(packet) = self.next_track_packet()? else {
            return Ok(false);
        };
        self.decode_packet_to_pending(&packet)?;
        Ok(true)
    }

    fn push_pcm_samples(&mut self, samples: &[f32], ch_count: usize) {
        let channels = ch_count.max(1);
        let frames = samples.len() / channels;
        if self.resampler.is_none() {
            self.pending_left.reserve(frames);
            self.pending_right.reserve(frames);
            split_channels(
                samples,
                channels,
                &mut self.pending_left,
                &mut self.pending_right,
            );
            return;
        }

        self.resample_in_left.reserve(frames);
        self.resample_in_right.reserve(frames);
        split_channels(
            samples,
            channels,
            &mut self.resample_in_left,
            &mut self.resample_in_right,
        );

        let max_out = self.resample_out[0].len();
        while self.resample_in_left.len() >= FRAME_SAMPLES {
            let input = [
                &self.resample_in_left[..FRAME_SAMPLES],
                &self.resample_in_right[..FRAME_SAMPLES],
            ];
            let Ok(input_adapter) = SequentialSliceOfSlices::new(&input, CHANNELS, FRAME_SAMPLES)
            else {
                return;
            };
            let Ok(mut out_adapter) =
                SequentialSliceOfVecs::new_mut(&mut self.resample_out, CHANNELS, max_out)
            else {
                return;
            };
            let Some(resampler) = self.resampler.as_mut() else {
                return;
            };
            let Ok((_, out_frames)) =
                resampler.process_into_buffer(&input_adapter, &mut out_adapter, None)
            else {
                return;
            };
            self.pending_left
                .extend_from_slice(&self.resample_out[0][..out_frames]);
            self.pending_right
                .extend_from_slice(&self.resample_out[1][..out_frames]);
            self.resample_in_left.drain(..FRAME_SAMPLES);
            self.resample_in_right.drain(..FRAME_SAMPLES);
        }
    }

    fn read_frame_inner(
        &mut self,
        out: &mut PcmBuffer,
        pad: bool,
    ) -> Result<usize, AudioDecodeError> {
        out.clear();
        while self.pending_left.len() < FRAME_SAMPLES && !self.eof {
            if !self.decode_next_packet()? {
                break;
            }
        }

        if self.pending_left.is_empty() {
            return Ok(0);
        }

        let take = self.pending_left.len().min(FRAME_SAMPLES);
        out.channels[0].extend(self.pending_left.drain(..take));
        out.channels[1].extend(self.pending_right.drain(..take));
        if pad && take < FRAME_SAMPLES {
            out.channels[0].resize(FRAME_SAMPLES, 0.0);
            out.channels[1].resize(FRAME_SAMPLES, 0.0);
        }
        Ok(take)
    }

    /// Reads and decodes the next 20ms PCM frame, padding the final partial
    /// frame with silence so every frame is [`FRAME_SAMPLES`] long.
    ///
    /// # Errors
    /// Returns an error when probing/decoding fails or resampling cannot be initialized.
    pub fn read_frame(&mut self, out: &mut PcmBuffer) -> Result<bool, AudioDecodeError> {
        Ok(self.read_frame_inner(out, true)? > 0)
    }

    /// Reads and decodes up to the next 20ms PCM frame without padding a
    /// partial final frame.
    ///
    /// # Errors
    /// Returns an error when probing/decoding fails or resampling cannot be initialized.
    pub fn read_frame_exact(&mut self, out: &mut PcmBuffer) -> Result<usize, AudioDecodeError> {
        self.read_frame_inner(out, false)
    }

    /// Reads the next frame, passing raw 20ms Opus packets through while
    /// `allow_passthrough` stays true. Volume/filter changes or non-20ms
    /// packets permanently fall back to PCM decoding for the rest of the track.
    ///
    /// # Errors
    /// Returns an error when probing/decoding fails.
    pub fn read_next(
        &mut self,
        out: &mut PcmBuffer,
        allow_passthrough: bool,
    ) -> Result<NextFrame, AudioDecodeError> {
        if !allow_passthrough {
            self.mode = DecodeMode::Pcm;
        }
        if self.mode == DecodeMode::Passthrough && self.pending_left.is_empty() && !self.eof {
            match self.next_track_packet()? {
                None => return Ok(NextFrame::Eof),
                Some(packet) => {
                    if opus_packet_is_20ms(&packet.data) {
                        return Ok(NextFrame::Opus(packet.data.to_vec()));
                    }
                    self.mode = DecodeMode::Pcm;
                    self.decode_packet_to_pending(&packet)?;
                }
            }
        }
        if self.read_frame(out)? {
            Ok(NextFrame::Pcm)
        } else {
            Ok(NextFrame::Eof)
        }
    }
}

impl AnyDecoder {
    #[must_use]
    pub const fn is_seekable(&self) -> bool {
        match self {
            Self::Symphonia(d) => d.is_seekable(),
        }
    }

    #[must_use]
    pub const fn duration_ms(&self) -> Option<u64> {
        match self {
            Self::Symphonia(d) => d.duration_ms,
        }
    }

    /// Seeks the active decoder to a position in milliseconds.
    ///
    /// # Errors
    /// Returns an error if the underlying decoder cannot seek.
    pub fn seek(&mut self, position_ms: u64) -> Result<(), AudioDecodeError> {
        match self {
            Self::Symphonia(d) => d.seek(position_ms),
        }
    }

    /// Reads and decodes the next 20ms PCM frame.
    ///
    /// # Errors
    /// Returns an error when decoding fails.
    pub fn read_frame(&mut self, out: &mut PcmBuffer) -> Result<bool, AudioDecodeError> {
        match self {
            Self::Symphonia(d) => d.read_frame(out),
        }
    }

    /// Reads and decodes up to the next 20ms PCM frame without padding a
    /// partial final frame. Returns the number of samples per channel.
    ///
    /// # Errors
    /// Returns an error when decoding fails.
    pub fn read_frame_exact(&mut self, out: &mut PcmBuffer) -> Result<usize, AudioDecodeError> {
        match self {
            Self::Symphonia(d) => d.read_frame_exact(out),
        }
    }

    /// Reads the next frame, preferring raw Opus passthrough when allowed.
    ///
    /// # Errors
    /// Returns an error when decoding fails.
    pub fn read_next(
        &mut self,
        out: &mut PcmBuffer,
        allow_passthrough: bool,
    ) -> Result<NextFrame, AudioDecodeError> {
        match self {
            Self::Symphonia(d) => d.read_next(out, allow_passthrough),
        }
    }
}

fn codec_registry() -> &'static symphonia::core::codecs::registry::CodecRegistry {
    static REG: std::sync::OnceLock<symphonia::core::codecs::registry::CodecRegistry> =
        std::sync::OnceLock::new();
    REG.get_or_init(|| {
        let mut registry = symphonia::core::codecs::registry::CodecRegistry::new();
        symphonia::default::register_enabled_codecs(&mut registry);
        registry.register_audio_decoder_at_tier::<symphonia_adapter_fdk_aac::AacDecoder>(
            symphonia::core::common::Tier::Preferred,
        );
        registry.register_audio_decoder_at_tier::<opus_decoder::OpusDecoder>(
            symphonia::core::common::Tier::Preferred,
        );
        registry
    })
}

/// Opens and probes an audio source, selecting a decodable track.
///
/// # Errors
/// Returns an error when probing fails, no supported track is found, or decoder init/seek fails.
pub fn open_decoder(
    source: Box<dyn MediaSource>,
    hint_ext: Option<&str>,
    _url: Option<String>,
    _headers: Vec<(String, String)>,
    start_ms: Option<u64>,
) -> Result<AnyDecoder, AudioDecodeError> {
    let seekable = source.is_seekable();
    let mss = MediaSourceStream::new(source, MediaSourceStreamOptions::default());
    let mut hint = Hint::new();
    if let Some(ext) = hint_ext {
        hint.with_extension(ext);
    }

    let format = symphonia::default::get_probe().probe(
        &hint,
        mss,
        FormatOptions::default(),
        MetadataOptions::default(),
    )?;
    let mut last_err: Option<AudioDecodeError> = None;
    let mut chosen = None;
    for track in format
        .tracks()
        .iter()
        .filter(|t| t.codec_params.as_ref().is_some_and(|p| p.audio().is_some()))
    {
        let Some(audio_params) = track.codec_params.as_ref().and_then(|p| p.audio()) else {
            continue;
        };
        let source_sample_rate = audio_params.sample_rate.unwrap_or(SAMPLE_RATE);
        match codec_registry().make_audio_decoder(audio_params, &AudioDecoderOptions::default()) {
            Ok(decoder) => {
                chosen = Some((
                    track.id,
                    audio_params.clone(),
                    decoder,
                    track_duration_ms(track, source_sample_rate),
                ));
                break;
            }
            Err(e) => {
                tracing::warn!(track_id=track.id, error=%e, "skipping unsupported audio track");
                last_err = Some(AudioDecodeError::Probe(e));
            }
        }
    }
    let Some((track_id, audio_params, decoder, duration_ms)) = chosen else {
        return Err(last_err.unwrap_or(AudioDecodeError::NoAudioTrack));
    };
    let source_sample_rate = audio_params.sample_rate.unwrap_or(SAMPLE_RATE);
    let source_channels = audio_params
        .channels
        .as_ref()
        .map_or(2, symphonia::core::audio::Channels::count);
    let mode = decode_mode(&audio_params);

    let mut dec = SymphoniaDecoder {
        format,
        decoder,
        track_id,
        source_channels,
        source_sample_rate,
        resampler: None,
        decode_buf: Vec::new(),
        resample_in_left: Vec::with_capacity(FRAME_SAMPLES * 4),
        resample_in_right: Vec::with_capacity(FRAME_SAMPLES * 4),
        resample_out: [Vec::new(), Vec::new()],
        pending_left: Vec::with_capacity(FRAME_SAMPLES * 4),
        pending_right: Vec::with_capacity(FRAME_SAMPLES * 4),
        eof: false,
        seekable,
        duration_ms,
        rates_logged: false,
        mode,
    };
    if let Some(pos) = start_ms.filter(|p| *p > 0) {
        dec.seek(pos)?;
    }
    Ok(AnyDecoder::Symphonia(dec))
}
pub struct OpusFrameEncoder {
    encoder: OpusEncoder,
    interleaved: Vec<f32>,
    output_buf: Vec<u8>,
}

impl OpusFrameEncoder {
    /// Creates a new 48 kHz stereo Opus encoder.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError::Opus`] if libopus initialization fails.
    pub fn new(quality: u8) -> Result<Self, AudioDecodeError> {
        let mut encoder =
            OpusEncoder::new(SampleRate::Hz48000, Channels::Stereo, Application::Audio)?;
        encoder.set_bitrate(Bitrate::BitsPerSecond(192_000))?;
        let _ = encoder.set_complexity(quality.min(10));
        Ok(Self {
            encoder,
            interleaved: Vec::with_capacity(FRAME_SAMPLES * CHANNELS),
            output_buf: vec![0u8; 4000],
        })
    }

    /// Encodes a 20ms [`PcmBuffer`] into an Opus packet.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError::Opus`] if encoding fails.
    pub fn encode_pcm(&mut self, pcm: &PcmBuffer) -> Result<Vec<u8>, AudioDecodeError> {
        let frames = pcm.len();
        self.interleaved.resize(frames * CHANNELS, 0.0);
        for (index, out) in self
            .interleaved
            .as_chunks_mut::<CHANNELS>()
            .0
            .iter_mut()
            .enumerate()
        {
            out[0] = pcm.channels[0][index];
            out[1] = pcm.channels[1][index];
        }
        let len = self
            .encoder
            .encode_float(&self.interleaved, &mut self.output_buf)?;
        Ok(self.output_buf[..len].to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::opus_packet_is_20ms;

    #[test]
    fn accepts_single_20ms_opus_packets() {
        assert!(opus_packet_is_20ms(&[0xF8, 0x00]));
        assert!(opus_packet_is_20ms(&[0x01, 0x00]));
        assert!(opus_packet_is_20ms(&[0xF1, 0x00]));
        assert!(opus_packet_is_20ms(&[0xFF, 1, 0x00]));
    }

    #[test]
    fn rejects_other_durations_and_malformed_packets() {
        assert!(!opus_packet_is_20ms(&[]));
        assert!(!opus_packet_is_20ms(&[0x00, 0x00]));
        assert!(!opus_packet_is_20ms(&[0xF9, 0x00]));
        assert!(!opus_packet_is_20ms(&[24, 0x00]));
        assert!(!opus_packet_is_20ms(&[0xFF]));
        assert!(!opus_packet_is_20ms(&[0xFF, 0]));
        assert!(!opus_packet_is_20ms(&[0xFF, 2, 0x00]));
    }
}
