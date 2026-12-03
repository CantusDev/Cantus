use crate::format::{CHANNELS, FRAME_SAMPLES, PcmBuffer, SAMPLE_RATE};
use audiopus::coder::Encoder as OpusEncoder;
use audiopus::{Application, Bitrate, Channels, SampleRate};
use rubato::audioadapter_buffers::direct::SequentialSliceOfVecs;
use rubato::{
    Async, FixedAsync, Resampler, SincInterpolationParameters, SincInterpolationType,
    WindowFunction,
};
use symphonia::core::codecs::audio::{AudioDecoder, AudioDecoderOptions};
use symphonia::core::errors::Error as SymphoniaError;
use symphonia::core::formats::probe::Hint;
use symphonia::core::formats::{FormatOptions, FormatReader, SeekMode, SeekTo};
use symphonia::core::io::{MediaSource, MediaSourceStream, MediaSourceStreamOptions};
use symphonia::core::meta::MetadataOptions;
use symphonia::core::units::Time;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AudioDecodeError {
    #[error("failed to probe media stream: {0}")]
    Probe(#[from] SymphoniaError),
    #[error("no supported audio track found")]
    NoAudioTrack,
    #[error("resampler error: {0}")]
    Resampler(String),
    #[error("opus encoder error: {0}")]
    Opus(#[from] audiopus::Error),
}

pub struct SymphoniaDecoder {
    format: Box<dyn FormatReader>,
    decoder: Box<dyn AudioDecoder>,
    track_id: u32,
    source_channels: usize,
    resampler: Option<Async<f32>>,
    resample_in_left: Vec<f32>,
    resample_in_right: Vec<f32>,
    pending_left: Vec<f32>,
    pending_right: Vec<f32>,
    eof: bool,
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
        let decoder = symphonia::default::get_codecs()
            .make_audio_decoder(audio_params, &AudioDecoderOptions::default())?;

        let resampler = if source_sample_rate == SAMPLE_RATE {
            None
        } else {
            let params = SincInterpolationParameters {
                sinc_len: 128,
                f_cutoff: Some(0.95),
                interpolation: SincInterpolationType::Linear,
                oversampling_factor: 128,
                window: WindowFunction::BlackmanHarris2,
            };
            Some(
                Async::<f32>::new_sinc(
                    f64::from(SAMPLE_RATE) / f64::from(source_sample_rate),
                    2.0,
                    &params,
                    FRAME_SAMPLES,
                    CHANNELS,
                    FixedAsync::Input,
                )
                .map_err(|e| AudioDecodeError::Resampler(e.to_string()))?,
            )
        };

        Ok(Self {
            format,
            decoder,
            track_id,
            source_channels,
            resampler,
            resample_in_left: Vec::with_capacity(FRAME_SAMPLES * 4),
            resample_in_right: Vec::with_capacity(FRAME_SAMPLES * 4),
            pending_left: Vec::with_capacity(FRAME_SAMPLES * 4),
            pending_right: Vec::with_capacity(FRAME_SAMPLES * 4),
            eof: false,
        })
    }

    /// Seeks the stream to `position_ms`.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError`] if the underlying format reader fails to seek.
    pub fn seek(&mut self, position_ms: u64) -> Result<(), AudioDecodeError> {
        let time = Time::try_from_nanos_u128(u128::from(position_ms) * 1_000_000)
            .unwrap_or_default();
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

    /// Reads exactly `FRAME_SAMPLES` (960) 48kHz stereo samples into `out`,
    /// Decodes the next 20ms PCM frame (960 samples/channel at 48 kHz stereo),
    /// returning `Ok(false)` on clean EOF when no samples remain.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError`] if packet reading, decoding, or resampling fails.
    pub fn read_frame(&mut self, out: &mut PcmBuffer) -> Result<bool, AudioDecodeError> {
        out.clear();

        while self.pending_left.len() < FRAME_SAMPLES && !self.eof {
            let packet = match self.format.next_packet() {
                Ok(Some(p)) => p,
                Ok(None) => {
                    self.eof = true;
                    break;
                }
                Err(SymphoniaError::IoError(ref e))
                    if e.kind() == std::io::ErrorKind::UnexpectedEof =>
                {
                    self.eof = true;
                    break;
                }
                Err(SymphoniaError::ResetRequired) => {
                    self.decoder.reset();
                    continue;
                }
                Err(e) => return Err(AudioDecodeError::Probe(e)),
            };

            if packet.track_id != self.track_id {
                continue;
            }

            let decoded = match self.decoder.decode(&packet) {
                Ok(d) => d,
                Err(SymphoniaError::DecodeError(_)) => continue,
                Err(e) => return Err(AudioDecodeError::Probe(e)),
            };

            let spec = decoded.spec();
            let frames = decoded.frames();
            if frames == 0 {
                continue;
            }

            let ch_count = spec.channels().count().max(1);
            let mut samples = vec![0.0f32; frames * ch_count];
            decoded.copy_to_slice_interleaved(&mut samples);

            let mut chunk_l = Vec::with_capacity(frames);
            let mut chunk_r = Vec::with_capacity(frames);
            for frame in samples.chunks_exact(ch_count) {
                let l = frame[0];
                let r = if ch_count >= 2 { frame[1] } else { frame[0] };
                chunk_l.push(l);
                chunk_r.push(r);
            }

            if let Some(resampler) = &mut self.resampler {
                self.resample_in_left.extend_from_slice(&chunk_l);
                self.resample_in_right.extend_from_slice(&chunk_r);

                let max_out = resampler.output_frames_max();
                let mut out_vecs = vec![vec![0.0f32; max_out]; CHANNELS];
                while self.resample_in_left.len() >= FRAME_SAMPLES {
                    let in_vecs = [
                        self.resample_in_left.drain(..FRAME_SAMPLES).collect::<Vec<f32>>(),
                        self.resample_in_right.drain(..FRAME_SAMPLES).collect::<Vec<f32>>(),
                    ];
                    let in_adapter = SequentialSliceOfVecs::new(&in_vecs, CHANNELS, FRAME_SAMPLES)
                        .map_err(|e| AudioDecodeError::Resampler(e.to_string()))?;
                    let mut out_adapter =
                        SequentialSliceOfVecs::new_mut(&mut out_vecs, CHANNELS, max_out)
                            .map_err(|e| AudioDecodeError::Resampler(e.to_string()))?;
                    let (_, out_frames) = resampler
                        .process_into_buffer(&in_adapter, &mut out_adapter, None)
                        .map_err(|e| AudioDecodeError::Resampler(e.to_string()))?;
                    self.pending_left.extend_from_slice(&out_vecs[0][..out_frames]);
                    self.pending_right.extend_from_slice(&out_vecs[1][..out_frames]);
                }
            } else {
                self.pending_left.extend_from_slice(&chunk_l);
                self.pending_right.extend_from_slice(&chunk_r);
            }
            let _ = self.source_channels;
        }

        if self.pending_left.is_empty() {
            return Ok(false);
        }

        let take = self.pending_left.len().min(FRAME_SAMPLES);
        out.channels[0].extend(self.pending_left.drain(..take));
        out.channels[1].extend(self.pending_right.drain(..take));
        if take < FRAME_SAMPLES {
            out.channels[0].resize(FRAME_SAMPLES, 0.0);
            out.channels[1].resize(FRAME_SAMPLES, 0.0);
        }

        Ok(true)
    }
}

pub struct OpusFrameEncoder {
    encoder: OpusEncoder,
    output_buf: Vec<u8>,
}

impl OpusFrameEncoder {
    /// Creates a new 48 kHz stereo Opus encoder.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError::Opus`] if libopus initialization fails.
    pub fn new() -> Result<Self, AudioDecodeError> {
        let mut encoder = OpusEncoder::new(SampleRate::Hz48000, Channels::Stereo, Application::Audio)?;
        encoder.set_bitrate(Bitrate::BitsPerSecond(128_000))?;
        let _ = encoder.set_complexity(5);
        Ok(Self {
            encoder,
            output_buf: vec![0u8; 4000],
        })
    }

    /// Encodes a 20ms [`PcmBuffer`] into an Opus packet.
    ///
    /// # Errors
    /// Returns [`AudioDecodeError::Opus`] if encoding fails.
    pub fn encode_pcm(&mut self, pcm: &PcmBuffer) -> Result<Vec<u8>, AudioDecodeError> {
        let interleaved = pcm.to_interleaved();
        let len = self
            .encoder
            .encode_float(&interleaved, &mut self.output_buf)?;
        Ok(self.output_buf[..len].to_vec())
    }
}
