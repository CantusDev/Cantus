use symphonia::core::audio::{
    AsGenericAudioBufferRef, AudioBuffer, AudioMut, GenericAudioBufferRef,
};
use symphonia::core::codecs::audio::well_known::CODEC_ID_OPUS;
use symphonia::core::codecs::audio::{
    AudioCodecParameters, AudioDecoder, AudioDecoderOptions, FinalizeResult,
};
use symphonia::core::codecs::registry::{RegisterableAudioDecoder, SupportedAudioCodec};
use symphonia::core::codecs::{CodecInfo, CodecProfile, CodecProfileInfo};
use symphonia::core::errors::{Error, Result};
use symphonia::core::packet::PacketRef;

const DEFAULT_SAMPLES_PER_CHANNEL: usize = 960;
const MAX_SAMPLES_PER_CHANNEL: usize = 5760; // 120ms @48k

fn make_buf(sample_rate: u32, num_channels: usize, frames: usize) -> Result<AudioBuffer<i16>> {
    let channels = match num_channels {
        1 => symphonia::core::audio::Channels::Positioned(
            symphonia::core::audio::Position::FRONT_LEFT,
        ),
        2 => symphonia::core::audio::Channels::Positioned(
            symphonia::core::audio::Position::FRONT_LEFT
                | symphonia::core::audio::Position::FRONT_RIGHT,
        ),
        _ => return Err(Error::Unsupported("opus: unsupported number of channels")),
    };
    let spec = symphonia::core::audio::AudioSpec::new(sample_rate, channels);
    Ok(AudioBuffer::new(spec, frames))
}

pub struct OpusDecoder {
    params: AudioCodecParameters,
    decoder: audiopus::coder::Decoder,
    buf: AudioBuffer<i16>,
    pcm: Box<[i16]>,
    samples_per_channel: usize,
    num_channels: usize,
}

unsafe impl Send for OpusDecoder {}
unsafe impl Sync for OpusDecoder {}

impl AudioDecoder for OpusDecoder {
    fn reset(&mut self) {}

    fn codec_info(&self) -> &CodecInfo {
        &Self::supported_codecs()[0].info
    }

    fn codec_params(&self) -> &AudioCodecParameters {
        &self.params
    }

    fn decode_ref(&mut self, packet: &PacketRef<'_>) -> Result<GenericAudioBufferRef<'_>> {
        let out = audiopus::MutSignals::try_from(&mut self.pcm[..])
            .map_err(|_| Error::DecodeError("opus: invalid output buffer"))?;
        let pkt = if packet.data.is_empty() {
            None
        } else {
            Some(
                audiopus::packet::Packet::try_from(packet.data)
                    .map_err(|_| Error::DecodeError("opus: invalid packet"))?,
            )
        };
        let samples_per_channel = self
            .decoder
            .decode(pkt, out, false)
            .map_err(|_| Error::DecodeError("opus: decode failed"))?;
        if samples_per_channel != self.samples_per_channel {
            let sample_rate = self.params.sample_rate.unwrap_or(48_000);
            self.buf = make_buf(sample_rate, self.num_channels, samples_per_channel)?;
            self.samples_per_channel = samples_per_channel;
        }
        let samples = samples_per_channel * self.num_channels;
        let pcm: Vec<i16> = self.pcm[..samples].to_vec();
        self.buf.clear();
        self.buf.render_uninit(Some(samples_per_channel));
        self.buf.copy_from_slice_interleaved(&pcm);
        let trim_start = usize::try_from(packet.trim_start.get()).unwrap_or(0);
        let trim_end = usize::try_from(packet.trim_end.get()).unwrap_or(0);
        if trim_start > 0 || trim_end > 0 {
            self.buf.trim(trim_start, trim_end);
        }
        Ok(self.buf.as_generic_audio_buffer_ref())
    }

    fn finalize(&mut self) -> FinalizeResult {
        FinalizeResult::default()
    }

    fn last_decoded(&self) -> GenericAudioBufferRef<'_> {
        self.buf.as_generic_audio_buffer_ref()
    }
}

impl RegisterableAudioDecoder for OpusDecoder {
    fn try_registry_new(
        params: &AudioCodecParameters,
        _opts: &AudioDecoderOptions,
    ) -> Result<Box<dyn AudioDecoder>>
    where
        Self: Sized,
    {
        let num_channels = params
            .channels
            .as_ref()
            .map_or(2, symphonia::core::audio::Channels::count);
        let sample_rate = params.sample_rate.unwrap_or(48_000);
        if !(1..=2).contains(&num_channels) {
            return Err(Error::Unsupported("opus: unsupported number of channels"));
        }
        let sr = audiopus::SampleRate::try_from(
            i32::try_from(sample_rate).map_err(|_| Error::DecodeError("opus: bad sample rate"))?,
        )
        .map_err(|_| Error::DecodeError("opus: unsupported sample rate"))?;
        let ch = match num_channels {
            1 => audiopus::Channels::Mono,
            2 => audiopus::Channels::Stereo,
            _ => return Err(Error::Unsupported("opus: unsupported number of channels")),
        };
        let decoder = audiopus::coder::Decoder::new(sr, ch)
            .map_err(|_| Error::DecodeError("opus: error creating decoder"))?;
        Ok(Box::new(Self {
            params: params.clone(),
            decoder,
            buf: make_buf(sample_rate, num_channels, DEFAULT_SAMPLES_PER_CHANNEL)?,
            pcm: vec![0i16; MAX_SAMPLES_PER_CHANNEL * 2].into_boxed_slice(),
            samples_per_channel: DEFAULT_SAMPLES_PER_CHANNEL,
            num_channels,
        }))
    }

    fn supported_codecs() -> &'static [SupportedAudioCodec] {
        static CODECS: [SupportedAudioCodec; 1] = [SupportedAudioCodec {
            id: CODEC_ID_OPUS,
            info: CodecInfo {
                short_name: "opus",
                long_name: "Opus",
                profiles: &[CodecProfileInfo {
                    profile: CodecProfile::new(0),
                    short_name: "opus",
                    long_name: "Opus",
                }],
            },
        }];
        &CODECS
    }
}
