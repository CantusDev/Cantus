use symphonia::core::audio::{AsGenericAudioBufferRef, AudioBuffer, AudioMut, GenericAudioBufferRef};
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

struct OpusicDecoder {
    ptr: *mut opusic_sys::OpusDecoder,
    channels: u32,
}
impl Drop for OpusicDecoder {
    fn drop(&mut self) {
        unsafe { opusic_sys::opus_decoder_destroy(self.ptr); }
    }
}
unsafe impl Send for OpusicDecoder {}
unsafe impl Sync for OpusicDecoder {}
impl OpusicDecoder {
    fn new(sample_rate: u32, channels: u32) -> Result<Self> {
        let mut error = 0;
        let ptr = unsafe {
            opusic_sys::opus_decoder_create(sample_rate as i32, channels as std::ffi::c_int, &mut error)
        };
        if error != opusic_sys::OPUS_OK as i32 {
            return Err(Error::DecodeError("opus: error creating decoder"));
        }
        Ok(Self { ptr, channels })
    }
    fn decode(&mut self, input: &[u8], output: &mut [i16]) -> Result<usize> {
        let ptr = if input.is_empty() { std::ptr::null() } else { input.as_ptr() };
        let len = unsafe {
            opusic_sys::opus_decode(
                self.ptr,
                ptr,
                input.len() as std::ffi::c_int,
                output.as_mut_ptr(),
                (output.len() / self.channels as usize) as std::ffi::c_int,
                0 as std::ffi::c_int,
            )
        };
        if len < 0 {
            return Err(Error::DecodeError("opus: decode failed"));
        }
        Ok(len as usize)
    }
}

fn make_buf(sample_rate: u32, num_channels: usize, frames: usize) -> Result<AudioBuffer<i16>> {
    let channels = match num_channels {
        1 => symphonia::core::audio::Channels::Positioned(symphonia::core::audio::Position::FRONT_LEFT),
        2 => symphonia::core::audio::Channels::Positioned(
            symphonia::core::audio::Position::FRONT_LEFT | symphonia::core::audio::Position::FRONT_RIGHT,
        ),
        _ => return Err(Error::Unsupported("opus: unsupported number of channels")),
    };
    let spec = symphonia::core::audio::AudioSpec::new(sample_rate, channels);
    Ok(AudioBuffer::new(spec, frames))
}

pub struct OpusDecoder {
    params: AudioCodecParameters,
    decoder: OpusicDecoder,
    buf: AudioBuffer<i16>,
    pcm: [i16; MAX_SAMPLES_PER_CHANNEL * 2],
    samples_per_channel: usize,
    num_channels: usize,
}

impl AudioDecoder for OpusDecoder {
    fn reset(&mut self) {}

    fn codec_info(&self) -> &CodecInfo {
        &Self::supported_codecs()[0].info
    }

    fn codec_params(&self) -> &AudioCodecParameters {
        &self.params
    }

    fn decode_ref(&mut self, packet: &PacketRef<'_>) -> Result<GenericAudioBufferRef<'_>> {
        let samples_per_channel = self.decoder.decode(packet.data, &mut self.pcm)?;
        if samples_per_channel != self.samples_per_channel {
            let sample_rate = self.params.sample_rate.unwrap_or(48_000);
            self.buf = make_buf(sample_rate, self.num_channels, samples_per_channel)?;
            self.samples_per_channel = samples_per_channel;
        }
        let samples = samples_per_channel * self.num_channels;
        let pcm = &self.pcm[..samples];
        self.buf.clear();
        self.buf.render_uninit(Some(samples_per_channel));
        self.buf.copy_from_slice_interleaved(&pcm);
        let trim_start = packet.trim_start.get() as usize;
        let trim_end = packet.trim_end.get() as usize;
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
        let num_channels = params.channels.as_ref().map(|c| c.count()).unwrap_or(2);
        let sample_rate = params.sample_rate.unwrap_or(48_000);
        if !(1..=2).contains(&num_channels) {
            return Err(Error::Unsupported("opus: unsupported number of channels"));
        }
        Ok(Box::new(Self {
            params: params.clone(),
            decoder: OpusicDecoder::new(sample_rate, num_channels as u32)?,
            buf: make_buf(sample_rate, num_channels, DEFAULT_SAMPLES_PER_CHANNEL)?,
            pcm: [0; MAX_SAMPLES_PER_CHANNEL * 2],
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
