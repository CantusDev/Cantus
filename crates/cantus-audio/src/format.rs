pub const SAMPLE_RATE: u32 = 48_000;
pub const CHANNELS: usize = 2;
pub const FRAME_SAMPLES: usize = 960;
pub const FRAME_DURATION_MS: u64 = 20;

/// Standard Discord 20ms Opus silence packet.
pub const SILENCE_OPUS_FRAME: [u8; 3] = [0xF8, 0xFF, 0xFE];

/// Planar stereo f32 PCM buffer (`[left, right]`), normalized to `[-1.0, 1.0]`.
#[derive(Debug, Clone, Default)]
pub struct PcmBuffer {
    pub channels: [Vec<f32>; CHANNELS],
}

impl PcmBuffer {
    #[must_use]
    pub fn with_capacity(samples: usize) -> Self {
        Self {
            channels: [Vec::with_capacity(samples), Vec::with_capacity(samples)],
        }
    }

    #[must_use]
    pub fn zeroed(samples: usize) -> Self {
        Self {
            channels: [vec![0.0; samples], vec![0.0; samples]],
        }
    }

    #[must_use]
    pub const fn len(&self) -> usize {
        self.channels[0].len()
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.channels[0].is_empty()
    }

    pub fn clear(&mut self) {
        self.channels[0].clear();
        self.channels[1].clear();
    }

    #[must_use]
    pub fn to_interleaved(&self) -> Vec<f32> {
        let len = self.len();
        let mut out = Vec::with_capacity(len * CHANNELS);
        for i in 0..len {
            out.push(self.channels[0][i]);
            out.push(self.channels[1][i]);
        }
        out
    }
}
