use crate::filters::PcmFilter;
use cantus_protocol::LowPass;

#[derive(Debug, Clone)]
pub struct LowPassFilter {
    smoothing: f32,
    prev: [f32; 2],
}

impl LowPassFilter {
    #[must_use]
    pub const fn new(cfg: LowPass) -> Self {
        Self {
            smoothing: cfg.smoothing.max(1.0),
            prev: [0.0; 2],
        }
    }
}

impl PcmFilter for LowPassFilter {
    fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        let end = offset + len;
        for (ch_idx, ch) in channels.iter_mut().enumerate() {
            let mut val = self.prev[ch_idx];
            for sample in &mut ch[offset..end] {
                val += (*sample - val) / self.smoothing;
                *sample = val;
            }
            self.prev[ch_idx] = val;
        }
    }

    fn reset(&mut self) {
        self.prev = [0.0; 2];
    }
}
