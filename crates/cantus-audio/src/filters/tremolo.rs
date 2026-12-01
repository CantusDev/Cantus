use crate::filters::PcmFilter;
use crate::format::SAMPLE_RATE;
use cantus_protocol::Tremolo;
use std::f32::consts::TAU;

#[derive(Debug, Clone)]
pub struct TremoloFilter {
    depth: f32,
    phase_step: f32,
    phase: f32,
}

impl TremoloFilter {
    #[must_use]
    pub fn new(cfg: Tremolo) -> Self {
        let freq = cfg.frequency.clamp(0.1, 20.0);
        let depth = cfg.depth.clamp(0.0, 1.0);
        Self {
            depth,
            phase_step: TAU * freq / f32::from(u16::try_from(SAMPLE_RATE).unwrap_or(48_000)),
            phase: 0.0,
        }
    }
}

impl PcmFilter for TremoloFilter {
    fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        let end = offset + len;
        let (left, right) = channels.split_at_mut(1);
        let l_slice = &mut left[0][offset..end];
        let r_slice = &mut right[0][offset..end];

        for (l, r) in l_slice.iter_mut().zip(r_slice.iter_mut()) {
            let mod_gain = (self.depth * 0.5).mul_add(-(1.0 + self.phase.sin()), 1.0);
            *l *= mod_gain;
            *r *= mod_gain;
            self.phase = (self.phase + self.phase_step) % TAU;
        }
    }

    fn reset(&mut self) {
        self.phase = 0.0;
    }
}
