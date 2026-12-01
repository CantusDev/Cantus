use crate::filters::PcmFilter;
use crate::format::SAMPLE_RATE;
use cantus_protocol::Rotation;
use std::f32::consts::TAU;

#[derive(Debug, Clone)]
pub struct RotationFilter {
    phase_step: f32,
    phase: f32,
}

impl RotationFilter {
    #[must_use]
    pub fn new(cfg: Rotation) -> Self {
        let hz = format!("{:.6}", cfg.rotation_hz)
            .parse::<f32>()
            .unwrap_or(0.0);
        Self {
            phase_step: TAU * hz / f32::from(u16::try_from(SAMPLE_RATE).unwrap_or(48_000)),
            phase: 0.0,
        }
    }
}

impl PcmFilter for RotationFilter {
    fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        let end = offset + len;
        let (left, right) = channels.split_at_mut(1);
        let l_slice = &mut left[0][offset..end];
        let r_slice = &mut right[0][offset..end];

        for (l, r) in l_slice.iter_mut().zip(r_slice.iter_mut()) {
            let s = self.phase.sin();
            let gain_l = f32::midpoint(1.0, s);
            let gain_r = 0.5 * (1.0 - s);
            *l *= gain_l;
            *r *= gain_r;
            self.phase = (self.phase + self.phase_step) % TAU;
        }
    }

    fn reset(&mut self) {
        self.phase = 0.0;
    }
}
