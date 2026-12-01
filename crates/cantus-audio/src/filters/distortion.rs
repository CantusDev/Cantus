use crate::filters::PcmFilter;
use cantus_protocol::Distortion;

#[derive(Debug, Clone)]
pub struct DistortionFilter {
    cfg: Distortion,
}

impl DistortionFilter {
    #[must_use]
    pub const fn new(cfg: Distortion) -> Self {
        Self { cfg }
    }
}

impl PcmFilter for DistortionFilter {
    fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        let end = offset + len;
        for ch in channels.iter_mut() {
            for sample in &mut ch[offset..end] {
                let x = *sample;
                let sin_part = x.mul_add(self.cfg.sin_scale, self.cfg.sin_offset).sin();
                let cos_part = x.mul_add(self.cfg.cos_scale, self.cfg.cos_offset).cos();
                let tan_part = x.mul_add(self.cfg.tan_scale, self.cfg.tan_offset).tan();
                let lin_part = x.mul_add(self.cfg.scale, self.cfg.offset);
                *sample = (sin_part + cos_part + tan_part + lin_part).clamp(-1.0, 1.0);
            }
        }
    }

    fn reset(&mut self) {}
}
