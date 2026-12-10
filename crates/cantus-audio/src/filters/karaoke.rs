use crate::filters::PcmFilter;
use crate::format::SAMPLE_RATE;
use cantus_protocol::Karaoke;
use std::f32::consts::PI;

#[derive(Debug, Clone)]
pub struct KaraokeFilter {
    level: f32,
    mono_level: f32,
    // Biquad bandpass coefficients
    b0: f32,
    b1: f32,
    b2: f32,
    a1: f32,
    a2: f32,
    x1: f32,
    x2: f32,
    y1: f32,
    y2: f32,
}

impl KaraokeFilter {
    #[must_use]
    pub fn new(cfg: Karaoke) -> Self {
        let mut f = Self {
            level: cfg.level,
            mono_level: cfg.mono_level,
            b0: 1.0,
            b1: 0.0,
            b2: 0.0,
            a1: 0.0,
            a2: 0.0,
            x1: 0.0,
            x2: 0.0,
            y1: 0.0,
            y2: 0.0,
        };
        f.update_coefficients(cfg.filter_band, cfg.filter_width);
        f
    }

    fn update_coefficients(&mut self, band: f32, width: f32) {
        let sr = f32::from(u16::try_from(SAMPLE_RATE).unwrap_or(48_000));
        let omega = 2.0 * PI * (band.clamp(20.0, sr * 0.45) / sr);
        let q = (band / width.max(1.0)).max(0.1);
        let alpha = omega.sin() / (2.0 * q);
        let a0 = 1.0 + alpha;

        self.b0 = alpha / a0;
        self.b1 = 0.0;
        self.b2 = -alpha / a0;
        self.a1 = (-2.0 * omega.cos()) / a0;
        self.a2 = (1.0 - alpha) / a0;
    }
}

impl PcmFilter for KaraokeFilter {
    fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        let end = offset + len;
        let (left, right) = channels.split_at_mut(1);
        let l_slice = &mut left[0][offset..end];
        let r_slice = &mut right[0][offset..end];

        for (l, r) in l_slice.iter_mut().zip(r_slice.iter_mut()) {
            let mono = f32::midpoint(*l, *r);
            let filtered = self.a2.mul_add(
                -self.y2,
                self.a1.mul_add(
                    -self.y1,
                    self.b2
                        .mul_add(self.x2, self.b1.mul_add(self.x1, self.b0 * mono)),
                ),
            );

            self.x2 = self.x1;
            self.x1 = mono;
            self.y2 = self.y1;
            self.y1 = filtered;

            let cancel = filtered * self.level * self.mono_level;
            *l = (*l - cancel).clamp(-1.0, 1.0);
            *r = (*r - cancel).clamp(-1.0, 1.0);
        }
    }

    fn reset(&mut self) {
        self.x1 = 0.0;
        self.x2 = 0.0;
        self.y1 = 0.0;
        self.y2 = 0.0;
    }
}
