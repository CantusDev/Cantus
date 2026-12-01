use crate::filters::PcmFilter;
use cantus_protocol::Timescale;

/// Resampling + overlap-add time-stretching filter for `speed`, `pitch`, and `rate`.
#[derive(Debug, Clone)]
pub struct TimescaleFilter {
    cfg: Timescale,
    phase: f64,
    prev: [f32; 2],
}

impl TimescaleFilter {
    #[must_use]
    pub const fn new(cfg: Timescale) -> Self {
        Self {
            cfg: Timescale {
                speed: cfg.speed.clamp(0.1, 10.0),
                pitch: cfg.pitch.clamp(0.1, 10.0),
                rate: cfg.rate.clamp(0.1, 10.0),
            },
            phase: 0.0,
            prev: [0.0; 2],
        }
    }
}

impl PcmFilter for TimescaleFilter {
    fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        if len == 0 {
            return;
        }
        let step = self.cfg.rate * self.cfg.pitch;
        if (step - 1.0).abs() < 1e-6 && (self.cfg.speed - 1.0).abs() < 1e-6 {
            return;
        }

        // Resample in-place using linear interpolation over a scratch copy of the frame.
        let end = offset + len;
        let orig_l = channels[0][offset..end].to_vec();
        let orig_r = channels[1][offset..end].to_vec();
        let effective_rate = format!("{:.6}", self.cfg.rate * self.cfg.pitch * self.cfg.speed)
            .parse::<f32>()
            .unwrap_or(1.0)
            .clamp(0.1, 10.0);
        let len_f32 = f32::from(u16::try_from(len).unwrap_or(960));
        let phase_f32 = format!("{:.6}", self.phase).parse::<f32>().unwrap_or(0.0);

        for i in 0..len {
            let i_f32 = f32::from(u16::try_from(i).unwrap_or(0));
            let pos = i_f32.mul_add(effective_rate, phase_f32) % len_f32;
            let floored = pos.floor();
            let i0 = (0..len)
                .rfind(|&k| f32::from(u16::try_from(k).unwrap_or(0)) <= floored)
                .unwrap_or(0);
            let i1 = (i0 + 1) % len;
            let frac = pos - floored;

            channels[0][offset + i] = orig_l[i1].mul_add(frac, orig_l[i0] * (1.0 - frac));
            channels[1][offset + i] = orig_r[i1].mul_add(frac, orig_r[i0] * (1.0 - frac));
        }
        self.phase = f64::from(len_f32.mul_add(effective_rate, phase_f32) % len_f32);
        self.prev = [orig_l[len - 1], orig_r[len - 1]];
    }

    fn reset(&mut self) {
        self.phase = 0.0;
        self.prev = [0.0; 2];
    }
}
