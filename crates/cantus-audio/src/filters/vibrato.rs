use crate::filters::PcmFilter;
use crate::format::SAMPLE_RATE;
use cantus_protocol::Vibrato;
use std::f32::consts::TAU;

const BUFFER_SIZE: usize = 2048;

#[derive(Debug, Clone)]
pub struct VibratoFilter {
    depth: f32,
    phase_step: f32,
    phase: f32,
    buf: [Vec<f32>; 2],
    write_idx: usize,
}

impl VibratoFilter {
    #[must_use]
    pub fn new(cfg: Vibrato) -> Self {
        let freq = cfg.frequency.clamp(0.1, 14.0);
        let depth = cfg.depth.clamp(0.0, 1.0);
        Self {
            depth,
            phase_step: TAU * freq / f32::from(u16::try_from(SAMPLE_RATE).unwrap_or(48_000)),
            phase: 0.0,
            buf: [vec![0.0; BUFFER_SIZE], vec![0.0; BUFFER_SIZE]],
            write_idx: 0,
        }
    }
}

impl PcmFilter for VibratoFilter {
    fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        let max_delay_samples = self.depth * 480.0; // up to 10ms sweep
        let end = offset + len;
        let (left, right) = channels.split_at_mut(1);
        let l_slice = &mut left[0][offset..end];
        let r_slice = &mut right[0][offset..end];

        for (l, r) in l_slice.iter_mut().zip(r_slice.iter_mut()) {
            self.buf[0][self.write_idx] = *l;
            self.buf[1][self.write_idx] = *r;

            let delay = (max_delay_samples * 0.5).mul_add(1.0 + self.phase.sin(), 1.0);
            let buf_f32 = f32::from(u16::try_from(BUFFER_SIZE).unwrap_or(1024));
            let write_f32 = f32::from(u16::try_from(self.write_idx).unwrap_or(0));
            let read_pos = (write_f32 - delay).rem_euclid(buf_f32);
            let floored = read_pos.floor();
            let i0 = (0..BUFFER_SIZE)
                .rfind(|&k| f32::from(u16::try_from(k).unwrap_or(0)) <= floored)
                .unwrap_or(0);
            let i1 = (i0 + 1) % BUFFER_SIZE;
            let frac = read_pos - floored;

            *l = self.buf[0][i1].mul_add(frac, self.buf[0][i0] * (1.0 - frac));
            *r = self.buf[1][i1].mul_add(frac, self.buf[1][i0] * (1.0 - frac));

            self.write_idx = (self.write_idx + 1) % BUFFER_SIZE;
            self.phase = (self.phase + self.phase_step) % TAU;
        }
    }

    fn reset(&mut self) {
        self.phase = 0.0;
        self.write_idx = 0;
        self.buf[0].fill(0.0);
        self.buf[1].fill(0.0);
    }
}
