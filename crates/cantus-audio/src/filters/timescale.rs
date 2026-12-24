use crate::filters::floor_whole;
use cantus_protocol::Timescale;

/// Streaming cubic resampler for `speed`, `pitch`, and `rate`.
///
/// Input frames are appended to a small rolling buffer and output samples are
/// produced at a continuous position in the input stream, so frame boundaries
/// no longer create discontinuities. The number of output samples can differ
/// from the number of input samples, which lets the player adjust playback
/// duration instead of wrapping the read position inside each 20 ms frame.
#[derive(Debug, Clone)]
pub struct TimescaleFilter {
    step: f32,
    buffers: [Vec<f32>; 2],
    position: f32,
}

impl TimescaleFilter {
    #[must_use]
    pub fn new(cfg: Timescale) -> Self {
        let speed = sanitize(cfg.speed);
        let pitch = sanitize(cfg.pitch);
        let rate = sanitize(cfg.rate);
        let step = (speed * pitch * rate)
            .to_string()
            .parse::<f32>()
            .unwrap_or(1.0)
            .clamp(0.1, 10.0);
        Self {
            step,
            buffers: [Vec::new(), Vec::new()],
            position: 0.0,
        }
    }

    /// Appends one decoded input block and emits all output samples whose
    /// interpolation window is fully available.
    pub fn process_into(
        &mut self,
        left: &[f32],
        right: &[f32],
        out_left: &mut Vec<f32>,
        out_right: &mut Vec<f32>,
    ) {
        if left.is_empty() || right.is_empty() {
            return;
        }
        self.buffers[0].extend_from_slice(left);
        self.buffers[1].extend_from_slice(right);
        self.render(out_left, out_right, false);
    }

    /// Emits the remaining output samples at end of stream, zero-padding the
    /// interpolation window past the final input sample.
    pub fn flush_into(&mut self, out_left: &mut Vec<f32>, out_right: &mut Vec<f32>) {
        self.render(out_left, out_right, true);
    }

    pub fn reset(&mut self) {
        self.buffers[0].clear();
        self.buffers[1].clear();
        self.position = 0.0;
    }

    fn render(&mut self, out_left: &mut Vec<f32>, out_right: &mut Vec<f32>, flush: bool) {
        if self.buffers[0].is_empty() {
            return;
        }
        let len = self.buffers[0].len();
        let len_f32 = f32::from(u16::try_from(len).unwrap_or(u16::MAX));
        loop {
            let center_f = self.position.floor();
            if !center_f.is_finite() || center_f < 0.0 {
                break;
            }
            let center = usize::try_from(floor_whole(self.position)).unwrap_or(usize::MAX);
            let finished = if flush {
                self.position >= len_f32
            } else {
                center.saturating_add(2) >= len
            };
            if finished {
                break;
            }
            let frac = self.position - center_f;
            let y0_l = center
                .checked_sub(1)
                .map_or(0.0, |i| sample(&self.buffers[0], i));
            let y1_l = sample(&self.buffers[0], center);
            let y2_l = center
                .checked_add(1)
                .map_or(0.0, |i| sample(&self.buffers[0], i));
            let y3_l = center
                .checked_add(2)
                .map_or(0.0, |i| sample(&self.buffers[0], i));
            let y0_r = center
                .checked_sub(1)
                .map_or(0.0, |i| sample(&self.buffers[1], i));
            let y1_r = sample(&self.buffers[1], center);
            let y2_r = center
                .checked_add(1)
                .map_or(0.0, |i| sample(&self.buffers[1], i));
            let y3_r = center
                .checked_add(2)
                .map_or(0.0, |i| sample(&self.buffers[1], i));
            out_left.push(cubic(y0_l, y1_l, y2_l, y3_l, frac));
            out_right.push(cubic(y0_r, y1_r, y2_r, y3_r, frac));
            self.position += self.step;
        }
        self.compact();
    }

    fn compact(&mut self) {
        let next_center = usize::try_from(floor_whole(self.position)).unwrap_or(usize::MAX);
        let keep_from = next_center.saturating_sub(1);
        if keep_from == 0 {
            return;
        }
        let drop = keep_from.min(self.buffers[0].len());
        if drop == 0 {
            return;
        }
        self.buffers[0].drain(..drop);
        self.buffers[1].drain(..drop);
        self.position -= f32::from(u16::try_from(drop).unwrap_or(u16::MAX));
    }
}

const fn sanitize(value: f64) -> f64 {
    if value.is_finite() {
        value.clamp(0.1, 10.0)
    } else {
        1.0
    }
}

fn sample(samples: &[f32], index: usize) -> f32 {
    samples.get(index).copied().unwrap_or(0.0)
}

fn cubic(y0: f32, y1: f32, y2: f32, y3: f32, t: f32) -> f32 {
    let c0 = y1;
    let c1 = 0.5 * (y2 - y0);
    let c2 = (-0.5f32).mul_add(y3, (-2.5f32).mul_add(y1, 2.0f32.mul_add(y2, y0)));
    let c3 = 1.5f32.mul_add(y1 - y2, 0.5 * (y3 - y0));
    c3.mul_add(t, c2).mul_add(t, c1).mul_add(t, c0)
}
