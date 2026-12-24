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
    step: f64,
    buffers: [Vec<f32>; 2],
    buffer_start: i64,
    position: f64,
}

impl TimescaleFilter {
    #[must_use]
    pub fn new(cfg: Timescale) -> Self {
        let speed = sanitize(cfg.speed);
        let pitch = sanitize(cfg.pitch);
        let rate = sanitize(cfg.rate);
        let step = (speed * pitch * rate).clamp(0.1, 10.0);
        Self {
            step,
            buffers: [Vec::new(), Vec::new()],
            buffer_start: 0,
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
        self.buffer_start = 0;
        self.position = 0.0;
    }

    fn render(&mut self, out_left: &mut Vec<f32>, out_right: &mut Vec<f32>, flush: bool) {
        if self.buffers[0].is_empty() {
            return;
        }
        let end = self.buffer_start + i64::try_from(self.buffers[0].len()).unwrap_or(i64::MAX);
        loop {
            let center_f = self.position.floor();
            if !center_f.is_finite() || center_f < 0.0 {
                break;
            }
            let center = floor_to_i64(center_f);
            let finished = if flush {
                self.position >= to_f64(end)
            } else {
                center.saturating_add(2) >= end
            };
            if finished {
                break;
            }
            let frac = to_f32(self.position - center_f);
            let y0_l = sample(&self.buffers[0], self.buffer_start, end, center - 1);
            let y1_l = sample(&self.buffers[0], self.buffer_start, end, center);
            let y2_l = sample(&self.buffers[0], self.buffer_start, end, center + 1);
            let y3_l = sample(&self.buffers[0], self.buffer_start, end, center + 2);
            let y0_r = sample(&self.buffers[1], self.buffer_start, end, center - 1);
            let y1_r = sample(&self.buffers[1], self.buffer_start, end, center);
            let y2_r = sample(&self.buffers[1], self.buffer_start, end, center + 1);
            let y3_r = sample(&self.buffers[1], self.buffer_start, end, center + 2);
            out_left.push(cubic(y0_l, y1_l, y2_l, y3_l, frac));
            out_right.push(cubic(y0_r, y1_r, y2_r, y3_r, frac));
            self.position += self.step;
        }
        self.compact();
    }

    fn compact(&mut self) {
        let next_center = self.position.floor();
        if !next_center.is_finite() || next_center <= 0.0 {
            return;
        }
        let keep_from = floor_to_i64(next_center).saturating_sub(1).max(0);
        if keep_from <= self.buffer_start {
            return;
        }
        let drop = usize::try_from(keep_from - self.buffer_start)
            .unwrap_or(usize::MAX)
            .min(self.buffers[0].len());
        if drop == 0 {
            return;
        }
        self.buffers[0].drain(..drop);
        self.buffers[1].drain(..drop);
        self.buffer_start += i64::try_from(drop).unwrap_or(i64::MAX);
    }
}

const fn sanitize(value: f64) -> f64 {
    if value.is_finite() {
        value.clamp(0.1, 10.0)
    } else {
        1.0
    }
}

fn sample(samples: &[f32], start: i64, end: i64, index: i64) -> f32 {
    if index < start || index >= end {
        return 0.0;
    }
    let offset = usize::try_from(index - start).unwrap_or(usize::MAX);
    samples.get(offset).copied().unwrap_or(0.0)
}

fn cubic(y0: f32, y1: f32, y2: f32, y3: f32, t: f32) -> f32 {
    let c0 = y1;
    let c1 = 0.5 * (y2 - y0);
    let c2 = (-0.5f32).mul_add(y3, (-2.5f32).mul_add(y1, 2.0f32.mul_add(y2, y0)));
    let c3 = 1.5f32.mul_add(y1 - y2, 0.5 * (y3 - y0));
    c3.mul_add(t, c2).mul_add(t, c1).mul_add(t, c0)
}

#[allow(clippy::cast_possible_truncation)]
const fn floor_to_i64(value: f64) -> i64 {
    value.floor() as i64
}

#[allow(clippy::cast_precision_loss)]
const fn to_f64(value: i64) -> f64 {
    value as f64
}

#[allow(clippy::cast_possible_truncation)]
const fn to_f32(value: f64) -> f32 {
    value as f32
}
