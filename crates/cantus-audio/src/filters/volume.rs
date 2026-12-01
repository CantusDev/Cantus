use crate::filters::PcmFilter;

#[derive(Debug, Clone)]
pub struct VolumeFilter {
    volume: f32,
}

impl VolumeFilter {
    #[must_use]
    pub const fn new(volume: f32) -> Self {
        Self { volume }
    }
}

impl PcmFilter for VolumeFilter {
    fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        if (self.volume - 1.0).abs() < f32::EPSILON {
            return;
        }
        let end = offset + len;
        for ch in channels.iter_mut() {
            for sample in &mut ch[offset..end] {
                *sample *= self.volume;
            }
        }
    }

    fn reset(&mut self) {}
}
