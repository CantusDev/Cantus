use crate::filters::PcmFilter;
use cantus_protocol::ChannelMix;

#[derive(Debug, Clone)]
pub struct ChannelMixFilter {
    cfg: ChannelMix,
}

impl ChannelMixFilter {
    #[must_use]
    pub const fn new(cfg: ChannelMix) -> Self {
        Self { cfg }
    }
}

impl PcmFilter for ChannelMixFilter {
    fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        let end = offset + len;
        let (left, right) = channels.split_at_mut(1);
        let l_slice = &mut left[0][offset..end];
        let r_slice = &mut right[0][offset..end];

        for (l, r) in l_slice.iter_mut().zip(r_slice.iter_mut()) {
            let nl = (*r).mul_add(self.cfg.right_to_left, *l * self.cfg.left_to_left);
            let nr = (*r).mul_add(self.cfg.right_to_right, *l * self.cfg.left_to_right);
            *l = nl.clamp(-1.0, 1.0);
            *r = nr.clamp(-1.0, 1.0);
        }
    }

    fn reset(&mut self) {}
}
