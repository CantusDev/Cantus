pub mod channel_mix;
pub mod distortion;
pub mod equalizer;
pub mod karaoke;
pub mod low_pass;
pub mod rotation;
pub mod timescale;
pub mod tremolo;
pub mod vibrato;
pub mod volume;

use crate::format::PcmBuffer;
use cantus_protocol::Filters;
use std::collections::HashMap;

/// Converts a finite positive sample position to its truncated whole index
/// without a lossy float-to-integer cast.
pub(crate) fn floor_whole(value: f32) -> u32 {
    if value <= 0.0 {
        return 0;
    }
    let bits = value.to_bits();
    if bits >> 31 != 0 {
        return 0;
    }
    let exponent = (bits >> 23) & 0xff;
    if exponent < 127 {
        return 0;
    }
    let mantissa = (bits & 0x007f_ffff) | 0x0080_0000;
    let shift = 150_i32 - i32::try_from(exponent).unwrap_or(150);
    if shift <= 0 {
        u32::MAX
    } else {
        let shift = u32::try_from(shift).unwrap_or(23).min(23);
        mantissa >> shift
    }
}

/// Converts a finite non-negative sample position below `modulus` to its
/// truncated index without a lossy float-to-integer cast.
pub(crate) fn floor_index(value: f32, modulus: usize) -> usize {
    if modulus == 0 {
        return 0;
    }
    usize::try_from(floor_whole(value)).unwrap_or(usize::MAX) % modulus
}

use std::sync::Arc;

pub trait PcmFilter: Send + Sync {
    fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize);
    fn reset(&mut self);
}

/// Extension point for in-process C ABI / WASM DSP plugin filters.
pub trait DspPluginFactory: Send + Sync {
    fn name(&self) -> &str;
    fn build(&self, config: &serde_json::Value) -> Option<Box<dyn PcmFilter>>;
}

#[derive(Default)]
pub struct FilterChain {
    before_timescale: Vec<Box<dyn PcmFilter>>,
    timescale: Option<timescale::TimescaleFilter>,
    after_timescale: Vec<Box<dyn PcmFilter>>,
    fixed_pending: PcmBuffer,
    pub raw: Filters,
}

impl FilterChain {
    #[must_use]
    pub fn from_protocol(
        cfg: Filters,
        plugin_factories: &HashMap<String, Arc<dyn DspPluginFactory>>,
    ) -> Self {
        let mut before_timescale: Vec<Box<dyn PcmFilter>> = Vec::new();
        let mut after_timescale: Vec<Box<dyn PcmFilter>> = Vec::new();
        let mut timescale = None;

        if let Some(vol) = cfg.volume.into_option()
            && (vol - 1.0).abs() > f32::EPSILON
        {
            before_timescale.push(Box::new(volume::VolumeFilter::new(vol)));
        }

        if let Some(bands) = cfg.equalizer.as_ref().into_option() {
            let mut arr = [0.0f32; equalizer::BAND_COUNT];
            let mut any_non_zero = false;
            for b in bands {
                if (b.band as usize) < equalizer::BAND_COUNT {
                    arr[b.band as usize] = b.gain;
                    if b.gain.abs() > f32::EPSILON {
                        any_non_zero = true;
                    }
                }
            }
            if any_non_zero {
                before_timescale.push(Box::new(equalizer::EqualizerFilter::new(arr)));
            }
        }

        if let Some(Some(k)) = cfg.karaoke.into_option() {
            before_timescale.push(Box::new(karaoke::KaraokeFilter::new(k)));
        }

        if let Some(Some(t)) = cfg.timescale.into_option()
            && ((t.speed - 1.0).abs() > 1e-6
                || (t.pitch - 1.0).abs() > 1e-6
                || (t.rate - 1.0).abs() > 1e-6)
        {
            timescale = Some(timescale::TimescaleFilter::new(t));
        }

        if let Some(Some(tr)) = cfg.tremolo.into_option()
            && tr.depth != 0.0
        {
            after_timescale.push(Box::new(tremolo::TremoloFilter::new(tr)));
        }

        if let Some(Some(v)) = cfg.vibrato.into_option()
            && v.depth != 0.0
        {
            after_timescale.push(Box::new(vibrato::VibratoFilter::new(v)));
        }

        if let Some(Some(d)) = cfg.distortion.into_option() {
            after_timescale.push(Box::new(distortion::DistortionFilter::new(d)));
        }

        if let Some(Some(r)) = cfg.rotation.into_option()
            && r.rotation_hz != 0.0
        {
            after_timescale.push(Box::new(rotation::RotationFilter::new(r)));
        }

        if let Some(Some(cm)) = cfg.channel_mix.into_option() {
            after_timescale.push(Box::new(channel_mix::ChannelMixFilter::new(cm)));
        }

        if let Some(Some(lp)) = cfg.low_pass.into_option()
            && lp.smoothing > 1.0
        {
            after_timescale.push(Box::new(low_pass::LowPassFilter::new(lp)));
        }

        for (name, json) in &cfg.plugin_filters {
            if let Some(factory) = plugin_factories.get(name)
                && let Some(filter) = factory.build(json)
            {
                after_timescale.push(filter);
            }
        }

        Self {
            before_timescale,
            timescale,
            after_timescale,
            fixed_pending: PcmBuffer::with_capacity(0),
            raw: cfg,
        }
    }

    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.timescale.is_some()
            || !self.before_timescale.is_empty()
            || !self.after_timescale.is_empty()
    }

    #[must_use]
    pub const fn has_timescale(&self) -> bool {
        self.timescale.is_some()
    }

    /// Processes a fixed-length frame through all filters, buffering any
    /// variable-rate samples between calls.
    pub fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        for filter in &mut self.before_timescale {
            filter.process(channels, offset, len);
        }
        if self.timescale.is_some() {
            {
                let input_left = &channels[0][offset..offset + len];
                let input_right = &channels[1][offset..offset + len];
                let Self {
                    timescale,
                    fixed_pending,
                    ..
                } = self;
                if let Some(ts) = timescale {
                    let [pending_left, pending_right] = &mut fixed_pending.channels;
                    ts.process_into(input_left, input_right, pending_left, pending_right);
                }
            }
            let available = self.fixed_pending.len();
            let take = len.min(available);
            for (channel, pending) in channels.iter_mut().zip(&mut self.fixed_pending.channels) {
                for (dst, src) in channel[offset..offset + take]
                    .iter_mut()
                    .zip(pending.iter().copied())
                {
                    *dst = src;
                }
                channel[offset + take..offset + len].fill(0.0);
                pending.drain(..take);
            }
        }
        for filter in &mut self.after_timescale {
            filter.process(channels, offset, len);
        }
    }

    /// Runs the input-side filters and appends variable-length resampled
    /// samples to `pending`.
    pub fn process_input(
        &mut self,
        channels: &mut [Vec<f32>; 2],
        offset: usize,
        len: usize,
        pending: &mut PcmBuffer,
    ) {
        for filter in &mut self.before_timescale {
            filter.process(channels, offset, len);
        }
        let input_left = &channels[0][offset..offset + len];
        let input_right = &channels[1][offset..offset + len];
        let [pending_left, pending_right] = &mut pending.channels;
        if let Some(ts) = &mut self.timescale {
            ts.process_into(input_left, input_right, pending_left, pending_right);
        } else {
            pending_left.extend_from_slice(input_left);
            pending_right.extend_from_slice(input_right);
        }
    }

    /// Flushes buffered samples from the timescale stage at end of stream.
    pub fn flush(&mut self, pending: &mut PcmBuffer) {
        let [pending_left, pending_right] = &mut pending.channels;
        if let Some(ts) = &mut self.timescale {
            ts.flush_into(pending_left, pending_right);
        }
    }

    /// Runs the output-side filters on a complete frame popped from `pending`.
    pub fn process_output(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        for filter in &mut self.after_timescale {
            filter.process(channels, offset, len);
        }
    }

    pub fn reset(&mut self) {
        for filter in &mut self.before_timescale {
            filter.reset();
        }
        if let Some(ts) = &mut self.timescale {
            ts.reset();
        }
        for filter in &mut self.after_timescale {
            filter.reset();
        }
        self.fixed_pending.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::floor_index;

    #[test]
    fn floor_index_truncates_positive_positions() {
        assert_eq!(floor_index(0.0, 2048), 0);
        assert_eq!(floor_index(0.9, 2048), 0);
        assert_eq!(floor_index(1.0, 2048), 1);
        assert_eq!(floor_index(1.999, 2048), 1);
        assert_eq!(floor_index(959.9, 960), 959);
        assert_eq!(floor_index(2039.5, 2048), 2039);
        assert_eq!(floor_index(-0.5, 2048), 0);
    }
}
