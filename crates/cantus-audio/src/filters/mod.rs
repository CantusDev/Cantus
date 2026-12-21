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

use cantus_protocol::Filters;
use std::collections::HashMap;

/// Converts a finite non-negative sample position below `modulus` to its
/// truncated index without a lossy float-to-integer cast.
pub(crate) fn floor_index(value: f32, modulus: usize) -> usize {
    if modulus == 0 || value <= 0.0 {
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
    let whole = if shift <= 0 {
        u32::MAX
    } else {
        let shift = u32::try_from(shift).unwrap_or(23).min(23);
        mantissa >> shift
    };
    usize::try_from(whole).unwrap_or(usize::MAX) % modulus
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
    filters: Vec<Box<dyn PcmFilter>>,
    pub raw: Filters,
}

impl FilterChain {
    #[must_use]
    pub fn from_protocol(
        cfg: Filters,
        plugin_factories: &HashMap<String, Arc<dyn DspPluginFactory>>,
    ) -> Self {
        let mut filters: Vec<Box<dyn PcmFilter>> = Vec::new();

        if let Some(vol) = cfg.volume.into_option()
            && (vol - 1.0).abs() > f32::EPSILON
        {
            filters.push(Box::new(volume::VolumeFilter::new(vol)));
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
                filters.push(Box::new(equalizer::EqualizerFilter::new(arr)));
            }
        }

        if let Some(Some(k)) = cfg.karaoke.into_option() {
            filters.push(Box::new(karaoke::KaraokeFilter::new(k)));
        }

        if let Some(Some(t)) = cfg.timescale.into_option()
            && ((t.speed - 1.0).abs() > 1e-6
                || (t.pitch - 1.0).abs() > 1e-6
                || (t.rate - 1.0).abs() > 1e-6)
        {
            filters.push(Box::new(timescale::TimescaleFilter::new(t)));
        }

        if let Some(Some(tr)) = cfg.tremolo.into_option()
            && tr.depth != 0.0
        {
            filters.push(Box::new(tremolo::TremoloFilter::new(tr)));
        }

        if let Some(Some(v)) = cfg.vibrato.into_option()
            && v.depth != 0.0
        {
            filters.push(Box::new(vibrato::VibratoFilter::new(v)));
        }

        if let Some(Some(d)) = cfg.distortion.into_option() {
            filters.push(Box::new(distortion::DistortionFilter::new(d)));
        }

        if let Some(Some(r)) = cfg.rotation.into_option()
            && r.rotation_hz != 0.0
        {
            filters.push(Box::new(rotation::RotationFilter::new(r)));
        }

        if let Some(Some(cm)) = cfg.channel_mix.into_option() {
            filters.push(Box::new(channel_mix::ChannelMixFilter::new(cm)));
        }

        if let Some(Some(lp)) = cfg.low_pass.into_option()
            && lp.smoothing > 1.0
        {
            filters.push(Box::new(low_pass::LowPassFilter::new(lp)));
        }

        for (name, json) in &cfg.plugin_filters {
            if let Some(factory) = plugin_factories.get(name)
                && let Some(filter) = factory.build(json)
            {
                filters.push(filter);
            }
        }

        Self { filters, raw: cfg }
    }

    #[must_use]
    pub fn is_enabled(&self) -> bool {
        !self.filters.is_empty()
    }

    pub fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        for filter in &mut self.filters {
            filter.process(channels, offset, len);
        }
    }

    pub fn reset(&mut self) {
        for filter in &mut self.filters {
            filter.reset();
        }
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
