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
