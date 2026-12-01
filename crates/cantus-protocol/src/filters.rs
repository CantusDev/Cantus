use crate::omissible::Omissible;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Filters {
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub volume: Omissible<f32>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub equalizer: Omissible<Vec<Band>>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub karaoke: Omissible<Option<Karaoke>>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub timescale: Omissible<Option<Timescale>>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub tremolo: Omissible<Option<Tremolo>>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub vibrato: Omissible<Option<Vibrato>>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub distortion: Omissible<Option<Distortion>>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub rotation: Omissible<Option<Rotation>>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub channel_mix: Omissible<Option<ChannelMix>>,
    #[serde(default, skip_serializing_if = "Omissible::is_omitted")]
    pub low_pass: Omissible<Option<LowPass>>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub plugin_filters: HashMap<String, serde_json::Value>,
}

impl Filters {
    /// Returns any filter names present in `self` that appear in `disabled_filters`.
    #[must_use]
    pub fn validate(&self, disabled_filters: &[String]) -> Vec<String> {
        let mut invalid = Vec::new();
        let checks = [
            ("volume", self.volume.is_present()),
            ("equalizer", self.equalizer.is_present()),
            ("karaoke", self.karaoke.is_present()),
            ("timescale", self.timescale.is_present()),
            ("tremolo", self.tremolo.is_present()),
            ("vibrato", self.vibrato.is_present()),
            ("distortion", self.distortion.is_present()),
            ("rotation", self.rotation.is_present()),
            ("channelMix", self.channel_mix.is_present()),
            ("lowPass", self.low_pass.is_present()),
        ];
        for (name, present) in checks {
            if present && disabled_filters.iter().any(|d| d == name) {
                invalid.push(name.to_string());
            }
        }
        for key in self.plugin_filters.keys() {
            if disabled_filters.iter().any(|d| d == key) {
                invalid.push(key.clone());
            }
        }
        invalid
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Band {
    pub band: u8,
    #[serde(default = "default_one_f32")]
    pub gain: f32,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Karaoke {
    #[serde(default = "default_one_f32")]
    pub level: f32,
    #[serde(default = "default_one_f32")]
    pub mono_level: f32,
    #[serde(default = "default_filter_band")]
    pub filter_band: f32,
    #[serde(default = "default_filter_width")]
    pub filter_width: f32,
}

impl Default for Karaoke {
    fn default() -> Self {
        Self {
            level: 1.0,
            mono_level: 1.0,
            filter_band: 220.0,
            filter_width: 100.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Timescale {
    #[serde(default = "default_one_f64")]
    pub speed: f64,
    #[serde(default = "default_one_f64")]
    pub pitch: f64,
    #[serde(default = "default_one_f64")]
    pub rate: f64,
}

impl Default for Timescale {
    fn default() -> Self {
        Self {
            speed: 1.0,
            pitch: 1.0,
            rate: 1.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Tremolo {
    #[serde(default = "default_two_f32")]
    pub frequency: f32,
    #[serde(default = "default_half_f32")]
    pub depth: f32,
}

impl Default for Tremolo {
    fn default() -> Self {
        Self {
            frequency: 2.0,
            depth: 0.5,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Vibrato {
    #[serde(default = "default_two_f32")]
    pub frequency: f32,
    #[serde(default = "default_half_f32")]
    pub depth: f32,
}

impl Default for Vibrato {
    fn default() -> Self {
        Self {
            frequency: 2.0,
            depth: 0.5,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Rotation {
    #[serde(default)]
    pub rotation_hz: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Distortion {
    #[serde(default)]
    pub sin_offset: f32,
    #[serde(default = "default_one_f32")]
    pub sin_scale: f32,
    #[serde(default)]
    pub cos_offset: f32,
    #[serde(default = "default_one_f32")]
    pub cos_scale: f32,
    #[serde(default)]
    pub tan_offset: f32,
    #[serde(default = "default_one_f32")]
    pub tan_scale: f32,
    #[serde(default)]
    pub offset: f32,
    #[serde(default = "default_one_f32")]
    pub scale: f32,
}

impl Default for Distortion {
    fn default() -> Self {
        Self {
            sin_offset: 0.0,
            sin_scale: 1.0,
            cos_offset: 0.0,
            cos_scale: 1.0,
            tan_offset: 0.0,
            tan_scale: 1.0,
            offset: 0.0,
            scale: 1.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelMix {
    #[serde(default = "default_one_f32")]
    pub left_to_left: f32,
    #[serde(default)]
    pub left_to_right: f32,
    #[serde(default)]
    pub right_to_left: f32,
    #[serde(default = "default_one_f32")]
    pub right_to_right: f32,
}

impl Default for ChannelMix {
    fn default() -> Self {
        Self {
            left_to_left: 1.0,
            left_to_right: 0.0,
            right_to_left: 0.0,
            right_to_right: 1.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LowPass {
    #[serde(default = "default_lowpass_smoothing")]
    pub smoothing: f32,
}

impl Default for LowPass {
    fn default() -> Self {
        Self { smoothing: 20.0 }
    }
}

const fn default_one_f32() -> f32 {
    1.0
}
const fn default_one_f64() -> f64 {
    1.0
}
const fn default_two_f32() -> f32 {
    2.0
}
const fn default_half_f32() -> f32 {
    0.5
}
const fn default_filter_band() -> f32 {
    220.0
}
const fn default_filter_width() -> f32 {
    100.0
}
const fn default_lowpass_smoothing() -> f32 {
    20.0
}
