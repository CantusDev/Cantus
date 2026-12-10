use crate::filters::PcmFilter;

pub const BAND_COUNT: usize = 15;

#[derive(Debug, Clone, Copy)]
struct Coefficients {
    beta: f32,
    alpha: f32,
    gamma: f32,
}

/// 48kHz 15-band IIR equalizer coefficients.
const COEFFICIENTS_48000: [Coefficients; BAND_COUNT] = [
    Coefficients {
        beta: 9.984_755e-1,
        alpha: 7.622_667e-4,
        gamma: 1.998_464_8,
    },
    Coefficients {
        beta: 9.975_619e-1,
        alpha: 1.219_076_7e-3,
        gamma: 1.997_534_5,
    },
    Coefficients {
        beta: 9.961_626e-1,
        alpha: 1.918_693_1e-3,
        gamma: 1.996_094_7,
    },
    Coefficients {
        beta: 9.939_158e-1,
        alpha: 3.042_107_2e-3,
        gamma: 1.993_745,
    },
    Coefficients {
        beta: 9.902_831e-1,
        alpha: 4.858_464e-3,
        gamma: 1.989_846_6,
    },
    Coefficients {
        beta: 9.848_59e-1,
        alpha: 7.570_513_5e-3,
        gamma: 1.983_796_2,
    },
    Coefficients {
        beta: 9.758_851_5e-1,
        alpha: 1.205_743_7e-2,
        gamma: 1.973_177_2,
    },
    Coefficients {
        beta: 9.622_852e-1,
        alpha: 1.885_739_2e-2,
        gamma: 1.955_616_5,
    },
    Coefficients {
        beta: 9.408_093e-1,
        alpha: 2.959_533_4e-2,
        gamma: 1.924_205_4,
    },
    Coefficients {
        beta: 9.070_205_7e-1,
        alpha: 4.648_970_4e-2,
        gamma: 1.865_347_6,
    },
    Coefficients {
        beta: 8.586_800_7e-1,
        alpha: 7.065_998e-2,
        gamma: 1.760_040_2,
    },
    Coefficients {
        beta: 7.840_961e-1,
        alpha: 1.079_519_5e-1,
        gamma: 1.545_072_6,
    },
    Coefficients {
        beta: 6.833_286e-1,
        alpha: 1.583_357e-1,
        gamma: 1.142_644_8,
    },
    Coefficients {
        beta: 5.526_752e-1,
        alpha: 2.236_624e-1,
        gamma: 4.018_619e-1,
    },
    Coefficients {
        beta: 4.181_189e-1,
        alpha: 2.909_405_5e-1,
        gamma: -7.090_594e-1,
    },
];

#[derive(Debug, Clone)]
struct ChannelProcessor {
    history: [f32; BAND_COUNT * 6],
    current: usize,
    minus_one: usize,
    minus_two: usize,
}

impl Default for ChannelProcessor {
    fn default() -> Self {
        Self {
            history: [0.0; BAND_COUNT * 6],
            current: 0,
            minus_one: 2,
            minus_two: 1,
        }
    }
}

impl ChannelProcessor {
    fn process(&mut self, samples: &mut [f32], band_multipliers: &[f32; BAND_COUNT]) {
        for sample in samples.iter_mut() {
            let s = *sample;
            let mut result = s * 0.25;

            for (band_index, coeff) in COEFFICIENTS_48000.iter().enumerate() {
                let x = band_index * 6;
                let y = x + 3;

                let band_result = coeff.beta.mul_add(
                    -self.history[y + self.minus_two],
                    coeff.gamma.mul_add(
                        self.history[y + self.minus_one],
                        coeff.alpha * (s - self.history[x + self.minus_two]),
                    ),
                );

                self.history[x + self.current] = s;
                self.history[y + self.current] = band_result;

                result = band_result.mul_add(band_multipliers[band_index], result);
            }

            *sample = (result * 4.0).clamp(-1.0, 1.0);

            self.current = (self.current + 1) % 3;
            self.minus_one = (self.minus_one + 1) % 3;
            self.minus_two = (self.minus_two + 1) % 3;
        }
    }

    fn reset(&mut self) {
        self.history.fill(0.0);
        self.current = 0;
        self.minus_one = 2;
        self.minus_two = 1;
    }
}

#[derive(Debug, Clone)]
pub struct EqualizerFilter {
    bands: [f32; BAND_COUNT],
    channels: [ChannelProcessor; 2],
}

impl EqualizerFilter {
    #[must_use]
    pub fn new(bands: [f32; BAND_COUNT]) -> Self {
        Self {
            bands,
            channels: Default::default(),
        }
    }
}

impl PcmFilter for EqualizerFilter {
    fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        let end = offset + len;
        self.channels[0].process(&mut channels[0][offset..end], &self.bands);
        self.channels[1].process(&mut channels[1][offset..end], &self.bands);
    }

    fn reset(&mut self) {
        self.channels[0].reset();
        self.channels[1].reset();
    }
}
