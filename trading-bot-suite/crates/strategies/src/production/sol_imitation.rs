use std::collections::{BTreeMap, BTreeSet};

use sha2::{Digest, Sha256};

use super::{
    CausalCut, ComplexState, CoreError, OwnerHeader, RESPONSE_DECAYS, complex_filter_update,
    finite, logit, seconds, sigmoid,
};

pub const CHANNEL_COUNT: usize = 16;
pub const SCALE_COUNT: usize = 4;
pub const SCALES_SECONDS: [f64; SCALE_COUNT] = [0.05, 0.20, 1.0, 5.0];
pub const HORIZONS_SECONDS: [f64; 3] = [0.20, 1.0, 5.0];
pub const SCORER_DIGEST: &str = "2df6bda791b9c573685af7a37e1cf3b9eb5e22cd198ea1b55daaf2a09d063665";
pub const SCORER_WEIGHTS: [f64; CHANNEL_COUNT] = [
    0.0, 0.16, 0.20, 0.18, 0.20, 0.08, 0.08, 0.15, -0.03, 0.08, 0.11, 0.10, 0.08, 0.06, 0.13, 0.07,
];
const MANDATORY_CHANNELS: [usize; 4] = [4, 10, 11, 15];
const MAX_SHEAF_CELLS: usize = 64;
const MAX_REPLAY_PER_CHANNEL: usize = 64;

#[derive(Debug, Clone, PartialEq)]
pub struct ChannelSample {
    pub generation: u64,
    pub channel: usize,
    pub event_id: String,
    pub sequence: u64,
    pub event_ns: u64,
    pub admission_ns: u64,
    pub value: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SheafCell {
    pub cell_id: String,
    pub source_value: f64,
    pub target_value: f64,
    pub restriction_scale: f64,
    pub source_unit: String,
    pub target_unit: String,
    pub source_basis: String,
    pub target_basis: String,
    pub source_time_basis: String,
    pub target_time_basis: String,
    pub admission_ns: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OracleSide {
    Yes,
    No,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SleeveSeed {
    pub sleeve_id: String,
    pub side: OracleSide,
    pub horizon: usize,
    pub scale: usize,
    pub birth_ns: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OraclePrimitives {
    pub cut: CausalCut,
    pub channels: Vec<ChannelSample>,
    pub sheaf_cells: Vec<SheafCell>,
    pub sleeves: Vec<SleeveSeed>,
    pub graph_uot_z: f64,
    pub pending_demand_z: f64,
    pub route_envelope: Option<f64>,
    pub account_conflict_probability: f64,
    pub efficient_yes_log_odds: f64,
    pub yes_spread: f64,
    pub no_spread: f64,
    pub quantity: f64,
    pub book_admission_ns: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Standardizer {
    mean: f64,
    variance: f64,
    initialized: bool,
}

impl Default for Standardizer {
    fn default() -> Self {
        Self {
            mean: 0.0,
            variance: 1e-10,
            initialized: false,
        }
    }
}

impl Standardizer {
    fn update(&mut self, value: f64, elapsed: f64, half_life: f64) -> f64 {
        if !self.initialized {
            self.mean = value;
            self.variance = value.powi(2).max(1e-10);
            self.initialized = true;
            return 0.0;
        }
        let alpha = 1.0 - 2.0_f64.powf(-elapsed / half_life);
        let residual = value - self.mean;
        self.mean += alpha * residual;
        self.variance = ((1.0 - alpha) * self.variance + alpha * residual.powi(2)).max(1e-10);
        ((value - self.mean) / self.variance.sqrt()).clamp(-4.0, 4.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct FilterCell {
    standardizer: Standardizer,
    z: ComplexState,
    cross_underlying: ComplexState,
    self_spectrum: f64,
}

impl Default for FilterCell {
    fn default() -> Self {
        Self {
            standardizer: Standardizer::default(),
            z: ComplexState::default(),
            cross_underlying: ComplexState::default(),
            self_spectrum: 1e-12,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct SourceScorerState {
    underlying_ema: [f64; 3],
    kalshi_ema: [f64; 3],
    prior_underlying_centered: f64,
    prior_kalshi_centered: f64,
    prior_underlying_velocity: f64,
    prior_kalshi_velocity: f64,
    initialized: bool,
}

impl Default for SourceScorerState {
    fn default() -> Self {
        Self {
            underlying_ema: [0.0; 3],
            kalshi_ema: [0.0; 3],
            prior_underlying_centered: 0.0,
            prior_kalshi_centered: 0.0,
            prior_underlying_velocity: 0.0,
            prior_kalshi_velocity: 0.0,
            initialized: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct SleeveState {
    id: String,
    side: OracleSide,
    horizon: usize,
    scale: usize,
    birth_ns: u64,
    expiry_ns: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OracleForecast {
    pub horizon_seconds: f64,
    pub probability_yes: f64,
    pub probability_no: f64,
    pub bid_yes: f64,
    pub bid_no: f64,
    pub uncertainty_per_contract: f64,
    pub turn_probability: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SleeveForecast {
    pub sleeve_id: String,
    pub side: OracleSide,
    pub expiry_ns: u64,
    pub forecast: OracleForecast,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OracleOutput {
    pub header: OwnerHeader,
    pub features: [f64; CHANNEL_COUNT],
    pub contributions: [f64; CHANNEL_COUNT],
    pub raw_score: f64,
    pub target_proposal: f64,
    pub signature_words: [f64; 5],
    pub signature_areas: [f64; 10],
    pub sheaf_rms: f64,
    pub mean_coherence: f64,
    pub forecasts: [OracleForecast; 3],
    pub sleeves: Vec<SleeveForecast>,
}

#[derive(Debug, Clone)]
pub struct SolImitationCore {
    header: OwnerHeader,
    cells: [[FilterCell; SCALE_COUNT]; CHANNEL_COUNT],
    underlying_spectrum: [f64; SCALE_COUNT],
    last_channel_values: [Option<f64>; CHANNEL_COUNT],
    channel_sequences: [Option<u64>; CHANNEL_COUNT],
    replay: BTreeMap<(usize, String, u64), [u8; 32]>,
    signature_words: [f64; 5],
    signature_areas: [f64; 10],
    prior_signature_words: Option<[f64; 5]>,
    scorer: SourceScorerState,
    official_response: [f64; 4],
    underlying_response: [f64; 4],
    prior_direction: f64,
    sleeves: Vec<SleeveState>,
}

impl Default for SolImitationCore {
    fn default() -> Self {
        Self {
            header: OwnerHeader::default(),
            cells: [[FilterCell::default(); SCALE_COUNT]; CHANNEL_COUNT],
            underlying_spectrum: [1e-12; SCALE_COUNT],
            last_channel_values: [None; CHANNEL_COUNT],
            channel_sequences: [None; CHANNEL_COUNT],
            replay: BTreeMap::new(),
            signature_words: [0.0; 5],
            signature_areas: [0.0; 10],
            prior_signature_words: None,
            scorer: SourceScorerState::default(),
            official_response: [0.0; 4],
            underlying_response: [0.0; 4],
            prior_direction: 1.0,
            sleeves: Vec::new(),
        }
    }
}

impl SolImitationCore {
    pub fn advance(&mut self, primitives: &OraclePrimitives) -> Result<OracleOutput, CoreError> {
        let disposition = self.header.classify(primitives.cut)?;
        validate_primitives(primitives)?;
        if matches!(disposition, super::CutDisposition::ResetGeneration) {
            self.reset();
            self.header.reset(primitives.cut);
            return Err(CoreError::MissingMandatoryTruth);
        }
        let mut staged = self.clone();
        let output = staged.advance_valid(primitives)?;
        *self = staged;
        Ok(output)
    }

    fn advance_valid(&mut self, primitives: &OraclePrimitives) -> Result<OracleOutput, CoreError> {
        let elapsed = self
            .header
            .last_cut_ns
            .map_or(0.0, |prior| seconds(primitives.cut.cut_ns - prior));
        let admitted = self.admit_channels(primitives)?;
        self.sleeves
            .retain(|sleeve| sleeve.expiry_ns > primitives.cut.cut_ns);
        self.install_sleeves(&primitives.sleeves, primitives.cut)?;
        let standardized = self.advance_filters(&admitted, elapsed)?;
        let y = widely_linear_bank(&self.cells);
        let underlying_by_scale = std::array::from_fn(|scale| {
            y[0][scale]
                .scale(0.50)
                .add(y[5][scale].scale(0.35))
                .add(y[4][scale].scale(0.15))
        });
        self.update_spectra(&y, &underlying_by_scale, elapsed);
        let mean_y: [ComplexState; CHANNEL_COUNT] = std::array::from_fn(|channel| {
            y[channel]
                .iter()
                .fold(ComplexState::default(), |total, value| total.add(*value))
                .scale(0.25)
        });
        let mean_underlying = underlying_by_scale
            .iter()
            .fold(ComplexState::default(), |total, value| total.add(*value))
            .scale(0.25);
        let mean_kalshi = mean_y[10];
        let phase_gap = if mean_underlying.magnitude() > 0.05 && mean_kalshi.magnitude() > 0.05 {
            wrap_phase(mean_underlying.phase() - mean_kalshi.phase())
        } else {
            0.0
        };
        let low_amplitude = mean_underlying.magnitude() <= 0.05 || mean_kalshi.magnitude() <= 0.05;
        let slot_phase = self.last_channel_values[2].unwrap_or(0.0);
        let words = [
            mean_underlying.re,
            mean_kalshi.re,
            mean_y[12].re,
            mean_y[1].re - mean_y[0].re,
            (std::f64::consts::TAU * slot_phase).sin(),
        ];
        self.update_signature(words);
        let cycle_tension = (0.25 * mean(&self.signature_words)
            + 0.25 * mean(&self.signature_areas))
        .clamp(-2.0, 2.0);
        let transport_pressure =
            (-primitives.graph_uot_z + primitives.pending_demand_z).clamp(-4.0, 4.0);
        let sheaf_rms = sheaf_rms(&primitives.sheaf_cells, primitives.cut)?;
        let mean_coherence = self.mean_coherence(&y, &underlying_by_scale);
        let source_derivatives = self.advance_source_scorer(elapsed)?;
        self.advance_response(elapsed, standardized);
        let features = feature_vector(
            source_derivatives,
            phase_gap,
            low_amplitude,
            self.signature_areas[0],
            standardized[12],
            mean_y[11].re,
            cycle_tension,
            transport_pressure,
            self.last_channel_values[3].unwrap_or(0.5),
            primitives.account_conflict_probability,
            slot_phase,
            &self.last_channel_values,
            mean_y,
            primitives.route_envelope.unwrap_or(0.004),
            sheaf_rms,
        )?;
        let contributions = std::array::from_fn(|index| SCORER_WEIGHTS[index] * features[index]);
        let raw_score = contributions.iter().sum::<f64>();
        let target_proposal = raw_score.tanh();
        let forecasts = self.forecasts(
            primitives,
            source_derivatives,
            phase_gap,
            raw_score,
            low_amplitude,
            sheaf_rms,
            mean_coherence,
        );
        let sleeves = self
            .sleeves
            .iter()
            .filter(|sleeve| sleeve.expiry_ns > primitives.cut.cut_ns)
            .map(|sleeve| SleeveForecast {
                sleeve_id: sleeve.id.clone(),
                side: sleeve.side,
                expiry_ns: sleeve.expiry_ns,
                forecast: forecasts[sleeve.horizon],
            })
            .collect();
        self.header.commit(primitives.cut, true);
        Ok(OracleOutput {
            header: self.header,
            features,
            contributions,
            raw_score,
            target_proposal,
            signature_words: self.signature_words,
            signature_areas: self.signature_areas,
            sheaf_rms,
            mean_coherence,
            forecasts,
            sleeves,
        })
    }

    fn admit_channels(
        &mut self,
        primitives: &OraclePrimitives,
    ) -> Result<[Option<f64>; CHANNEL_COUNT], CoreError> {
        let prior_cut = self.header.last_cut_ns;
        let mut admitted = [None; CHANNEL_COUNT];
        let mut rows = primitives.channels.clone();
        rows.sort_by(|left, right| {
            left.admission_ns
                .cmp(&right.admission_ns)
                .then_with(|| left.channel.cmp(&right.channel))
                .then_with(|| left.sequence.cmp(&right.sequence))
                .then_with(|| left.event_id.cmp(&right.event_id))
        });
        for sample in rows {
            let key = (sample.channel, sample.event_id.clone(), sample.sequence);
            let digest = channel_digest(&sample);
            if let Some(existing) = self.replay.get(&key) {
                if existing != &digest {
                    return Err(CoreError::ConflictingReplay);
                }
                continue;
            }
            match self.channel_sequences[sample.channel] {
                Some(sequence) if sample.sequence != sequence.saturating_add(1) => {
                    return Err(CoreError::InvalidGeneration);
                }
                None if sample.sequence != 1 => return Err(CoreError::InvalidGeneration),
                _ => {}
            }
            if prior_cut.is_some_and(|cut| sample.admission_ns <= cut) {
                return Err(CoreError::InvalidCut);
            }
            let typed = typed_value(sample.channel, sample.value)?;
            if self
                .replay
                .keys()
                .filter(|(channel, _, _)| *channel == sample.channel)
                .count()
                >= MAX_REPLAY_PER_CHANNEL
            {
                let oldest = self
                    .replay
                    .keys()
                    .filter(|(channel, _, _)| *channel == sample.channel)
                    .min_by_key(|(_, _, sequence)| *sequence)
                    .cloned()
                    .ok_or(CoreError::CapacityExceeded)?;
                self.replay.remove(&oldest);
            }
            admitted[sample.channel] = Some(typed);
            self.last_channel_values[sample.channel] = Some(sample.value);
            self.channel_sequences[sample.channel] = Some(sample.sequence);
            self.replay.insert(key, digest);
        }
        for channel in MANDATORY_CHANNELS {
            if self.last_channel_values[channel].is_none() {
                return Err(CoreError::MissingMandatoryTruth);
            }
        }
        Ok(admitted)
    }

    fn advance_filters(
        &mut self,
        admitted: &[Option<f64>; CHANNEL_COUNT],
        elapsed: f64,
    ) -> Result<[f64; CHANNEL_COUNT], CoreError> {
        let mut standardized_mean = [0.0; CHANNEL_COUNT];
        for channel in 0..CHANNEL_COUNT {
            let Some(value) = admitted[channel] else {
                if elapsed > 0.0 {
                    for (scale, scale_seconds) in SCALES_SECONDS.iter().copied().enumerate() {
                        self.cells[channel][scale].z = complex_filter_update(
                            self.cells[channel][scale].z,
                            0.0,
                            elapsed,
                            scale_seconds,
                        )?;
                    }
                }
                continue;
            };
            for (scale_index, scale) in SCALES_SECONDS.into_iter().enumerate() {
                let cell = &mut self.cells[channel][scale_index];
                let standardized = cell.standardizer.update(value, elapsed, 10.0 * scale);
                if elapsed == 0.0 && !self.header.valid {
                    cell.z = ComplexState::new(standardized, 0.0);
                } else {
                    cell.z = complex_filter_update(cell.z, standardized, elapsed, scale)?;
                }
                standardized_mean[channel] += 0.25 * standardized;
            }
        }
        Ok(standardized_mean)
    }

    fn update_spectra(
        &mut self,
        y: &[[ComplexState; SCALE_COUNT]; CHANNEL_COUNT],
        underlying: &[ComplexState; SCALE_COUNT],
        elapsed: f64,
    ) {
        for scale in 0..SCALE_COUNT {
            let decay = (-elapsed / SCALES_SECONDS[scale]).exp();
            self.underlying_spectrum[scale] = decay.mul_add(
                self.underlying_spectrum[scale],
                (1.0 - decay) * underlying[scale].magnitude().powi(2),
            );
            for (channel, channel_values) in y.iter().enumerate() {
                let cell = &mut self.cells[channel][scale];
                cell.cross_underlying = cell.cross_underlying.scale(decay).add(
                    channel_values[scale]
                        .multiply(underlying[scale].conjugate())
                        .scale(1.0 - decay),
                );
                cell.self_spectrum = decay.mul_add(
                    cell.self_spectrum,
                    (1.0 - decay) * channel_values[scale].magnitude().powi(2),
                );
            }
        }
    }

    fn mean_coherence(
        &self,
        y: &[[ComplexState; SCALE_COUNT]; CHANNEL_COUNT],
        underlying: &[ComplexState; SCALE_COUNT],
    ) -> f64 {
        let mut total = 0.0;
        let mut count = 0_u32;
        for (channel, channel_values) in y.iter().enumerate() {
            for scale in 0..SCALE_COUNT {
                if channel_values[scale].magnitude() <= 0.05
                    || underlying[scale].magnitude() <= 0.05
                {
                    continue;
                }
                let cell = self.cells[channel][scale];
                total += (cell.cross_underlying.magnitude().powi(2)
                    / (cell.self_spectrum * self.underlying_spectrum[scale] + 1e-12))
                    .clamp(0.0, 1.0);
                count += 1;
            }
        }
        if count == 0 {
            0.0
        } else {
            total / f64::from(count)
        }
    }

    fn update_signature(&mut self, words: [f64; 5]) {
        if let Some(previous) = self.prior_signature_words {
            let mut index = 0;
            for left in 0..5 {
                for right in (left + 1)..5 {
                    self.signature_areas[index] +=
                        0.5 * (previous[left] * words[right] - previous[right] * words[left]);
                    index += 1;
                }
            }
        }
        self.signature_words = words;
        self.prior_signature_words = Some(words);
    }

    fn advance_source_scorer(&mut self, elapsed: f64) -> Result<SourceDerivatives, CoreError> {
        let mfr = self.last_channel_values[4].ok_or(CoreError::MissingMandatoryTruth)?;
        let native = self.last_channel_values[0].unwrap_or(mfr);
        let cex = self.last_channel_values[5].unwrap_or(mfr);
        let kalshi_mid = self.last_channel_values[10].ok_or(CoreError::MissingMandatoryTruth)?;
        let underlying = (0.50 * native + 0.35 * cex + 0.15 * mfr).max(1e-9).ln();
        let kalshi = logit(kalshi_mid);
        if !self.scorer.initialized {
            self.scorer.underlying_ema.fill(underlying);
            self.scorer.kalshi_ema.fill(kalshi);
            self.scorer.initialized = true;
            return Ok(SourceDerivatives {
                underlying,
                kalshi,
                underlying_centered: 0.0,
                kalshi_centered: 0.0,
                underlying_velocity: 0.0,
                kalshi_velocity: 0.0,
                underlying_acceleration: 0.0,
                kalshi_acceleration: 0.0,
                underlying_slow: underlying,
                kalshi_slow: kalshi,
            });
        }
        for (state, alpha) in self
            .scorer
            .underlying_ema
            .iter_mut()
            .zip([0.40, 0.16, 0.045])
        {
            *state += alpha * (underlying - *state);
        }
        for (state, alpha) in self.scorer.kalshi_ema.iter_mut().zip([0.42, 0.17, 0.050]) {
            *state += alpha * (kalshi - *state);
        }
        let underlying_centered = 0.60
            * (self.scorer.underlying_ema[0] - self.scorer.underlying_ema[1])
            + 0.40 * (self.scorer.underlying_ema[1] - self.scorer.underlying_ema[2]);
        let kalshi_centered = 0.60 * (self.scorer.kalshi_ema[0] - self.scorer.kalshi_ema[1])
            + 0.40 * (self.scorer.kalshi_ema[1] - self.scorer.kalshi_ema[2]);
        let dt = elapsed.clamp(1e-6, 1.0);
        let underlying_velocity =
            (underlying_centered - self.scorer.prior_underlying_centered) / dt;
        let kalshi_velocity = (kalshi_centered - self.scorer.prior_kalshi_centered) / dt;
        let underlying_acceleration =
            (underlying_velocity - self.scorer.prior_underlying_velocity) / dt;
        let kalshi_acceleration = (kalshi_velocity - self.scorer.prior_kalshi_velocity) / dt;
        self.scorer.prior_underlying_centered = underlying_centered;
        self.scorer.prior_kalshi_centered = kalshi_centered;
        self.scorer.prior_underlying_velocity = underlying_velocity;
        self.scorer.prior_kalshi_velocity = kalshi_velocity;
        Ok(SourceDerivatives {
            underlying,
            kalshi,
            underlying_centered,
            kalshi_centered,
            underlying_velocity,
            kalshi_velocity,
            underlying_acceleration,
            kalshi_acceleration,
            underlying_slow: self.scorer.underlying_ema[2],
            kalshi_slow: self.scorer.kalshi_ema[2],
        })
    }

    fn advance_response(&mut self, elapsed: f64, standardized: [f64; CHANNEL_COUNT]) {
        let official = standardized[9];
        let underlying = 0.50 * standardized[0] + 0.35 * standardized[5] + 0.15 * standardized[4];
        for (index, response_decay) in RESPONSE_DECAYS.iter().copied().enumerate() {
            let decay = (-response_decay * elapsed).exp();
            self.official_response[index] = decay.mul_add(self.official_response[index], official);
            self.underlying_response[index] =
                decay.mul_add(self.underlying_response[index], underlying);
        }
    }

    fn forecasts(
        &mut self,
        primitives: &OraclePrimitives,
        derivatives: SourceDerivatives,
        phase_gap: f64,
        raw: f64,
        low_amplitude: bool,
        sheaf_rms: f64,
        coherence: f64,
    ) -> [OracleForecast; 3] {
        let direction = if derivatives.underlying_velocity == 0.0 {
            self.prior_direction
        } else {
            derivatives.underlying_velocity.signum()
        };
        self.prior_direction = direction;
        let feature_eleven = (self.last_channel_values[12].unwrap_or(0.0) * 0.02
            + 0.05 * self.cells[11].iter().map(|cell| cell.z.re).sum::<f64>() / 4.0)
            .clamp(-4.0, 4.0);
        let exhaustion = (-direction
            * (0.7 * derivatives.underlying_acceleration
                + 0.4 * derivatives.kalshi_acceleration
                + 0.35 * derivatives.underlying_velocity
                + 0.2 * derivatives.kalshi_velocity))
            .clamp(-4.0, 4.0);
        let reversal = (exhaustion + 0.5 * phase_gap.sin() - 0.25 * direction * feature_eleven)
            .clamp(-4.0, 4.0);
        let resumed = (direction * raw - 0.5 * reversal).clamp(-4.0, 4.0);
        let turn_probability = sigmoid(-1.0 + reversal.abs() - direction * resumed);
        let missing_optional = (0..CHANNEL_COUNT)
            .filter(|channel| !MANDATORY_CHANNELS.contains(channel))
            .filter(|channel| self.last_channel_values[*channel].is_none())
            .count();
        let uncertainty = (0.01
            + 0.02 * missing_optional as f64 / 12.0
            + 0.01 * sheaf_rms
            + 0.01 * (1.0 - coherence)
            + if low_amplitude { 0.02 } else { 0.0 })
        .clamp(0.001, 0.25);
        let depth = (0.001 * primitives.quantity).min(0.05);
        std::array::from_fn(|index| {
            let horizon = HORIZONS_SECONDS[index];
            let response = (0..4)
                .map(|basis| {
                    let completion = 0.25 * (1.0 - (-RESPONSE_DECAYS[basis] * horizon).exp());
                    0.5 * completion
                        * (self.official_response[basis] + self.underlying_response[basis])
                })
                .sum::<f64>();
            let delta = [0.10, 0.16, 0.22][index] * raw - 0.05 * direction * exhaustion
                + 0.06 * reversal
                + 0.04 * resumed
                + response;
            let probability_yes = sigmoid(primitives.efficient_yes_log_odds + delta);
            OracleForecast {
                horizon_seconds: horizon,
                probability_yes,
                probability_no: 1.0 - probability_yes,
                bid_yes: (probability_yes - 0.35 * primitives.yes_spread - depth)
                    .clamp(0.001, 0.999),
                bid_no: (1.0 - probability_yes - 0.35 * primitives.no_spread - depth)
                    .clamp(0.001, 0.999),
                uncertainty_per_contract: uncertainty,
                turn_probability,
            }
        })
    }

    fn install_sleeves(&mut self, seeds: &[SleeveSeed], cut: CausalCut) -> Result<(), CoreError> {
        for seed in seeds {
            if seed.sleeve_id.is_empty()
                || seed.horizon >= 3
                || seed.scale >= SCALE_COUNT
                || seed.birth_ns > cut.cut_ns
            {
                return Err(CoreError::InvalidNumericDomain);
            }
            let expiry_ns = seed
                .birth_ns
                .saturating_add((HORIZONS_SECONDS[seed.horizon] * 1e9) as u64);
            if let Some(existing) = self
                .sleeves
                .iter()
                .find(|sleeve| sleeve.id == seed.sleeve_id)
            {
                if existing.side != seed.side
                    || existing.horizon != seed.horizon
                    || existing.scale != seed.scale
                    || existing.birth_ns != seed.birth_ns
                {
                    return Err(CoreError::ConflictingReplay);
                }
            } else {
                if self.sleeves.len() >= 3 {
                    return Err(CoreError::CapacityExceeded);
                }
                self.sleeves.push(SleeveState {
                    id: seed.sleeve_id.clone(),
                    side: seed.side,
                    horizon: seed.horizon,
                    scale: seed.scale,
                    birth_ns: seed.birth_ns,
                    expiry_ns,
                });
            }
        }
        Ok(())
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

#[derive(Debug, Clone, Copy)]
struct SourceDerivatives {
    underlying: f64,
    kalshi: f64,
    underlying_centered: f64,
    kalshi_centered: f64,
    underlying_velocity: f64,
    kalshi_velocity: f64,
    underlying_acceleration: f64,
    kalshi_acceleration: f64,
    underlying_slow: f64,
    kalshi_slow: f64,
}

#[allow(clippy::too_many_arguments)]
fn feature_vector(
    derivatives: SourceDerivatives,
    phase_gap: f64,
    low_amplitude: bool,
    signed_area: f64,
    channel_thirteen: f64,
    y_channel_twelve: f64,
    cycle_tension: f64,
    transport_pressure: f64,
    inclusion_probability: f64,
    account_conflict: f64,
    slot_phase: f64,
    raw_channels: &[Option<f64>; CHANNEL_COUNT],
    y: [ComplexState; CHANNEL_COUNT],
    route_envelope: f64,
    sheaf_defect: f64,
) -> Result<[f64; CHANNEL_COUNT], CoreError> {
    finite(&[
        phase_gap,
        signed_area,
        channel_thirteen,
        y_channel_twelve,
        cycle_tension,
        transport_pressure,
        inclusion_probability,
        account_conflict,
        slot_phase,
        route_envelope,
        sheaf_defect,
    ])?;
    let auxiliary = [6, 7, 8, 9, 13]
        .iter()
        .map(|index| y[*index].re)
        .sum::<f64>()
        / 5.0;
    let phase_cosine = if low_amplitude { 0.0 } else { phase_gap.cos() };
    Ok([
        1.0,
        (derivatives.underlying_centered * 20.0).clamp(-4.0, 4.0),
        (derivatives.kalshi_centered * 5.0).clamp(-4.0, 4.0),
        (derivatives.underlying_velocity * 2.0).clamp(-4.0, 4.0),
        (derivatives.kalshi_velocity * 0.5).clamp(-4.0, 4.0),
        (derivatives.underlying_acceleration * 0.3).clamp(-4.0, 4.0),
        (derivatives.kalshi_acceleration * 0.1).clamp(-4.0, 4.0),
        if low_amplitude { 0.0 } else { phase_gap.sin() },
        phase_cosine,
        signed_area.clamp(-4.0, 4.0),
        (channel_thirteen * 0.02 + 0.05 * y_channel_twelve).clamp(-4.0, 4.0),
        (cycle_tension * 2.0 + transport_pressure).clamp(-4.0, 4.0),
        ((inclusion_probability - 0.5) * 2.0 - account_conflict).clamp(-4.0, 4.0),
        (std::f64::consts::TAU * slot_phase).sin(),
        (derivatives.underlying
            - derivatives.underlying_slow
            - 0.35 * (derivatives.kalshi - derivatives.kalshi_slow)
            + 0.05 * auxiliary)
            .clamp(-4.0, 4.0),
        (-route_envelope * 10.0 - sheaf_defect - 0.05 * raw_channels[15].unwrap_or(0.0).abs())
            .clamp(-4.0, 4.0),
    ])
}

#[must_use]
pub fn widely_linear(
    z: ComplexState,
    weight: ComplexState,
    conjugate_weight: ComplexState,
    bias: ComplexState,
) -> ComplexState {
    weight
        .multiply(z)
        .add(conjugate_weight.multiply(z.conjugate()))
        .add(bias)
}

fn widely_linear_bank(
    cells: &[[FilterCell; SCALE_COUNT]; CHANNEL_COUNT],
) -> [[ComplexState; SCALE_COUNT]; CHANNEL_COUNT] {
    std::array::from_fn(|channel| {
        std::array::from_fn(|scale| {
            widely_linear(
                cells[channel][scale].z,
                ComplexState::new(1.0, 0.0),
                ComplexState::new(0.25, 0.0),
                ComplexState::default(),
            )
        })
    })
}

#[must_use]
pub fn fixed_score(features: &[f64; CHANNEL_COUNT]) -> (f64, f64) {
    let raw = features
        .iter()
        .zip(SCORER_WEIGHTS)
        .map(|(feature, weight)| feature * weight)
        .sum::<f64>();
    (raw, raw.tanh())
}

fn typed_value(channel: usize, value: f64) -> Result<f64, CoreError> {
    finite(&[value])?;
    let typed = match channel {
        0 | 1 | 4 | 5 | 6 | 7 | 8 | 9 => {
            if value <= 0.0 {
                return Err(CoreError::InvalidNumericDomain);
            }
            value.ln()
        }
        3 | 10 => {
            if !(0.0..=1.0).contains(&value) {
                return Err(CoreError::InvalidNumericDomain);
            }
            logit(value)
        }
        2 => {
            if !(0.0..1.0).contains(&value) {
                return Err(CoreError::InvalidNumericDomain);
            }
            value
        }
        _ => value,
    };
    Ok(typed)
}

fn sheaf_rms(cells: &[SheafCell], cut: CausalCut) -> Result<f64, CoreError> {
    if cells.len() > MAX_SHEAF_CELLS {
        return Err(CoreError::CapacityExceeded);
    }
    let mut ids = BTreeSet::new();
    let mut squared = 0.0;
    for cell in cells {
        cut.admits(cell.admission_ns)?;
        finite(&[cell.source_value, cell.target_value, cell.restriction_scale])?;
        if cell.cell_id.is_empty()
            || !ids.insert(&cell.cell_id)
            || cell.source_unit != cell.target_unit
            || cell.source_basis != cell.target_basis
            || cell.source_time_basis != cell.target_time_basis
        {
            return Err(CoreError::InvalidNumericDomain);
        }
        let residual = cell.restriction_scale * cell.source_value - cell.target_value;
        squared += residual.powi(2);
    }
    Ok((squared / cells.len().max(1) as f64).sqrt())
}

fn channel_digest(sample: &ChannelSample) -> [u8; 32] {
    Sha256::digest(format!(
        "{}:{}:{}:{}:{}:{}:{:016x}",
        sample.generation,
        sample.channel,
        sample.event_id,
        sample.sequence,
        sample.event_ns,
        sample.admission_ns,
        sample.value.to_bits()
    ))
    .into()
}

fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len().max(1) as f64
}

fn wrap_phase(value: f64) -> f64 {
    (value + std::f64::consts::PI).rem_euclid(std::f64::consts::TAU) - std::f64::consts::PI
}

fn validate_primitives(primitives: &OraclePrimitives) -> Result<(), CoreError> {
    primitives.cut.validate()?;
    primitives.cut.admits(primitives.book_admission_ns)?;
    finite(&[
        primitives.graph_uot_z,
        primitives.pending_demand_z,
        primitives.account_conflict_probability,
        primitives.efficient_yes_log_odds,
        primitives.yes_spread,
        primitives.no_spread,
        primitives.quantity,
    ])?;
    if primitives.channels.len() > CHANNEL_COUNT * 64
        || primitives.sheaf_cells.len() > MAX_SHEAF_CELLS
        || primitives.sleeves.len() > 3
    {
        return Err(CoreError::CapacityExceeded);
    }
    if !(0.0..=1.0).contains(&primitives.account_conflict_probability)
        || primitives.yes_spread < 0.0
        || primitives.no_spread < 0.0
        || primitives.quantity <= 0.0
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    if let Some(route) = primitives.route_envelope {
        finite(&[route])?;
        if route < 0.0 {
            return Err(CoreError::InvalidNumericDomain);
        }
    }
    for sample in &primitives.channels {
        primitives.cut.admits(sample.admission_ns)?;
        if sample.generation != primitives.cut.generation
            || sample.channel >= CHANNEL_COUNT
            || sample.event_ns > primitives.cut.cut_ns
            || sample.event_id.is_empty()
        {
            return Err(CoreError::InvalidGeneration);
        }
    }
    Ok(())
}
