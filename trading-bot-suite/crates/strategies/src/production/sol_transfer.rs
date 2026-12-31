use std::collections::{BTreeMap, VecDeque};

use sha2::{Digest, Sha256};

use super::{
    CausalCut, ComplexState, CoreError, CubicJet, CubicSample, OwnerHeader, RESPONSE_DECAYS,
    causal_cubic_jet, complex_filter_update, finite, seconds, sigmoid,
};

pub const SCALES_SECONDS: [f64; 4] = [0.05, 0.20, 1.0, 5.0];
pub const HORIZONS_SECONDS: [f64; 3] = [0.20, 1.0, 5.0];
const MODE_COUNT: usize = 9;
const MAX_SLEEVES: usize = 3;
const MAX_ENDPOINTS_PER_JET: usize = 64;
const MODE_MEANS: [[f64; 6]; MODE_COUNT] = [
    [2.0, 1.0, 1.0, 0.5, 0.5, 0.0],
    [1.0, 1.0, 0.0, 0.0, 0.3, 0.5],
    [1.0, 0.5, -2.0, -1.0, -0.3, 1.0],
    [0.0, 0.0, 0.0, 0.0, 0.0, 1.0],
    [-1.0, 0.0, -2.0, -1.0, -0.5, 0.8],
    [-2.0, -1.0, -1.0, -0.5, -0.5, 0.0],
    [-1.0, -1.0, 0.0, 0.0, -0.3, 0.5],
    [-1.0, -0.5, 2.0, 1.0, 0.3, 1.0],
    [1.0, 0.5, 1.0, 0.5, 0.5, 0.2],
];

#[derive(Debug, Clone, PartialEq)]
pub struct EndpointSample {
    pub generation: u64,
    pub event_id: String,
    pub sequence: u64,
    pub event_ns: u64,
    pub admission_ns: u64,
    pub value: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScalePrimitives {
    pub scale_seconds: f64,
    pub underlying: Vec<EndpointSample>,
    pub kalshi: Vec<EndpointSample>,
    pub signed_flow: f64,
    pub book_pressure: f64,
    pub absorption: f64,
    pub response_completion: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SleeveSide {
    Yes,
    No,
}

impl SleeveSide {
    const fn sign(self) -> f64 {
        match self {
            Self::Yes => 1.0,
            Self::No => -1.0,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SleeveSeed {
    pub sleeve_id: String,
    pub side: SleeveSide,
    pub primary_scale: usize,
    pub horizon: usize,
    pub birth_ns: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TransferPrimitives {
    pub cut: CausalCut,
    pub scales: [ScalePrimitives; 4],
    pub sleeves: Vec<SleeveSeed>,
    pub efficient_yes_log_odds: f64,
    pub yes_spread: f64,
    pub no_spread: f64,
    pub quantity: f64,
    pub benchmark_probability_yes: f64,
    pub mandatory_benchmark_admission_ns: u64,
    pub book_admission_ns: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct JetState {
    pub level: f64,
    pub velocity: f64,
    pub acceleration: f64,
    pub jerk: f64,
    pub curvature: f64,
    pub sigma: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Normalizer {
    mean: f64,
    variance: f64,
    initialized: bool,
}

impl Default for Normalizer {
    fn default() -> Self {
        Self {
            mean: 0.0,
            variance: 1e-12,
            initialized: false,
        }
    }
}

impl Normalizer {
    fn update(&mut self, value: f64, elapsed: f64, scale: f64) -> f64 {
        if !self.initialized {
            self.mean = value;
            self.variance = value.powi(2).max(1e-12);
            self.initialized = true;
            return 0.0;
        }
        let alpha = 1.0 - (-elapsed / scale).exp();
        let residual = value - self.mean;
        self.mean += alpha * residual;
        self.variance = ((1.0 - alpha) * self.variance + alpha * residual.powi(2)).max(1e-12);
        ((value - self.mean) / self.variance.sqrt()).clamp(-8.0, 8.0)
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
struct EndpointBank {
    samples: VecDeque<EndpointSample>,
    replay: BTreeMap<(u64, String, u64), [u8; 32]>,
    maximum_sequence: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
struct ScaleState {
    underlying: JetState,
    kalshi: JetState,
    normalizer_underlying: Normalizer,
    normalizer_kalshi: Normalizer,
    filter_underlying: ComplexState,
    filter_kalshi: ComplexState,
    cross_spectrum: ComplexState,
    spectrum_underlying: f64,
    spectrum_kalshi: f64,
    response: [f64; 4],
    residual_variance: f64,
    mode_posterior: [f64; MODE_COUNT],
    underlying_endpoints: EndpointBank,
    kalshi_endpoints: EndpointBank,
}

impl Default for ScaleState {
    fn default() -> Self {
        let mut mode_posterior = [0.0; MODE_COUNT];
        mode_posterior[0] = 1.0;
        Self {
            underlying: JetState::default(),
            kalshi: JetState::default(),
            normalizer_underlying: Normalizer::default(),
            normalizer_kalshi: Normalizer::default(),
            filter_underlying: ComplexState::default(),
            filter_kalshi: ComplexState::default(),
            cross_spectrum: ComplexState::default(),
            spectrum_underlying: 1e-12,
            spectrum_kalshi: 1e-12,
            response: [0.0; 4],
            residual_variance: 1e-4,
            mode_posterior,
            underlying_endpoints: EndpointBank::default(),
            kalshi_endpoints: EndpointBank::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct SleeveState {
    id: String,
    side: SleeveSide,
    primary_scale: usize,
    horizon: usize,
    birth_ns: u64,
    expiry_ns: u64,
    areas: [f64; 4],
    previous_points: [Option<(f64, f64)>; 4],
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScaleDiagnostic {
    pub underlying: JetState,
    pub kalshi: JetState,
    pub amplitude_underlying: f64,
    pub amplitude_kalshi: f64,
    pub phase_difference: f64,
    pub coherence: f64,
    pub group_delay_seconds: f64,
    pub continuation: f64,
    pub exhaustion: f64,
    pub false_bottom: f64,
    pub resumed: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TransferForecast {
    pub sleeve_id: String,
    pub side: SleeveSide,
    pub horizon_seconds: f64,
    pub expiry_ns: u64,
    pub predicted_turn_seconds: f64,
    pub predicted_amplitude: f64,
    pub delta_log_odds: f64,
    pub future_executable_bid: f64,
    pub uncertainty_per_contract: f64,
    pub turn_margin_debit: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TransferOutput {
    pub header: OwnerHeader,
    pub scales: [ScaleDiagnostic; 4],
    pub forecasts: Vec<TransferForecast>,
    pub settlement_probability_yes: f64,
}

#[derive(Debug, Clone, Default)]
pub struct SolTransferCore {
    header: OwnerHeader,
    scales: [ScaleState; 4],
    sleeves: Vec<SleeveState>,
}

impl SolTransferCore {
    pub fn advance(
        &mut self,
        primitives: &TransferPrimitives,
    ) -> Result<TransferOutput, CoreError> {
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

    fn advance_valid(
        &mut self,
        primitives: &TransferPrimitives,
    ) -> Result<TransferOutput, CoreError> {
        let elapsed = self
            .header
            .last_cut_ns
            .map_or(0.0, |prior| seconds(primitives.cut.cut_ns - prior));
        self.sleeves
            .retain(|sleeve| sleeve.expiry_ns > primitives.cut.cut_ns);
        self.install_sleeves(&primitives.sleeves, primitives.cut)?;

        let mut diagnostics = [ScaleDiagnostic {
            underlying: JetState::default(),
            kalshi: JetState::default(),
            amplitude_underlying: 0.0,
            amplitude_kalshi: 0.0,
            phase_difference: 0.0,
            coherence: 0.0,
            group_delay_seconds: 0.0,
            continuation: 0.0,
            exhaustion: 0.0,
            false_bottom: 0.0,
            resumed: 0.0,
        }; 4];

        for (index, input) in primitives.scales.iter().enumerate() {
            let scale = SCALES_SECONDS[index];
            let state = &mut self.scales[index];
            admit_endpoint_samples(
                &mut state.underlying_endpoints,
                &input.underlying,
                primitives.cut,
                self.header.last_cut_ns,
            )?;
            admit_endpoint_samples(
                &mut state.kalshi_endpoints,
                &input.kalshi,
                primitives.cut,
                self.header.last_cut_ns,
            )?;
            let retained_underlying: Vec<_> =
                state.underlying_endpoints.samples.iter().cloned().collect();
            let retained_kalshi: Vec<_> = state.kalshi_endpoints.samples.iter().cloned().collect();
            let raw_underlying = fit_samples(&retained_underlying, primitives.cut, scale)?;
            let raw_kalshi = fit_samples(&retained_kalshi, primitives.cut, scale)?;
            let prior_underlying = state.underlying;
            let standardized_underlying =
                state
                    .normalizer_underlying
                    .update(raw_underlying.level, elapsed, scale);
            let standardized_kalshi =
                state
                    .normalizer_kalshi
                    .update(raw_kalshi.level, elapsed, scale);
            state.underlying =
                jet_state(raw_underlying, state.normalizer_underlying.variance, scale);
            state.kalshi = jet_state(raw_kalshi, state.normalizer_kalshi.variance, scale);
            if elapsed == 0.0 && !self.header.valid {
                state.filter_underlying = ComplexState::new(standardized_underlying, 0.0);
                state.filter_kalshi = ComplexState::new(standardized_kalshi, 0.0);
            } else {
                state.filter_underlying = complex_filter_update(
                    state.filter_underlying,
                    standardized_underlying,
                    elapsed,
                    scale,
                )?;
                state.filter_kalshi = complex_filter_update(
                    state.filter_kalshi,
                    standardized_kalshi,
                    elapsed,
                    scale,
                )?;
            }
            let decay = (-elapsed / scale).exp();
            let cross = state
                .filter_underlying
                .multiply(state.filter_kalshi.conjugate());
            state.cross_spectrum = state
                .cross_spectrum
                .scale(decay)
                .add(cross.scale(1.0 - decay));
            state.spectrum_underlying = decay.mul_add(
                state.spectrum_underlying,
                (1.0 - decay) * state.filter_underlying.magnitude().powi(2),
            );
            state.spectrum_kalshi = decay.mul_add(
                state.spectrum_kalshi,
                (1.0 - decay) * state.filter_kalshi.magnitude().powi(2),
            );
            let amplitude_underlying = state.filter_underlying.magnitude();
            let amplitude_kalshi = state.filter_kalshi.magnitude();
            let phase_difference =
                gated_phase_difference(state.filter_underlying, state.filter_kalshi);
            let coherence = (state.cross_spectrum.magnitude().powi(2)
                / (state.spectrum_underlying * state.spectrum_kalshi + 1e-12))
                .clamp(0.0, 1.0);
            let group_delay = (state.cross_spectrum.phase() * scale / std::f64::consts::TAU)
                .clamp(-scale / 2.0, scale / 2.0);
            let innovation = state.underlying.velocity * scale;
            for (response, decay_rate) in state.response.iter_mut().zip(RESPONSE_DECAYS) {
                *response = (-decay_rate * elapsed).exp().mul_add(*response, innovation);
            }

            let area = self
                .sleeves
                .iter()
                .map(|sleeve| sleeve.areas[index])
                .sum::<f64>()
                / self.sleeves.len().max(1) as f64;
            let observation = [
                state.underlying.velocity * scale,
                state.kalshi.velocity * scale,
                state.underlying.acceleration * scale.powi(2),
                state.kalshi.acceleration * scale.powi(2),
                area,
                input.response_completion,
            ]
            .map(|value| value.clamp(-8.0, 8.0));
            state.mode_posterior = imm_update(state.mode_posterior, observation)?;
            let (continuation, exhaustion, false_bottom, resumed) =
                mode_aggregates(&state.mode_posterior);
            let predicted = scale_delta(
                state,
                input,
                area,
                phase_difference,
                coherence,
                continuation,
                exhaustion,
                false_bottom,
                resumed,
                HORIZONS_SECONDS[0],
            );
            let observed = state.kalshi.velocity * elapsed;
            let residual = observed - predicted;
            state.residual_variance =
                decay.mul_add(state.residual_variance, (1.0 - decay) * residual.powi(2));
            diagnostics[index] = ScaleDiagnostic {
                underlying: state.underlying,
                kalshi: state.kalshi,
                amplitude_underlying,
                amplitude_kalshi,
                phase_difference,
                coherence,
                group_delay_seconds: group_delay,
                continuation,
                exhaustion,
                false_bottom,
                resumed,
            };
            if elapsed == 0.0 && prior_underlying != JetState::default() {
                return Err(CoreError::InvalidCut);
            }
        }

        self.update_areas(&diagnostics);
        let forecasts = self.forecasts(primitives, &diagnostics)?;
        self.header.commit(primitives.cut, true);
        Ok(TransferOutput {
            header: self.header,
            scales: diagnostics,
            forecasts,
            settlement_probability_yes: primitives.benchmark_probability_yes,
        })
    }

    fn install_sleeves(&mut self, seeds: &[SleeveSeed], cut: CausalCut) -> Result<(), CoreError> {
        for seed in seeds {
            if seed.sleeve_id.is_empty()
                || seed.primary_scale >= SCALES_SECONDS.len()
                || seed.horizon >= HORIZONS_SECONDS.len()
                || seed.birth_ns > cut.cut_ns
            {
                return Err(CoreError::InvalidNumericDomain);
            }
            let expiry_ns = seed
                .birth_ns
                .saturating_add((HORIZONS_SECONDS[seed.horizon] * 1e9) as u64);
            if let Some(existing) = self.sleeves.iter().find(|row| row.id == seed.sleeve_id) {
                if existing.side != seed.side
                    || existing.primary_scale != seed.primary_scale
                    || existing.horizon != seed.horizon
                    || existing.birth_ns != seed.birth_ns
                    || existing.expiry_ns != expiry_ns
                {
                    return Err(CoreError::ConflictingReplay);
                }
                continue;
            }
            if self.sleeves.len() >= MAX_SLEEVES {
                return Err(CoreError::CapacityExceeded);
            }
            self.sleeves.push(SleeveState {
                id: seed.sleeve_id.clone(),
                side: seed.side,
                primary_scale: seed.primary_scale,
                horizon: seed.horizon,
                birth_ns: seed.birth_ns,
                expiry_ns,
                areas: [0.0; 4],
                previous_points: [None; 4],
            });
        }
        self.sleeves.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(())
    }

    fn update_areas(&mut self, diagnostics: &[ScaleDiagnostic; 4]) {
        for sleeve in &mut self.sleeves {
            for (index, diagnostic) in diagnostics.iter().enumerate() {
                let point = (diagnostic.underlying.level, diagnostic.kalshi.level);
                if let Some(previous) = sleeve.previous_points[index] {
                    sleeve.areas[index] = chen_area(sleeve.areas[index], previous, point);
                }
                sleeve.previous_points[index] = Some(point);
            }
        }
    }

    fn forecasts(
        &self,
        primitives: &TransferPrimitives,
        diagnostics: &[ScaleDiagnostic; 4],
    ) -> Result<Vec<TransferForecast>, CoreError> {
        let mut forecasts = Vec::with_capacity(self.sleeves.len());
        for sleeve in &self.sleeves {
            if sleeve.expiry_ns <= primitives.cut.cut_ns {
                continue;
            }
            let primary = sleeve.primary_scale;
            let horizon = HORIZONS_SECONDS[sleeve.horizon];
            let diagnostic = diagnostics[primary];
            let state = &self.scales[primary];
            let scale = SCALES_SECONDS[primary];
            let group_delay = diagnostic.group_delay_seconds;
            let r_turn = (diagnostic.exhaustion
                + diagnostic.false_bottom
                + 0.03 * (scale.powi(3) * (state.underlying.jerk - state.kalshi.jerk)).abs()
                + 0.12 * (state.underlying.curvature - state.kalshi.curvature).abs()
                + 0.20 * group_delay.abs() / scale)
                .clamp(0.0, 1.0);
            let turn_time = horizon * (1.0 - r_turn);
            let effective_horizon = horizon.min(turn_time).max(1e-6);
            let mut delta = 0.0;
            let mut variance = 0.0;
            let mut valid = 0_u32;
            for (index, scale_diagnostic) in diagnostics.iter().copied().enumerate() {
                let area = sleeve.areas[index];
                let row = &primitives.scales[index];
                delta += scale_delta(
                    &self.scales[index],
                    row,
                    area,
                    scale_diagnostic.phase_difference,
                    scale_diagnostic.coherence,
                    scale_diagnostic.continuation,
                    scale_diagnostic.exhaustion,
                    scale_diagnostic.false_bottom,
                    scale_diagnostic.resumed,
                    effective_horizon,
                );
                variance += self.scales[index].residual_variance;
                valid += 1;
            }
            if valid == 0 {
                return Err(CoreError::MissingMandatoryTruth);
            }
            delta /= f64::from(valid);
            variance /= f64::from(valid);
            let sign = sleeve.side.sign();
            let center = sigmoid(sign * (primitives.efficient_yes_log_odds + delta));
            let spread = if sleeve.side == SleeveSide::Yes {
                primitives.yes_spread
            } else {
                primitives.no_spread
            };
            let depth = (0.001 * primitives.quantity).min(0.05);
            let bid = (center - 0.35 * spread - depth).clamp(0.001, 0.999);
            let coherence_mean = diagnostics.iter().map(|row| row.coherence).sum::<f64>() / 4.0;
            let uncertainty =
                (center * (1.0 - center) * (variance + 0.01 * (1.0 - coherence_mean)).sqrt())
                    .clamp(0.001, 0.25);
            let amplitude = diagnostic
                .amplitude_underlying
                .min(diagnostic.amplitude_kalshi);
            forecasts.push(TransferForecast {
                sleeve_id: sleeve.id.clone(),
                side: sleeve.side,
                horizon_seconds: horizon,
                expiry_ns: sleeve.expiry_ns,
                predicted_turn_seconds: turn_time,
                predicted_amplitude: amplitude,
                delta_log_odds: delta,
                future_executable_bid: bid,
                uncertainty_per_contract: uncertainty,
                turn_margin_debit: primitives.quantity * (0.01 * amplitude).min(0.05) * r_turn,
            });
        }
        Ok(forecasts)
    }

    fn reset(&mut self) {
        self.scales = std::array::from_fn(|_| ScaleState::default());
        self.sleeves.clear();
    }
}

fn admit_endpoint_samples(
    bank: &mut EndpointBank,
    samples: &[EndpointSample],
    cut: CausalCut,
    prior_cut_ns: Option<u64>,
) -> Result<(), CoreError> {
    if samples.len() > MAX_ENDPOINTS_PER_JET {
        return Err(CoreError::CapacityExceeded);
    }
    let mut ordered = samples.to_vec();
    ordered.sort_by(|left, right| {
        left.sequence
            .cmp(&right.sequence)
            .then_with(|| left.admission_ns.cmp(&right.admission_ns))
            .then_with(|| left.event_ns.cmp(&right.event_ns))
            .then_with(|| left.event_id.cmp(&right.event_id))
    });
    let mut new_rows = Vec::new();
    for sample in ordered {
        cut.admits(sample.admission_ns)?;
        finite(&[sample.value])?;
        if sample.generation != cut.generation
            || sample.event_ns > cut.cut_ns
            || sample.event_id.is_empty()
            || sample.sequence == 0
        {
            return Err(CoreError::InvalidGeneration);
        }
        let digest = endpoint_digest(&sample);
        let key = (sample.generation, sample.event_id.clone(), sample.sequence);
        if let Some(existing) = bank.replay.get(&key) {
            if existing != &digest {
                return Err(CoreError::ConflictingReplay);
            }
            continue;
        }
        if bank
            .maximum_sequence
            .is_some_and(|maximum| sample.sequence <= maximum)
        {
            return Err(CoreError::ConflictingReplay);
        }
        if prior_cut_ns.is_some_and(|prior| sample.admission_ns <= prior) {
            return Err(CoreError::InvalidCut);
        }
        bank.maximum_sequence = Some(sample.sequence);
        bank.replay.insert(key, digest);
        new_rows.push(sample);
    }
    let mut retained: Vec<_> = bank.samples.drain(..).collect();
    retained.extend(new_rows);
    retained.sort_by(|left, right| {
        left.event_ns
            .cmp(&right.event_ns)
            .then_with(|| left.admission_ns.cmp(&right.admission_ns))
            .then_with(|| left.sequence.cmp(&right.sequence))
            .then_with(|| left.event_id.cmp(&right.event_id))
    });
    if retained.len() > MAX_ENDPOINTS_PER_JET {
        retained.drain(..retained.len() - MAX_ENDPOINTS_PER_JET);
    }
    bank.replay = retained
        .iter()
        .map(|sample| {
            (
                (sample.generation, sample.event_id.clone(), sample.sequence),
                endpoint_digest(sample),
            )
        })
        .collect();
    bank.samples = retained.into();
    Ok(())
}

fn endpoint_digest(sample: &EndpointSample) -> [u8; 32] {
    Sha256::digest(format!(
        "{}:{}:{}:{}:{}:{:016x}",
        sample.generation,
        sample.event_id,
        sample.sequence,
        sample.event_ns,
        sample.admission_ns,
        sample.value.to_bits()
    ))
    .into()
}

fn fit_samples(
    samples: &[EndpointSample],
    cut: CausalCut,
    scale: f64,
) -> Result<CubicJet, CoreError> {
    if samples.len() > MAX_ENDPOINTS_PER_JET {
        return Err(CoreError::CapacityExceeded);
    }
    let mut identities = BTreeMap::<(u64, String, u64), [u8; 32]>::new();
    let mut accepted = Vec::with_capacity(samples.len());
    for sample in samples {
        cut.admits(sample.admission_ns)?;
        if sample.generation != cut.generation || sample.event_ns > cut.cut_ns {
            return Err(CoreError::InvalidGeneration);
        }
        finite(&[sample.value])?;
        let payload = endpoint_digest(sample);
        let key = (sample.generation, sample.event_id.clone(), sample.sequence);
        if let Some(existing) = identities.get(&key) {
            if existing != &payload {
                return Err(CoreError::ConflictingReplay);
            }
            continue;
        }
        identities.insert(key, payload);
        accepted.push(CubicSample {
            event_ns: sample.event_ns,
            value: sample.value,
        });
    }
    accepted.sort_by(|left, right| {
        left.event_ns
            .cmp(&right.event_ns)
            .then_with(|| left.value.total_cmp(&right.value))
    });
    causal_cubic_jet(&accepted, cut.cut_ns, scale)
}

fn jet_state(raw: CubicJet, variance: f64, scale: f64) -> JetState {
    let sigma = variance.sqrt().max(1e-6);
    let velocity_normalized = raw.velocity * scale / sigma;
    let acceleration_normalized = raw.acceleration * scale.powi(2) / sigma;
    JetState {
        level: raw.level,
        velocity: raw.velocity,
        acceleration: raw.acceleration,
        jerk: raw.jerk,
        curvature: acceleration_normalized / (1.0 + velocity_normalized.powi(2)).powf(1.5),
        sigma,
    }
}

#[must_use]
pub fn chen_area(area: f64, previous: (f64, f64), next: (f64, f64)) -> f64 {
    area + 0.5 * (previous.0 * next.1 - previous.1 * next.0)
}

#[must_use]
pub fn gated_phase_difference(underlying: ComplexState, kalshi: ComplexState) -> f64 {
    if underlying.magnitude() <= 0.05 || kalshi.magnitude() <= 0.05 {
        return 0.0;
    }
    wrap_phase(underlying.phase() - kalshi.phase())
}

#[must_use]
pub fn wrap_phase(value: f64) -> f64 {
    (value + std::f64::consts::PI).rem_euclid(std::f64::consts::TAU) - std::f64::consts::PI
}

pub fn imm_update(
    prior: [f64; MODE_COUNT],
    observation: [f64; 6],
) -> Result<[f64; MODE_COUNT], CoreError> {
    finite(&prior)?;
    finite(&observation)?;
    let mut predicted = [0.0; MODE_COUNT];
    for source in 0..MODE_COUNT {
        let primary = [1, 2, 3, 4, 5, 6, 7, 8, 0][source];
        let recovery = [0, 1, 1, 8, 1, 5, 6, 6, 8][source];
        predicted[source] += 0.70 * prior[source];
        predicted[primary] += 0.20 * prior[source];
        predicted[recovery] += 0.10 * prior[source];
    }
    let mut log_weights = [f64::NEG_INFINITY; MODE_COUNT];
    for mode in 0..MODE_COUNT {
        if predicted[mode] > 0.0 {
            let squared = observation
                .iter()
                .zip(MODE_MEANS[mode])
                .map(|(value, mean)| (value - mean).powi(2))
                .sum::<f64>();
            log_weights[mode] = predicted[mode].ln() - 0.5 * squared;
        }
    }
    let maximum = log_weights
        .iter()
        .copied()
        .fold(f64::NEG_INFINITY, f64::max);
    let normalization = log_weights
        .iter()
        .map(|weight| (weight - maximum).exp())
        .sum::<f64>();
    if !normalization.is_finite() || normalization <= 0.0 {
        return Err(CoreError::InvalidNumericDomain);
    }
    Ok(log_weights.map(|weight| (weight - maximum).exp() / normalization))
}

fn mode_aggregates(posterior: &[f64; MODE_COUNT]) -> (f64, f64, f64, f64) {
    (
        posterior[0] + posterior[1] + posterior[5] + posterior[6],
        posterior[2],
        posterior[7],
        posterior[8],
    )
}

fn scale_delta(
    state: &ScaleState,
    input: &ScalePrimitives,
    area: f64,
    phase: f64,
    coherence: f64,
    continuation: f64,
    exhaustion: f64,
    false_bottom: f64,
    resumed: f64,
    horizon: f64,
) -> f64 {
    let kernel = state
        .response
        .iter()
        .zip(RESPONSE_DECAYS)
        .map(|(response, decay)| 0.0625 * (1.0 - (-decay * horizon).exp()) * response)
        .sum::<f64>();
    let jump = (state.underlying.velocity
        - if state.underlying.velocity.abs() <= 4.0 * state.underlying.sigma {
            state.underlying.velocity
        } else {
            0.0
        })
    .clamp(-8.0, 8.0);
    kernel
        + 0.05 * input.signed_flow
        + 0.04 * input.book_pressure
        + 0.03 * (input.absorption - 0.5)
        + 0.06 * jump
        + 0.05 * area
        + 0.04 * phase.sin()
        + 0.04 * coherence
        + 0.08 * continuation
        - 0.10 * exhaustion
        - 0.10 * false_bottom
        + 0.06 * resumed
}

fn validate_primitives(primitives: &TransferPrimitives) -> Result<(), CoreError> {
    primitives.cut.validate()?;
    primitives
        .cut
        .admits(primitives.mandatory_benchmark_admission_ns)?;
    primitives.cut.admits(primitives.book_admission_ns)?;
    finite(&[
        primitives.efficient_yes_log_odds,
        primitives.yes_spread,
        primitives.no_spread,
        primitives.quantity,
        primitives.benchmark_probability_yes,
    ])?;
    if primitives.yes_spread < 0.0
        || primitives.no_spread < 0.0
        || primitives.quantity <= 0.0
        || !(0.0..=1.0).contains(&primitives.benchmark_probability_yes)
        || primitives.sleeves.len() > MAX_SLEEVES
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    for (index, scale) in primitives.scales.iter().enumerate() {
        finite(&[
            scale.scale_seconds,
            scale.signed_flow,
            scale.book_pressure,
            scale.absorption,
            scale.response_completion,
        ])?;
        if scale.scale_seconds.to_bits() != SCALES_SECONDS[index].to_bits()
            || !(0.0..=1.0).contains(&scale.absorption)
            || !(0.0..=1.0).contains(&scale.response_completion)
        {
            return Err(CoreError::IncompleteBank);
        }
    }
    Ok(())
}
