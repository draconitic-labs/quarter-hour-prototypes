use std::collections::{BTreeMap, BTreeSet};

use sha2::{Digest, Sha256};

use super::btc_odds::{
    ClosingSampleEvent, ContractGeometry, EqualityRule, OddsBook, SlotKind, exact_boundary,
    validate_contract_geometry,
};
use super::{CausalCut, CoreError, OwnerHeader, RESPONSE_DECAYS, finite, logit, seconds, sigmoid};

const FAMILY_CAP: usize = 16;
const REGIME_COUNT: usize = 3;
const SLOT_COUNT: usize = 60;
const MAX_OBSERVATIONS_PER_CUT: usize = 64;
const MAX_SOURCES: usize = 64;
const MAX_IDENTITIES: usize = 4_096;
const MAX_SCENARIOS: usize = 512;
const MAX_PENDING_PER_HORIZON: usize = 1_024;
const MAX_MATURITIES_PER_CUT: usize = 8;
pub const REFERENCE_HORIZONS_SECONDS: [f64; 3] = [0.25, 1.0, 3.0];
const TRANSITION: [[f64; REGIME_COUNT]; REGIME_COUNT] =
    [[0.94, 0.03, 0.03], [0.20, 0.75, 0.05], [0.20, 0.05, 0.75]];

#[derive(Debug, Clone, PartialEq)]
pub struct ReferenceObservation {
    pub source_id: String,
    pub family_id: String,
    pub connection_generation: u64,
    pub sequence: u64,
    pub event_id: String,
    pub payload_id: String,
    pub event_ns: u64,
    pub receive_ns: u64,
    pub admission_ns: u64,
    pub price: f64,
    pub observation_variance: f64,
    pub official_anchor: bool,
    pub reported_variance: f64,
    pub reconstruction_variance: f64,
    pub snapshot: bool,
    pub gap: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DislocationPrimitives {
    pub cut: CausalCut,
    pub observations: Vec<ReferenceObservation>,
    pub closing_events: Vec<ClosingSampleEvent>,
    pub geometry: ContractGeometry,
    pub book: OddsBook,
    pub mandatory_reference_valid: bool,
    pub mandatory_private_valid: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RegimeState {
    pub mean: f64,
    pub covariance: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FamilyState {
    pub family_id: String,
    pub basis: f64,
    pub basis_variance: f64,
    pub innovation_variance: f64,
    pub observation_variance: f64,
    pub last_log_price: f64,
}

#[derive(Debug, Clone)]
struct SourceCursor {
    connection_generation: u64,
    sequence: u64,
    event_ns: u64,
    valid: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct SlotState {
    provisional: Option<(i64, u64)>,
    official: Option<(i64, u64)>,
}

#[derive(Debug, Clone)]
struct ResponseRecord {
    id: [u8; 32],
    generation: u64,
    horizon: usize,
    maturity_ns: u64,
    book_version: u64,
    origin_log_odds: f64,
    predicted_change: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReferenceForecast {
    pub horizon_seconds: f64,
    pub expiry_ns: u64,
    pub delta_reference: f64,
    pub delta_log_odds: f64,
    pub probability_yes: f64,
    pub bid_yes: f64,
    pub bid_no: f64,
    pub uncertainty_per_contract: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DislocationSettlement {
    pub probability_yes: f64,
    pub uncertainty: f64,
    pub compression_error: f64,
    pub valid: bool,
    pub scenario_count: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DislocationOutput {
    pub header: OwnerHeader,
    pub regimes: [RegimeState; REGIME_COUNT],
    pub probabilities: [f64; REGIME_COUNT],
    pub mixture_x: f64,
    pub drift: f64,
    pub diffusion: f64,
    pub jump_amplitude: f64,
    pub families: Vec<FamilyState>,
    pub response: [f64; 4],
    pub catchup: [ReferenceForecast; 3],
    pub settlement: DislocationSettlement,
    pub pending_response_records: usize,
}

#[derive(Debug, Clone, Copy)]
struct ScenarioNode {
    regime: usize,
    log_level: f64,
    sum_units: f64,
    weight: f64,
}

#[derive(Debug, Clone)]
pub struct BtcReferenceCore {
    header: OwnerHeader,
    regimes: [RegimeState; REGIME_COUNT],
    probabilities: [f64; REGIME_COUNT],
    families: BTreeMap<String, FamilyState>,
    cursors: BTreeMap<String, SourceCursor>,
    identities: BTreeMap<(String, u64, u64, String), [u8; 32]>,
    slots: [SlotState; SLOT_COUNT],
    slot_identities: BTreeMap<String, [u8; 32]>,
    closing_valid: bool,
    initialized: bool,
    origin_x: f64,
    drift: f64,
    diffusion: f64,
    jump: f64,
    response: [f64; 4],
    response_mse: [f64; 4],
    pending: Vec<ResponseRecord>,
    consumed: BTreeSet<[u8; 32]>,
    geometry_version: u64,
    geometry_digest: Option<[u8; 32]>,
    book_version: u64,
    book_digest: Option<[u8; 32]>,
    last_observation_admission_ns: Option<u64>,
}

impl Default for BtcReferenceCore {
    fn default() -> Self {
        Self {
            header: OwnerHeader::default(),
            regimes: [RegimeState {
                mean: 0.0,
                covariance: 1e-8,
            }; REGIME_COUNT],
            probabilities: [1.0, 0.0, 0.0],
            families: BTreeMap::new(),
            cursors: BTreeMap::new(),
            identities: BTreeMap::new(),
            slots: [SlotState::default(); SLOT_COUNT],
            slot_identities: BTreeMap::new(),
            closing_valid: true,
            initialized: false,
            origin_x: 0.0,
            drift: 0.0,
            diffusion: 1e-8,
            jump: 0.0,
            response: [0.0; 4],
            response_mse: [1e-4; 4],
            pending: Vec::new(),
            consumed: BTreeSet::new(),
            geometry_version: 0,
            geometry_digest: None,
            book_version: 0,
            book_digest: None,
            last_observation_admission_ns: None,
        }
    }
}

impl BtcReferenceCore {
    pub fn advance(
        &mut self,
        primitives: &DislocationPrimitives,
    ) -> Result<DislocationOutput, CoreError> {
        let disposition = self.header.classify(primitives.cut)?;
        validate_primitives(primitives)?;
        if matches!(disposition, super::CutDisposition::ResetGeneration) {
            self.reset_generation();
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
        primitives: &DislocationPrimitives,
    ) -> Result<DislocationOutput, CoreError> {
        self.bind_geometry(&primitives.geometry)?;
        let new_book = primitives.book.version > self.book_version;
        self.bind_book(&primitives.book)?;
        self.apply_observations(primitives)?;
        self.apply_closing_events(primitives)?;
        if !self.initialized || !primitives.mandatory_reference_valid {
            return Err(CoreError::MissingMandatoryTruth);
        }
        let elapsed = self
            .header
            .last_cut_ns
            .map_or(0.0, |prior| seconds(primitives.cut.cut_ns - prior));
        self.advance_response(elapsed);
        self.mature_records(&primitives.book, primitives.cut)?;
        let catchup = self.reference_forecasts(primitives);
        let settlement = if self.closing_valid {
            self.settlement(primitives)?
        } else {
            DislocationSettlement {
                probability_yes: 0.5,
                uncertainty: 1.0,
                compression_error: 1.0,
                valid: false,
                scenario_count: 0,
            }
        };
        if new_book {
            self.emit_records(primitives, &catchup)?;
        }
        self.header
            .commit(primitives.cut, primitives.mandatory_private_valid);
        Ok(DislocationOutput {
            header: self.header,
            regimes: self.regimes,
            probabilities: self.probabilities,
            mixture_x: self.mixture_x(),
            drift: self.drift,
            diffusion: self.diffusion,
            jump_amplitude: self.jump,
            families: self.families.values().cloned().collect(),
            response: self.response,
            catchup,
            settlement,
            pending_response_records: self.pending.len(),
        })
    }

    fn bind_geometry(&mut self, geometry: &ContractGeometry) -> Result<(), CoreError> {
        validate_contract_geometry(geometry)?;
        let digest: [u8; 32] = Sha256::digest(format!("{geometry:?}")).into();
        if geometry.version < self.geometry_version
            || (geometry.version == self.geometry_version
                && self.geometry_version != 0
                && self.geometry_digest != Some(digest))
        {
            return Err(CoreError::ConflictingReplay);
        }
        if geometry.version > self.geometry_version
            && self
                .header
                .last_cut_ns
                .is_some_and(|prior| geometry.admission_ns <= prior)
        {
            return Err(CoreError::InvalidCut);
        }
        self.geometry_version = geometry.version;
        self.geometry_digest = Some(digest);
        Ok(())
    }

    fn bind_book(&mut self, book: &OddsBook) -> Result<(), CoreError> {
        let digest: [u8; 32] = Sha256::digest(format!("{book:?}")).into();
        if book.version < self.book_version
            || (book.version == self.book_version
                && self.book_version != 0
                && self.book_digest != Some(digest))
        {
            return Err(CoreError::ConflictingReplay);
        }
        if book.version > self.book_version
            && self
                .header
                .last_cut_ns
                .is_some_and(|prior| book.admission_ns <= prior)
        {
            return Err(CoreError::InvalidCut);
        }
        self.book_version = book.version;
        self.book_digest = Some(digest);
        Ok(())
    }

    fn apply_observations(&mut self, primitives: &DislocationPrimitives) -> Result<(), CoreError> {
        let mut observations = primitives.observations.clone();
        observations.sort_by(|left, right| {
            left.admission_ns
                .cmp(&right.admission_ns)
                .then_with(|| left.source_id.cmp(&right.source_id))
                .then_with(|| left.sequence.cmp(&right.sequence))
                .then_with(|| left.event_id.cmp(&right.event_id))
        });
        for observation in observations {
            let key = (
                observation.source_id.clone(),
                observation.connection_generation,
                observation.sequence,
                observation.event_id.clone(),
            );
            let digest: [u8; 32] = Sha256::digest(format!("{observation:?}")).into();
            if let Some(existing) = self.identities.get(&key) {
                if existing != &digest {
                    return Err(CoreError::ConflictingReplay);
                }
                continue;
            }
            if self
                .header
                .last_cut_ns
                .is_some_and(|last_cut| observation.admission_ns <= last_cut)
            {
                return Err(CoreError::InvalidCut);
            }
            if !self.cursors.contains_key(&observation.source_id)
                && self.cursors.len() >= MAX_SOURCES
            {
                return Err(CoreError::CapacityExceeded);
            }
            if self.identities.len() >= MAX_IDENTITIES {
                return Err(CoreError::CapacityExceeded);
            }
            let rebinding_contract_generation =
                !self.header.valid && self.header.last_cut_ns.is_some();
            let mut cursor =
                self.cursors
                    .get(&observation.source_id)
                    .cloned()
                    .unwrap_or(SourceCursor {
                        connection_generation: observation.connection_generation,
                        sequence: if rebinding_contract_generation {
                            observation.sequence.saturating_sub(1)
                        } else {
                            0
                        },
                        event_ns: 0,
                        // Contract renewal clears mathematical state without
                        // restarting a data-plane-validated source connection.
                        valid: observation.snapshot || rebinding_contract_generation,
                    });
            if observation.gap {
                cursor.valid = false;
                self.cursors.insert(observation.source_id.clone(), cursor);
                self.identities.insert(key, digest);
                continue;
            }
            if observation.connection_generation < cursor.connection_generation
                || observation.connection_generation
                    > cursor.connection_generation.saturating_add(1)
            {
                return Err(CoreError::InvalidGeneration);
            }
            if observation.connection_generation > cursor.connection_generation {
                if !observation.snapshot || observation.sequence != 1 {
                    return Err(CoreError::InvalidGeneration);
                }
                cursor.connection_generation = observation.connection_generation;
                cursor.sequence = 0;
                cursor.event_ns = 0;
                cursor.valid = true;
            }
            if !cursor.valid || observation.sequence != cursor.sequence.saturating_add(1) {
                return Err(CoreError::InvalidGeneration);
            }
            let log_price = observation.price.ln();
            if self.initialized {
                let dt = if cursor.event_ns == 0 {
                    0.0
                } else {
                    if observation.event_ns <= cursor.event_ns {
                        return Err(CoreError::InvalidCut);
                    }
                    seconds(observation.event_ns - cursor.event_ns)
                };
                self.update_with_observation(&observation, log_price, dt)?;
            } else {
                self.initialize_from_observation(&observation, log_price);
            }
            cursor.sequence = observation.sequence;
            cursor.event_ns = observation.event_ns;
            self.cursors.insert(observation.source_id.clone(), cursor);
            self.last_observation_admission_ns = Some(observation.admission_ns);
            self.identities.insert(key, digest);
        }
        Ok(())
    }

    fn initialize_from_observation(&mut self, observation: &ReferenceObservation, log_price: f64) {
        self.regimes.fill(RegimeState {
            mean: log_price,
            covariance: observation
                .observation_variance
                .max(observation.reconstruction_variance)
                .max(1e-10),
        });
        self.probabilities = [1.0, 0.0, 0.0];
        self.origin_x = log_price;
        self.drift = 0.0;
        self.diffusion = 1e-8;
        self.jump = 0.0;
        if !observation.official_anchor {
            self.families.insert(
                observation.family_id.clone(),
                FamilyState {
                    family_id: observation.family_id.clone(),
                    basis: 0.0,
                    basis_variance: observation.observation_variance.clamp(1e-12, 0.01),
                    innovation_variance: 1e-8,
                    observation_variance: observation.observation_variance,
                    last_log_price: log_price,
                },
            );
        }
        self.initialized = true;
    }

    fn update_with_observation(
        &mut self,
        observation: &ReferenceObservation,
        log_price: f64,
        dt: f64,
    ) -> Result<(), CoreError> {
        let previous_x = self.mixture_x();
        let (predicted, mixed_probabilities) = self.predict_regimes(dt)?;
        let (basis, basis_variance, innovation_variance) = if observation.official_anchor {
            (0.0, 0.0, 0.0)
        } else {
            let family = self.families.get(&observation.family_id);
            let rho = (-dt / 30.0).exp();
            (
                family.map_or(0.0, |state| rho * state.basis),
                family.map_or(1e-8, |state| {
                    (rho.powi(2) * state.basis_variance
                        + (1.0 - rho.powi(2)) * state.innovation_variance)
                        .clamp(1e-12, 0.01)
                }),
                family.map_or(1e-8, |state| state.innovation_variance),
            )
        };
        let official_variance = observation
            .reported_variance
            .max(observation.reconstruction_variance)
            .max(1e-10);
        let measurement_variance = if observation.official_anchor {
            official_variance
        } else {
            observation.observation_variance
        };
        let mut likelihoods = [0.0; REGIME_COUNT];
        let mut posterior = predicted;
        let mut residuals = [0.0; REGIME_COUNT];
        for regime in 0..REGIME_COUNT {
            let residual = log_price - predicted[regime].mean - basis;
            let innovation = predicted[regime].covariance + basis_variance + measurement_variance;
            if innovation <= 0.0 || !innovation.is_finite() {
                return Err(CoreError::InvalidCovariance);
            }
            let gain = predicted[regime].covariance / innovation;
            posterior[regime].mean = predicted[regime].mean + gain * residual;
            posterior[regime].covariance = (predicted[regime].covariance
                - gain * predicted[regime].covariance)
                .clamp(1e-12, 16.0);
            likelihoods[regime] = gaussian_likelihood(residual, innovation);
            residuals[regime] = residual;
        }
        let normalization = (0..REGIME_COUNT)
            .map(|index| mixed_probabilities[index] * likelihoods[index])
            .sum::<f64>();
        if normalization <= 0.0 || !normalization.is_finite() {
            return Err(CoreError::InvalidNumericDomain);
        }
        self.probabilities = std::array::from_fn(|index| {
            mixed_probabilities[index] * likelihoods[index] / normalization
        });
        self.regimes = posterior;
        let mixture_x = self.mixture_x();
        if observation.official_anchor {
            for family in self.families.values_mut() {
                let rho = (-dt / 30.0).exp();
                family.basis *= rho;
                family.basis_variance = (rho.powi(2) * family.basis_variance
                    + (1.0 - rho.powi(2)) * family.innovation_variance)
                    .clamp(1e-12, 0.01);
            }
        } else {
            if !self.families.contains_key(&observation.family_id)
                && self.families.len() >= FAMILY_CAP
            {
                return Err(CoreError::CapacityExceeded);
            }
            let regime_covariance = (0..REGIME_COUNT)
                .map(|index| self.probabilities[index] * self.regimes[index].covariance)
                .sum::<f64>();
            let innovation = basis_variance + measurement_variance + regime_covariance;
            let basis_residual = log_price - mixture_x - basis;
            let next_basis = basis + basis_variance / innovation * basis_residual;
            let next_variance =
                (basis_variance - basis_variance.powi(2) / innovation).clamp(1e-12, 0.01);
            let next_innovation =
                (0.98 * innovation_variance + 0.02 * basis_residual.powi(2)).clamp(1e-12, 0.01);
            self.families.insert(
                observation.family_id.clone(),
                FamilyState {
                    family_id: observation.family_id.clone(),
                    basis: next_basis,
                    basis_variance: next_variance,
                    innovation_variance: next_innovation,
                    observation_variance: measurement_variance,
                    last_log_price: log_price,
                },
            );
        }
        if dt > 0.0 {
            let previous_drift = self.drift;
            let increment = mixture_x - previous_x;
            self.drift = (0.98 * self.drift + 0.02 * increment / dt).clamp(-0.05, 0.05);
            self.diffusion = (0.98 * self.diffusion
                + 0.02 * (increment - previous_drift * dt).powi(2) / dt)
                .clamp(1e-12, 0.01);
            self.jump = (0.98 * self.jump
                + 0.02
                    * residuals
                        .iter()
                        .map(|value| value.abs())
                        .fold(0.0, f64::max))
            .clamp(0.0, 0.10);
        }
        Ok(())
    }

    fn predict_regimes(
        &self,
        dt: f64,
    ) -> Result<([RegimeState; REGIME_COUNT], [f64; REGIME_COUNT]), CoreError> {
        let mut predicted = [RegimeState {
            mean: 0.0,
            covariance: 0.0,
        }; REGIME_COUNT];
        let mut mixed_probabilities = [0.0; REGIME_COUNT];
        for target in 0..REGIME_COUNT {
            let probability = (0..REGIME_COUNT)
                .map(|source| self.probabilities[source] * TRANSITION[source][target])
                .sum::<f64>();
            if probability <= 0.0 {
                return Err(CoreError::InvalidNumericDomain);
            }
            mixed_probabilities[target] = probability;
            let weights: [f64; REGIME_COUNT] = std::array::from_fn(|source| {
                self.probabilities[source] * TRANSITION[source][target] / probability
            });
            let mixed_mean = (0..REGIME_COUNT)
                .map(|source| weights[source] * self.regimes[source].mean)
                .sum::<f64>();
            let mixed_covariance = (0..REGIME_COUNT)
                .map(|source| {
                    weights[source]
                        * (self.regimes[source].covariance
                            + (self.regimes[source].mean - mixed_mean).powi(2))
                })
                .sum::<f64>();
            let jump = match target {
                0 => 0.0,
                1 => self.jump,
                _ => -self.jump,
            };
            predicted[target] = RegimeState {
                mean: mixed_mean + self.drift * dt + jump,
                covariance: (mixed_covariance + self.diffusion * dt).clamp(1e-12, 16.0),
            };
        }
        Ok((predicted, mixed_probabilities))
    }

    fn apply_closing_events(
        &mut self,
        primitives: &DislocationPrimitives,
    ) -> Result<(), CoreError> {
        let mut events = primitives.closing_events.clone();
        events.sort_by(|left, right| {
            left.admission_ns
                .cmp(&right.admission_ns)
                .then_with(|| left.slot.cmp(&right.slot))
                .then_with(|| left.version.cmp(&right.version))
        });
        for event in events {
            let digest: [u8; 32] = Sha256::digest(format!("{event:?}")).into();
            if let Some(existing) = self.slot_identities.get(&event.event_id) {
                if existing != &digest {
                    return Err(CoreError::ConflictingReplay);
                }
                continue;
            }
            if self
                .header
                .last_cut_ns
                .is_some_and(|last_cut| event.admission_ns <= last_cut)
            {
                return Err(CoreError::InvalidCut);
            }
            if self.slot_identities.len() >= MAX_IDENTITIES {
                return Err(CoreError::CapacityExceeded);
            }
            if event.slot >= SLOT_COUNT
                || event.scheduled_ns != primitives.geometry.closing_schedule_ns[event.slot]
                || event.scheduled_ns > primitives.cut.cut_ns
            {
                return Err(CoreError::InvalidCut);
            }
            let slot = &mut self.slots[event.slot];
            match event.kind {
                SlotKind::Provisional => {
                    if slot.official.is_some() {
                        return Err(CoreError::ConflictingReplay);
                    }
                    if let Some((value, version)) = slot.provisional
                        && (event.version < version
                            || (event.version == version && event.value_units != value))
                    {
                        return Err(CoreError::ConflictingReplay);
                    }
                    slot.provisional = Some((event.value_units, event.version));
                }
                SlotKind::Official => {
                    if let Some((value, version)) = slot.official
                        && (event.version < version
                            || (event.version == version && event.value_units != value))
                    {
                        return Err(CoreError::ConflictingReplay);
                    }
                    slot.official = Some((event.value_units, event.version));
                }
            }
            self.slot_identities.insert(event.event_id, digest);
        }
        self.closing_valid = (0..SLOT_COUNT).all(|slot| {
            primitives.geometry.closing_schedule_ns[slot] > primitives.cut.cut_ns
                || self.slots[slot].official.is_some()
                || self.slots[slot].provisional.is_some()
        });
        Ok(())
    }

    fn advance_response(&mut self, elapsed: f64) {
        let mixture_x = self.mixture_x();
        let mut numerator = 0.0;
        let mut denominator = 0.0;
        for family in self.families.values() {
            let residual = family.last_log_price - family.basis - mixture_x;
            let regime_covariance = (0..REGIME_COUNT)
                .map(|index| self.probabilities[index] * self.regimes[index].covariance)
                .sum::<f64>();
            let weight = 1.0
                / (family.observation_variance + family.basis_variance + regime_covariance)
                    .max(1e-12);
            numerator += weight * residual;
            denominator += weight;
        }
        let source = if denominator == 0.0 {
            0.0
        } else {
            numerator / denominator
        };
        let driver = source + 0.25 * (mixture_x - self.origin_x);
        for (state, decay) in self.response.iter_mut().zip(RESPONSE_DECAYS) {
            let completion = 1.0 - (-decay * elapsed).exp();
            *state = (-decay * elapsed)
                .exp()
                .mul_add(*state, completion * driver);
        }
    }

    fn reference_forecasts(&self, primitives: &DislocationPrimitives) -> [ReferenceForecast; 3] {
        let current_book_log_odds = logit(f64::midpoint(
            primitives.book.yes_bid,
            primitives.book.yes_ask,
        ));
        let depth = (0.001 * primitives.book.quantity).min(0.05);
        std::array::from_fn(|index| {
            let horizon = REFERENCE_HORIZONS_SECONDS[index];
            let regime_increments = [0.0, self.jump, -self.jump];
            let delta_reference = (0..REGIME_COUNT)
                .map(|regime| {
                    self.probabilities[regime] * (self.drift * horizon + regime_increments[regime])
                })
                .sum::<f64>();
            let coefficients = [1.20, 0.80, 0.45, 0.20];
            let response = (0..4)
                .map(|basis| {
                    coefficients[basis]
                        * (1.0 - (-RESPONSE_DECAYS[basis] * horizon).exp())
                        * self.response[basis]
                })
                .sum::<f64>();
            let delta = 0.8 * delta_reference + response;
            let probability_yes = sigmoid(current_book_log_odds + delta);
            let mean_increment = delta_reference;
            let reference_variance = (0..REGIME_COUNT)
                .map(|regime| {
                    let increment = self.drift * horizon + regime_increments[regime];
                    self.probabilities[regime]
                        * (self.regimes[regime].covariance
                            + self.diffusion * horizon
                            + (increment - mean_increment).powi(2))
                })
                .sum::<f64>();
            let response_variance = (0..4)
                .map(|basis| {
                    (coefficients[basis] * (1.0 - (-RESPONSE_DECAYS[basis] * horizon).exp()))
                        .powi(2)
                        * self.response_mse[basis]
                })
                .sum::<f64>();
            let spread_yes = (primitives.book.yes_ask - primitives.book.yes_bid).max(0.001);
            let spread_no = (primitives.book.no_ask - primitives.book.no_bid).max(0.001);
            ReferenceForecast {
                horizon_seconds: horizon,
                expiry_ns: primitives.geometry.settlement_ns.min(
                    primitives
                        .cut
                        .cut_ns
                        .saturating_add(((horizon + 0.25) * 1e9) as u64),
                ),
                delta_reference,
                delta_log_odds: delta,
                probability_yes,
                bid_yes: (probability_yes - 0.35 * spread_yes - depth).clamp(0.001, 0.999),
                bid_no: (1.0 - probability_yes - 0.35 * spread_no - depth).clamp(0.001, 0.999),
                uncertainty_per_contract: (probability_yes
                    * (1.0 - probability_yes)
                    * (0.8_f64.powi(2) * reference_variance + response_variance).sqrt()
                    + 0.05 * spread_yes)
                    .clamp(0.0, 1.0),
            }
        })
    }

    fn settlement(
        &self,
        primitives: &DislocationPrimitives,
    ) -> Result<DislocationSettlement, CoreError> {
        let (threshold_twice, inclusive) = exact_boundary(&primitives.geometry)?;
        let mut locked = 0.0;
        let mut future = Vec::new();
        for slot in 0..SLOT_COUNT {
            if let Some((value, _)) = self.slots[slot].official.or(self.slots[slot].provisional) {
                locked += value as f64;
            } else {
                future.push(primitives.geometry.closing_schedule_ns[slot]);
            }
        }
        if future.is_empty() {
            let twice = (2.0 * locked).round() as i128;
            let yes = if inclusive {
                twice >= threshold_twice
            } else {
                twice > threshold_twice
            };
            return Ok(DislocationSettlement {
                probability_yes: if yes { 1.0 } else { 0.0 },
                uncertainty: 0.0,
                compression_error: 0.0,
                valid: true,
                scenario_count: 1,
            });
        }
        let mut nodes: Vec<ScenarioNode> = (0..REGIME_COUNT)
            .filter(|regime| self.probabilities[*regime] > 0.0)
            .map(|regime| ScenarioNode {
                regime,
                log_level: self.regimes[regime].mean,
                sum_units: locked,
                weight: self.probabilities[regime],
            })
            .collect();
        let mut previous_time = primitives.cut.cut_ns;
        let mut compression_error = 0.0;
        for schedule in future {
            let dt = seconds(schedule - previous_time);
            let mut expanded = Vec::with_capacity(nodes.len() * REGIME_COUNT * 5);
            for node in &nodes {
                for (next_regime, _) in TRANSITION.iter().enumerate() {
                    let jump = match next_regime {
                        0 => 0.0,
                        1 => self.jump,
                        _ => -self.jump,
                    };
                    for (gaussian, gaussian_weight) in gaussian_nodes() {
                        let log_level = node.log_level
                            + self.drift * dt
                            + jump
                            + (self.diffusion * dt).sqrt() * gaussian;
                        expanded.push(ScenarioNode {
                            regime: next_regime,
                            log_level,
                            sum_units: node.sum_units
                                + 10_f64.powi(i32::from(primitives.geometry.decimals))
                                    * log_level.exp(),
                            weight: node.weight
                                * TRANSITION[node.regime][next_regime]
                                * gaussian_weight,
                        });
                    }
                }
            }
            let (compressed, error) = compress(expanded, MAX_SCENARIOS, threshold_twice)?;
            nodes = compressed;
            compression_error += error;
            previous_time = schedule;
        }
        let probability_yes = nodes
            .iter()
            .filter(|node| {
                let twice = (2.0 * node.sum_units).round() as i128;
                if inclusive {
                    twice >= threshold_twice
                } else {
                    twice > threshold_twice
                }
            })
            .map(|node| node.weight)
            .sum::<f64>()
            .clamp(0.0, 1.0);
        let mixture_covariance = (0..REGIME_COUNT)
            .map(|regime| self.probabilities[regime] * self.regimes[regime].covariance)
            .sum::<f64>();
        Ok(DislocationSettlement {
            probability_yes,
            uncertainty: ((probability_yes * (1.0 - probability_yes)).sqrt()
                * mixture_covariance.sqrt()
                + compression_error)
                .clamp(0.0, 1.0),
            compression_error,
            valid: true,
            scenario_count: nodes.len(),
        })
    }

    fn mature_records(&mut self, book: &OddsBook, cut: CausalCut) -> Result<(), CoreError> {
        let due: Vec<usize> = self
            .pending
            .iter()
            .enumerate()
            .filter(|(_, record)| record.maturity_ns <= cut.cut_ns)
            .map(|(index, _)| index)
            .collect();
        if due.len() > MAX_MATURITIES_PER_CUT {
            return Err(CoreError::CapacityExceeded);
        }
        let current = logit(f64::midpoint(book.yes_bid, book.yes_ask));
        for index in due.into_iter().rev() {
            let record = self.pending.remove(index);
            if record.generation != cut.generation || book.version <= record.book_version {
                continue;
            }
            let error = current - record.origin_log_odds - record.predicted_change;
            for mse in &mut self.response_mse {
                *mse = (0.98 * *mse + 0.02 * error.powi(2)).clamp(1e-10, 16.0);
            }
            if !self.consumed.insert(record.id) {
                return Err(CoreError::ConflictingReplay);
            }
        }
        Ok(())
    }

    fn emit_records(
        &mut self,
        primitives: &DislocationPrimitives,
        forecasts: &[ReferenceForecast; 3],
    ) -> Result<(), CoreError> {
        let origin = logit(f64::midpoint(
            primitives.book.yes_bid,
            primitives.book.yes_ask,
        ));
        for (horizon, forecast) in forecasts.iter().enumerate() {
            if self
                .pending
                .iter()
                .filter(|record| record.horizon == horizon)
                .count()
                >= MAX_PENDING_PER_HORIZON
            {
                return Err(CoreError::CapacityExceeded);
            }
            let id: [u8; 32] = Sha256::digest(format!(
                "{}:{}:{}:{}:{:016x}:{:016x}",
                primitives.cut.generation,
                primitives.cut.cut_ns,
                horizon,
                primitives.book.version,
                origin.to_bits(),
                forecast.delta_log_odds.to_bits()
            ))
            .into();
            if self.consumed.contains(&id) || self.pending.iter().any(|record| record.id == id) {
                return Err(CoreError::ConflictingReplay);
            }
            self.pending.push(ResponseRecord {
                id,
                generation: primitives.cut.generation,
                horizon,
                maturity_ns: primitives
                    .cut
                    .cut_ns
                    .saturating_add((REFERENCE_HORIZONS_SECONDS[horizon] * 1e9) as u64),
                book_version: primitives.book.version,
                origin_log_odds: origin,
                predicted_change: forecast.delta_log_odds,
            });
        }
        Ok(())
    }

    fn mixture_x(&self) -> f64 {
        (0..REGIME_COUNT)
            .map(|index| self.probabilities[index] * self.regimes[index].mean)
            .sum()
    }

    fn reset_generation(&mut self) {
        *self = Self::default();
    }
}

fn gaussian_likelihood(residual: f64, variance: f64) -> f64 {
    (-0.5 * residual.powi(2) / variance).exp() / (std::f64::consts::TAU * variance).sqrt()
}

fn gaussian_nodes() -> [(f64, f64); 5] {
    let scale = 0.8_f64.sqrt();
    [
        (-2.0 / scale, 0.05),
        (-1.0 / scale, 0.20),
        (0.0, 0.50),
        (1.0 / scale, 0.20),
        (2.0 / scale, 0.05),
    ]
}

fn compress(
    mut nodes: Vec<ScenarioNode>,
    cap: usize,
    threshold_twice: i128,
) -> Result<(Vec<ScenarioNode>, f64), CoreError> {
    if nodes.is_empty() || cap == 0 || cap > MAX_SCENARIOS {
        return Err(CoreError::CapacityExceeded);
    }
    let total = nodes.iter().map(|node| node.weight).sum::<f64>();
    if !total.is_finite() || (total - 1.0).abs() > 1e-10 {
        return Err(CoreError::InvalidNumericDomain);
    }
    nodes.sort_by(|left, right| {
        left.sum_units
            .total_cmp(&right.sum_units)
            .then_with(|| left.log_level.total_cmp(&right.log_level))
            .then_with(|| left.regime.cmp(&right.regime))
    });
    if nodes.len() <= cap {
        return Ok((nodes, 0.0));
    }
    let chunk = nodes.len().div_ceil(cap);
    let mut output = Vec::with_capacity(cap);
    let denominator = (threshold_twice as f64 / 2.0).abs().max(1.0);
    let mut error_scale = 0.0_f64;
    let mut error_sum_squares = 0.0_f64;
    for group in nodes.chunks(chunk) {
        let weight = group.iter().map(|node| node.weight).sum::<f64>();
        let log_level = group
            .iter()
            .map(|node| node.weight * node.log_level)
            .sum::<f64>()
            / weight;
        let sum_units = group
            .iter()
            .map(|node| node.weight * node.sum_units)
            .sum::<f64>()
            / weight;
        for node in group {
            let normalized = node.weight.sqrt() * (node.sum_units - sum_units).abs() / denominator;
            if !normalized.is_finite() {
                return Err(CoreError::InvalidNumericDomain);
            }
            if normalized > 0.0 {
                if error_scale < normalized {
                    error_sum_squares =
                        1.0 + error_sum_squares * (error_scale / normalized).powi(2);
                    error_scale = normalized;
                } else {
                    error_sum_squares += (normalized / error_scale).powi(2);
                }
            }
        }
        let mut regime_mass = [0.0; REGIME_COUNT];
        for node in group {
            regime_mass[node.regime] += node.weight;
        }
        let regime = regime_mass
            .iter()
            .enumerate()
            .max_by(|left, right| left.1.total_cmp(right.1).then_with(|| right.0.cmp(&left.0)))
            .map_or(0, |(index, _)| index);
        output.push(ScenarioNode {
            regime,
            log_level,
            sum_units,
            weight,
        });
    }
    let total_output = output.iter().map(|node| node.weight).sum::<f64>();
    if let Some(last) = output.last_mut() {
        last.weight += 1.0 - total_output;
    }
    Ok((output, error_scale * error_sum_squares.sqrt()))
}

fn validate_primitives(primitives: &DislocationPrimitives) -> Result<(), CoreError> {
    primitives.cut.validate()?;
    primitives.cut.admits(primitives.geometry.admission_ns)?;
    primitives.cut.admits(primitives.book.admission_ns)?;
    if primitives.observations.len() > MAX_OBSERVATIONS_PER_CUT
        || primitives.closing_events.len() > MAX_IDENTITIES
        || primitives.geometry.version == 0
        || primitives.book.version == 0
    {
        return Err(CoreError::CapacityExceeded);
    }
    if !primitives.mandatory_reference_valid {
        return Err(CoreError::MissingMandatoryTruth);
    }
    for observation in &primitives.observations {
        primitives.cut.admits(observation.admission_ns)?;
        finite(&[
            observation.price,
            observation.observation_variance,
            observation.reported_variance,
            observation.reconstruction_variance,
        ])?;
        if observation.source_id.is_empty()
            || observation.family_id.is_empty()
            || observation.event_id.is_empty()
            || observation.payload_id.is_empty()
            || observation.price <= 0.0
            || observation.observation_variance < 0.0
            || observation.reported_variance < 0.0
            || observation.reconstruction_variance < 0.0
            || observation.event_ns > observation.receive_ns
            || observation.receive_ns > observation.admission_ns
        {
            return Err(CoreError::InvalidNumericDomain);
        }
    }
    for event in &primitives.closing_events {
        primitives.cut.admits(event.admission_ns)?;
        if event.slot >= SLOT_COUNT || event.value_units <= 0 || event.version == 0 {
            return Err(CoreError::InvalidNumericDomain);
        }
    }
    if primitives.geometry.equality_rule == EqualityRule::NoOnEqual
        && primitives.geometry.published_strike_units == i64::MAX
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    Ok(())
}
