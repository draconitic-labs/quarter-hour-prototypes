use std::collections::{BTreeMap, BTreeSet, VecDeque};

use sha2::{Digest, Sha256};

use super::{CausalCut, CoreError, OwnerHeader, RESPONSE_DECAYS, finite, logit, seconds, sigmoid};

const SLOT_COUNT: usize = 60;
const MAX_REFERENCE_EVENTS: usize = 64;
const MAX_REFERENCE_SOURCES: usize = 64;
const MAX_REFERENCE_IDENTITIES: usize = 4_096;
const MAX_SLOT_IDENTITIES: usize = 120;
const MAX_SCENARIOS: usize = 512;
const MAX_PENDING_PER_HORIZON: usize = 512;
const MAX_CONSUMED_RECORDS: usize = 1_024;
const MAX_MATURITIES_PER_CUT: usize = 8;
pub const CATCHUP_HORIZONS_SECONDS: [f64; 2] = [0.25, 2.0];
const RESPONSE_RHO: [f64; 2] = [0.35, 0.70];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotKind {
    Provisional,
    Official,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundRule {
    TiesToEven,
    HalfUp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EqualityRule {
    YesOnEqual,
    NoOnEqual,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReferenceEvent {
    pub source_id: String,
    pub connection_generation: u64,
    pub sequence: u64,
    pub event_id: String,
    pub payload_id: String,
    pub source_event_ns: u64,
    pub publication_ns: Option<u64>,
    pub receive_ns: u64,
    pub retrieval_ns: u64,
    pub admission_ns: u64,
    pub price: f64,
    pub official_anchor: bool,
    pub snapshot: bool,
    pub gap: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClosingSampleEvent {
    pub event_id: String,
    pub slot: usize,
    pub scheduled_ns: u64,
    pub kind: SlotKind,
    pub value_units: i64,
    pub version: u64,
    pub admission_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractGeometry {
    pub version: u64,
    pub rule_digest: [u8; 32],
    pub opening_official_units: [i64; SLOT_COUNT],
    pub published_strike_units: i64,
    pub decimals: u8,
    pub round_rule: RoundRule,
    pub equality_rule: EqualityRule,
    pub closing_schedule_ns: [u64; SLOT_COUNT],
    pub settlement_ns: u64,
    pub admission_ns: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OddsBook {
    pub version: u64,
    pub yes_bid: f64,
    pub yes_ask: f64,
    pub no_bid: f64,
    pub no_ask: f64,
    pub quantity: f64,
    pub admission_ns: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OddsPrimitives {
    pub cut: CausalCut,
    pub reference_events: Vec<ReferenceEvent>,
    pub closing_events: Vec<ClosingSampleEvent>,
    pub geometry: ContractGeometry,
    pub book: OddsBook,
    pub mandatory_private_valid: bool,
    pub private_overflow: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReferenceState {
    pub x: f64,
    pub covariance: f64,
    pub origin: f64,
    pub drift: f64,
    pub diffusion: f64,
    pub jump_probability: f64,
    pub jump_minus: f64,
    pub jump_plus: f64,
    pub initialized: bool,
}

impl Default for ReferenceState {
    fn default() -> Self {
        Self {
            x: 0.0,
            covariance: 1e-8,
            origin: 0.0,
            drift: 0.0,
            diffusion: 1e-8,
            jump_probability: 0.0,
            jump_minus: 0.0,
            jump_plus: 0.0,
            initialized: false,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct SlotState {
    provisional: Option<(i64, u64)>,
    official: Option<(i64, u64)>,
}

#[derive(Debug, Clone)]
struct SourceCursor {
    connection_generation: u64,
    sequence: u64,
    source_event_ns: u64,
    valid: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct ResponseErrorState {
    bias: f64,
    variance: f64,
}

impl Default for ResponseErrorState {
    fn default() -> Self {
        Self {
            bias: 0.0,
            variance: 0.0025,
        }
    }
}

#[derive(Debug, Clone)]
struct ResponseRecord {
    id: [u8; 32],
    generation: u64,
    horizon: usize,
    birth_ns: u64,
    maturity_ns: u64,
    book_version: u64,
    origin_book_log_odds: f64,
    predicted_change: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct ScenarioNode {
    log_level: f64,
    running_sum_units: f64,
    weight: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SettlementProbability {
    pub probability_yes: f64,
    pub uncertainty: f64,
    pub compression_error: f64,
    pub valid: bool,
    pub scenario_count: usize,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CatchupForecast {
    pub horizon_seconds: f64,
    pub expiry_ns: u64,
    pub delta_log_odds: f64,
    pub probability_yes: f64,
    pub bid_yes: f64,
    pub bid_no: f64,
    pub uncertainty_per_contract: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OddsOutput {
    pub header: OwnerHeader,
    pub reference: ReferenceState,
    pub response: [f64; 4],
    pub catchup: [CatchupForecast; 2],
    pub settlement: SettlementProbability,
    pub locked_slots: usize,
    pub pending_response_records: usize,
}

#[derive(Debug, Clone)]
pub struct BtcOddsCore {
    header: OwnerHeader,
    reference: ReferenceState,
    source_cursors: BTreeMap<String, SourceCursor>,
    reference_replay: BTreeMap<(String, u64, u64, String), [u8; 32]>,
    slots: [SlotState; SLOT_COUNT],
    slot_replay: BTreeMap<String, [u8; 32]>,
    closing_valid: bool,
    geometry_version: u64,
    geometry_digest: Option<[u8; 32]>,
    book_version: u64,
    book_digest: Option<[u8; 32]>,
    response: [f64; 4],
    response_errors: [ResponseErrorState; 2],
    pending: Vec<ResponseRecord>,
    consumed: BTreeSet<[u8; 32]>,
    consumed_order: VecDeque<[u8; 32]>,
    scenario_bank: Vec<ScenarioNode>,
    last_reference_admission_ns: Option<u64>,
}

impl Default for BtcOddsCore {
    fn default() -> Self {
        Self {
            header: OwnerHeader::default(),
            reference: ReferenceState::default(),
            source_cursors: BTreeMap::new(),
            reference_replay: BTreeMap::new(),
            slots: [SlotState::default(); SLOT_COUNT],
            slot_replay: BTreeMap::new(),
            closing_valid: true,
            geometry_version: 0,
            geometry_digest: None,
            book_version: 0,
            book_digest: None,
            response: [0.0; 4],
            response_errors: [ResponseErrorState::default(); 2],
            pending: Vec::new(),
            consumed: BTreeSet::new(),
            consumed_order: VecDeque::new(),
            scenario_bank: Vec::new(),
            last_reference_admission_ns: None,
        }
    }
}

impl BtcOddsCore {
    pub fn advance(&mut self, primitives: &OddsPrimitives) -> Result<OddsOutput, CoreError> {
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

    fn advance_valid(&mut self, primitives: &OddsPrimitives) -> Result<OddsOutput, CoreError> {
        self.bind_geometry(&primitives.geometry)?;
        let new_book = primitives.book.version > self.book_version;
        self.bind_book(&primitives.book)?;
        let latent_increment = self.apply_reference_events(primitives)?;
        self.apply_closing_events(primitives)?;
        let elapsed = self
            .header
            .last_cut_ns
            .map_or(0.0, |prior| seconds(primitives.cut.cut_ns - prior));
        self.advance_response(elapsed, latent_increment);
        self.mature_response_records(&primitives.book, primitives.cut)?;
        let catchup = self.catchup_forecasts(primitives)?;
        let settlement = if self.closing_valid {
            self.settlement_probability(primitives)?
        } else {
            SettlementProbability {
                probability_yes: 0.5,
                uncertainty: 0.25,
                compression_error: 0.25,
                valid: false,
                scenario_count: 0,
            }
        };
        if new_book {
            self.emit_response_records(primitives, &catchup)?;
        }
        self.header.commit(
            primitives.cut,
            primitives.mandatory_private_valid && !primitives.private_overflow,
        );
        Ok(OddsOutput {
            header: self.header,
            reference: self.reference,
            response: self.response,
            catchup,
            settlement,
            locked_slots: self
                .slots
                .iter()
                .filter(|slot| slot.official.is_some() || slot.provisional.is_some())
                .count(),
            pending_response_records: self.pending.len(),
        })
    }

    fn bind_geometry(&mut self, geometry: &ContractGeometry) -> Result<(), CoreError> {
        validate_contract_geometry(geometry)?;
        let digest = geometry_digest(geometry);
        if geometry.version < self.geometry_version {
            return Err(CoreError::InvalidGeneration);
        }
        if geometry.version == self.geometry_version && self.geometry_version != 0 {
            if self.geometry_digest != Some(digest) {
                return Err(CoreError::ConflictingReplay);
            }
            return Ok(());
        }
        if self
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
        let digest = book_digest(book);
        if book.version < self.book_version {
            return Err(CoreError::InvalidGeneration);
        }
        if book.version == self.book_version && self.book_version != 0 {
            if self.book_digest != Some(digest) {
                return Err(CoreError::ConflictingReplay);
            }
            return Ok(());
        }
        if self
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

    fn apply_reference_events(
        &mut self,
        primitives: &OddsPrimitives,
    ) -> Result<Option<(f64, f64)>, CoreError> {
        let mut events = primitives.reference_events.clone();
        events.sort_by(|left, right| {
            left.admission_ns
                .cmp(&right.admission_ns)
                .then_with(|| left.source_id.cmp(&right.source_id))
                .then_with(|| left.sequence.cmp(&right.sequence))
                .then_with(|| left.event_id.cmp(&right.event_id))
        });
        let mut last_increment = None;
        for event in events {
            let key = (
                event.source_id.clone(),
                event.connection_generation,
                event.sequence,
                event.event_id.clone(),
            );
            let digest = reference_digest(&event);
            if let Some(existing) = self.reference_replay.get(&key) {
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
            if self.reference_replay.len() >= MAX_REFERENCE_IDENTITIES
                || (!self.source_cursors.contains_key(&event.source_id)
                    && self.source_cursors.len() >= MAX_REFERENCE_SOURCES)
            {
                return Err(CoreError::CapacityExceeded);
            }
            let rebinding_contract_generation =
                !self.header.valid && self.header.last_cut_ns.is_some();
            let cursor = self
                .source_cursors
                .entry(event.source_id.clone())
                .or_insert(SourceCursor {
                    connection_generation: event.connection_generation,
                    sequence: if rebinding_contract_generation {
                        event.sequence.saturating_sub(1)
                    } else {
                        0
                    },
                    source_event_ns: 0,
                    // A contract reset does not imply a transport reconnect.
                    // The data plane has already validated this current cursor.
                    valid: event.snapshot || rebinding_contract_generation,
                });
            if event.gap {
                cursor.valid = false;
                self.reference_replay.insert(key, digest);
                continue;
            }
            if event.connection_generation < cursor.connection_generation
                || event.connection_generation > cursor.connection_generation.saturating_add(1)
            {
                return Err(CoreError::InvalidGeneration);
            }
            if event.connection_generation > cursor.connection_generation {
                if !event.snapshot || event.sequence != 1 {
                    return Err(CoreError::InvalidGeneration);
                }
                cursor.connection_generation = event.connection_generation;
                cursor.sequence = 0;
                cursor.source_event_ns = 0;
                cursor.valid = true;
            }
            if !cursor.valid || event.sequence != cursor.sequence.saturating_add(1) {
                return Err(CoreError::InvalidGeneration);
            }
            let log_price = event.price.ln();
            if self.reference.initialized {
                let dt = if cursor.source_event_ns == 0 {
                    0.0
                } else {
                    if event.source_event_ns <= cursor.source_event_ns {
                        return Err(CoreError::InvalidCut);
                    }
                    seconds(event.source_event_ns - cursor.source_event_ns)
                };
                let previous_x = self.reference.x;
                let previous_drift = self.reference.drift;
                let predicted_x = previous_x + previous_drift * dt;
                let predicted_covariance =
                    (self.reference.covariance + self.reference.diffusion * dt).clamp(1e-12, 1.0);
                let measurement_variance = if event.official_anchor { 1e-10 } else { 2.5e-7 };
                let gain = if event.official_anchor {
                    1.0
                } else {
                    predicted_covariance / (predicted_covariance + measurement_variance)
                };
                let residual = log_price - predicted_x;
                let next_x = predicted_x + gain * residual;
                let next_covariance = ((1.0 - gain) * predicted_covariance).clamp(1e-12, 1.0);
                let increment = next_x - previous_x;
                let unexpected = increment - previous_drift * dt;
                self.reference.x = next_x;
                self.reference.covariance = next_covariance;
                if dt > 0.0 {
                    let threshold = 4.0 * (self.reference.diffusion * dt).sqrt();
                    let jump_indicator = if unexpected.abs() > threshold {
                        1.0
                    } else {
                        0.0
                    };
                    self.reference.drift =
                        (0.98 * previous_drift + 0.02 * increment / dt).clamp(-0.05, 0.05);
                    self.reference.diffusion = (0.98 * self.reference.diffusion
                        + 0.02 * unexpected.powi(2) / dt)
                        .clamp(1e-12, 1.0);
                    self.reference.jump_probability = (0.995 * self.reference.jump_probability
                        + 0.005 * jump_indicator)
                        .clamp(0.0, 0.25);
                    let jump = (0.98 * self.reference.jump_plus + 0.02 * unexpected.abs())
                        .clamp(0.0, 0.20);
                    self.reference.jump_plus = jump;
                    self.reference.jump_minus = jump;
                }
                last_increment = Some((increment, dt));
            } else {
                self.reference = ReferenceState {
                    x: log_price,
                    covariance: 1e-8,
                    origin: log_price,
                    drift: 0.0,
                    diffusion: 1e-8,
                    jump_probability: 0.0,
                    jump_minus: 0.0,
                    jump_plus: 0.0,
                    initialized: true,
                };
                last_increment = Some((0.0, 0.0));
            }
            cursor.sequence = event.sequence;
            cursor.source_event_ns = event.source_event_ns;
            self.last_reference_admission_ns = Some(event.admission_ns);
            self.reference_replay.insert(key, digest);
        }
        Ok(last_increment)
    }

    fn apply_closing_events(&mut self, primitives: &OddsPrimitives) -> Result<(), CoreError> {
        let mut events = primitives.closing_events.clone();
        events.sort_by(|left, right| {
            left.admission_ns
                .cmp(&right.admission_ns)
                .then_with(|| left.slot.cmp(&right.slot))
                .then_with(|| left.version.cmp(&right.version))
                .then_with(|| left.event_id.cmp(&right.event_id))
        });
        for event in events {
            let digest = slot_digest(&event);
            if let Some(existing) = self.slot_replay.get(&event.event_id) {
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
            if self.slot_replay.len() >= MAX_SLOT_IDENTITIES {
                return Err(CoreError::CapacityExceeded);
            }
            if event.scheduled_ns != primitives.geometry.closing_schedule_ns[event.slot]
                || event.scheduled_ns > primitives.cut.cut_ns
                || event.admission_ns > primitives.cut.cut_ns
            {
                return Err(CoreError::InvalidCut);
            }
            let slot = &mut self.slots[event.slot];
            match event.kind {
                SlotKind::Provisional => {
                    if slot.official.is_some() {
                        return Err(CoreError::ConflictingReplay);
                    }
                    if let Some((value, version)) = slot.provisional {
                        if event.version < version
                            || (event.version == version && event.value_units != value)
                        {
                            return Err(CoreError::ConflictingReplay);
                        }
                    }
                    slot.provisional = Some((event.value_units, event.version));
                }
                SlotKind::Official => {
                    if let Some((value, version)) = slot.official {
                        if event.version < version
                            || (event.version == version && event.value_units != value)
                        {
                            return Err(CoreError::ConflictingReplay);
                        }
                    }
                    slot.official = Some((event.value_units, event.version));
                }
            }
            self.slot_replay.insert(event.event_id, digest);
        }
        self.closing_valid = (0..SLOT_COUNT).all(|slot| {
            primitives.geometry.closing_schedule_ns[slot] > primitives.cut.cut_ns
                || self.slots[slot].official.is_some()
                || self.slots[slot].provisional.is_some()
        });
        Ok(())
    }

    fn advance_response(&mut self, elapsed: f64, increment: Option<(f64, f64)>) {
        let innovation = increment.map_or(0.0, |(value, _)| value);
        let response_elapsed = increment.map_or(elapsed, |(_, value)| value);
        for (state, decay) in self.response.iter_mut().zip(RESPONSE_DECAYS) {
            *state = (-decay * response_elapsed)
                .exp()
                .mul_add(*state, innovation);
        }
    }

    fn catchup_forecasts(
        &self,
        primitives: &OddsPrimitives,
    ) -> Result<[CatchupForecast; 2], CoreError> {
        if !self.reference.initialized {
            return Err(CoreError::MissingMandatoryTruth);
        }
        let reference_coordinate = (80.0 * (self.reference.x - self.reference.origin)
            + 20.0 * self.reference.drift
            + 40.0
                * self.reference.jump_probability
                * (self.reference.jump_plus - self.reference.jump_minus))
            .clamp(-8.0, 8.0);
        let book_mid = f64::midpoint(primitives.book.yes_bid, primitives.book.yes_ask);
        let book_log_odds = logit(book_mid);
        let depth = (0.001 * primitives.book.quantity).min(0.05);
        Ok(std::array::from_fn(|index| {
            let horizon = CATCHUP_HORIZONS_SECONDS[index];
            let kernel = self
                .response
                .iter()
                .zip(RESPONSE_DECAYS)
                .map(|(state, decay)| 0.25 * (1.0 - (-decay * horizon).exp()) * state)
                .sum::<f64>();
            let delta = RESPONSE_RHO[index] * (reference_coordinate - book_log_odds)
                + kernel
                + self.response_errors[index].bias;
            let probability_yes = sigmoid(book_log_odds + delta);
            let variance = (80.0 * RESPONSE_RHO[index]).powi(2)
                * (self.reference.covariance
                    + self.reference.diffusion * horizon
                    + self.reference.jump_probability
                        * (self.reference.jump_minus.powi(2) + self.reference.jump_plus.powi(2))
                        / 2.0)
                + self.response_errors[index].variance;
            CatchupForecast {
                horizon_seconds: horizon,
                expiry_ns: primitives.cut.cut_ns.saturating_add((horizon * 1e9) as u64),
                delta_log_odds: delta,
                probability_yes,
                bid_yes: (probability_yes
                    - 0.35 * (primitives.book.yes_ask - primitives.book.yes_bid).max(0.001)
                    - depth)
                    .clamp(0.001, 0.999),
                bid_no: (1.0
                    - probability_yes
                    - 0.35 * (primitives.book.no_ask - primitives.book.no_bid).max(0.001)
                    - depth)
                    .clamp(0.001, 0.999),
                uncertainty_per_contract: (probability_yes
                    * (1.0 - probability_yes)
                    * variance.max(0.0).sqrt())
                .clamp(0.001, 0.25),
            }
        }))
    }

    fn settlement_probability(
        &mut self,
        primitives: &OddsPrimitives,
    ) -> Result<SettlementProbability, CoreError> {
        let (threshold_twice, inclusive) = exact_boundary(&primitives.geometry)?;
        let mut locked_sum_units = 0_i128;
        let mut provisional_variance = 0.0;
        let mut future = Vec::new();
        for slot in 0..SLOT_COUNT {
            if let Some((value, _)) = self.slots[slot].official {
                locked_sum_units += i128::from(value);
            } else if let Some((value, _)) = self.slots[slot].provisional {
                locked_sum_units += i128::from(value);
                provisional_variance += (value as f64).powi(2) * self.reference.covariance.exp_m1();
            } else {
                future.push(primitives.geometry.closing_schedule_ns[slot]);
            }
        }
        if future.is_empty() {
            let wins = wins_exact(locked_sum_units, threshold_twice, inclusive);
            self.scenario_bank.clear();
            return Ok(SettlementProbability {
                probability_yes: if wins { 1.0 } else { 0.0 },
                uncertainty: 0.0,
                compression_error: 0.0,
                valid: true,
                scenario_count: 1,
            });
        }
        if self.reference.jump_probability == 0.0 {
            let (mean, variance) = analytic_sum_moments(
                self.reference,
                &future,
                primitives.cut.cut_ns,
                locked_sum_units as f64,
                provisional_variance,
                unit_scale(primitives.geometry.decimals),
            )?;
            let threshold = threshold_twice as f64 / 2.0;
            let probability_yes = if variance <= 1e-18 {
                if if inclusive {
                    mean >= threshold
                } else {
                    mean > threshold
                } {
                    1.0
                } else {
                    0.0
                }
            } else {
                1.0 - normal_cdf((threshold - mean) / variance.sqrt())
            };
            let relative_sigma = variance.sqrt() / mean.abs().max(SLOT_COUNT as f64);
            return Ok(SettlementProbability {
                probability_yes,
                uncertainty: (normal_pdf((threshold - mean) / variance.sqrt().max(1e-12))
                    * relative_sigma)
                    .clamp(0.001, 0.25),
                compression_error: 0.0,
                valid: true,
                scenario_count: 0,
            });
        }
        let mut nodes = if provisional_variance > 0.0 {
            gaussian_nodes()
                .iter()
                .map(|(z, weight)| ScenarioNode {
                    log_level: self.reference.x,
                    running_sum_units: locked_sum_units as f64 + z * provisional_variance.sqrt(),
                    weight: *weight,
                })
                .collect()
        } else {
            vec![ScenarioNode {
                log_level: self.reference.x,
                running_sum_units: locked_sum_units as f64,
                weight: 1.0,
            }]
        };
        let mut compression_error = 0.0;
        let mut prior_time = primitives.cut.cut_ns;
        let mut terminal_probability = 0.0;
        for (step, schedule) in future.iter().enumerate() {
            let dt = seconds(*schedule - prior_time);
            let scale = if step == 0 {
                (self.reference.covariance + self.reference.diffusion * dt).sqrt()
            } else {
                (self.reference.diffusion * dt).sqrt()
            };
            let mut expanded = Vec::with_capacity(nodes.len() * 15);
            for node in &nodes {
                for (z, gaussian_weight) in gaussian_nodes() {
                    for (jump, jump_weight) in jump_nodes(self.reference) {
                        let log_level =
                            node.log_level + self.reference.drift * dt + scale * z + jump;
                        expanded.push(ScenarioNode {
                            log_level,
                            running_sum_units: node.running_sum_units
                                + unit_scale(primitives.geometry.decimals) * log_level.exp(),
                            weight: node.weight * gaussian_weight * jump_weight,
                        });
                    }
                }
            }
            recombine_equal(&mut expanded);
            if step + 1 == future.len() {
                terminal_probability = expanded
                    .iter()
                    .filter(|node| {
                        let twice = (2.0 * node.running_sum_units).round() as i128;
                        if inclusive {
                            twice >= threshold_twice
                        } else {
                            twice > threshold_twice
                        }
                    })
                    .map(|node| node.weight)
                    .sum();
            }
            let cap = if step + 1 == future.len() {
                MAX_SCENARIOS
            } else if step + 2 == future.len() {
                128
            } else {
                20
            };
            let (compressed, error) = compress_scenarios(expanded, cap, threshold_twice)?;
            nodes = compressed;
            compression_error = (compression_error + error).clamp(0.0, 0.25);
            prior_time = *schedule;
        }
        self.scenario_bank.clone_from(&nodes);
        let terminal_probability = terminal_probability.clamp(0.0, 1.0);
        Ok(SettlementProbability {
            probability_yes: terminal_probability,
            uncertainty: (terminal_probability * (1.0 - terminal_probability))
                .sqrt()
                .mul_add(0.01, compression_error)
                .clamp(0.001, 0.25),
            compression_error,
            valid: true,
            scenario_count: nodes.len(),
        })
    }

    fn mature_response_records(
        &mut self,
        book: &OddsBook,
        cut: CausalCut,
    ) -> Result<(), CoreError> {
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
            let expected_maturity = record
                .birth_ns
                .saturating_add((CATCHUP_HORIZONS_SECONDS[record.horizon] * 1e9) as u64);
            if record.maturity_ns != expected_maturity {
                return Err(CoreError::ConflictingReplay);
            }
            if record.generation != cut.generation || book.version <= record.book_version {
                continue;
            }
            let observed = current - record.origin_book_log_odds;
            let error = observed - record.predicted_change;
            let state = &mut self.response_errors[record.horizon];
            let previous_bias = state.bias;
            state.bias = 0.98 * state.bias + 0.02 * error;
            state.variance =
                (0.98 * state.variance + 0.02 * (error - previous_bias).powi(2)).max(1e-10);
            if self.consumed.contains(&record.id) {
                return Err(CoreError::ConflictingReplay);
            }
            while self.consumed.len() >= MAX_CONSUMED_RECORDS {
                let oldest = self
                    .consumed_order
                    .pop_front()
                    .ok_or(CoreError::CapacityExceeded)?;
                self.consumed.remove(&oldest);
            }
            self.consumed.insert(record.id);
            self.consumed_order.push_back(record.id);
        }
        Ok(())
    }

    fn emit_response_records(
        &mut self,
        primitives: &OddsPrimitives,
        forecasts: &[CatchupForecast; 2],
    ) -> Result<(), CoreError> {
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
            let origin = logit(f64::midpoint(
                primitives.book.yes_bid,
                primitives.book.yes_ask,
            ));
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
                birth_ns: primitives.cut.cut_ns,
                maturity_ns: primitives
                    .cut
                    .cut_ns
                    .saturating_add((CATCHUP_HORIZONS_SECONDS[horizon] * 1e9) as u64),
                book_version: primitives.book.version,
                origin_book_log_odds: origin,
                predicted_change: forecast.delta_log_odds,
            });
        }
        Ok(())
    }

    fn reset_generation(&mut self) {
        *self = Self::default();
    }
}

pub fn exact_boundary(geometry: &ContractGeometry) -> Result<(i128, bool), CoreError> {
    validate_contract_geometry(geometry)?;
    let winning = match geometry.equality_rule {
        EqualityRule::YesOnEqual => geometry.published_strike_units,
        EqualityRule::NoOnEqual => geometry.published_strike_units.saturating_add(1),
    };
    let threshold_twice =
        i128::from(2_i64.saturating_mul(winning).saturating_sub(1)) * SLOT_COUNT as i128;
    let inclusive = match geometry.round_rule {
        RoundRule::HalfUp => true,
        RoundRule::TiesToEven => winning % 2 == 0,
    };
    Ok((threshold_twice, inclusive))
}

pub(crate) fn validate_contract_geometry(geometry: &ContractGeometry) -> Result<(), CoreError> {
    if geometry.version == 0
        || geometry.decimals > 9
        || geometry.settlement_ns == 0
        || geometry.rule_digest == [0; 32]
        || geometry
            .opening_official_units
            .iter()
            .any(|value| *value <= 0)
        || geometry
            .closing_schedule_ns
            .windows(2)
            .any(|window| window[0] >= window[1])
        || geometry
            .closing_schedule_ns
            .last()
            .is_none_or(|last| *last > geometry.settlement_ns)
        || (geometry.equality_rule == EqualityRule::NoOnEqual
            && geometry.published_strike_units == i64::MAX)
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    let opening_sum: i128 = geometry
        .opening_official_units
        .iter()
        .map(|value| i128::from(*value))
        .sum();
    if round_average(opening_sum, SLOT_COUNT as i128, geometry.round_rule)
        != i128::from(geometry.published_strike_units)
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    Ok(())
}

#[must_use]
pub fn wins_exact(sum_units: i128, threshold_twice: i128, inclusive: bool) -> bool {
    let twice_sum = 2 * sum_units;
    if inclusive {
        twice_sum >= threshold_twice
    } else {
        twice_sum > threshold_twice
    }
}

fn round_average(sum: i128, count: i128, rule: RoundRule) -> i128 {
    let quotient = sum.div_euclid(count);
    let remainder = sum.rem_euclid(count);
    let twice = 2 * remainder;
    if twice < count {
        quotient
    } else if twice > count || rule == RoundRule::HalfUp || quotient % 2 != 0 {
        quotient + 1
    } else {
        quotient
    }
}

fn analytic_sum_moments(
    reference: ReferenceState,
    schedule: &[u64],
    cut_ns: u64,
    locked: f64,
    provisional_variance: f64,
    unit_scale: f64,
) -> Result<(f64, f64), CoreError> {
    let delays: Vec<f64> = schedule
        .iter()
        .map(|time| seconds(*time - cut_ns))
        .collect();
    if delays.iter().any(|delay| *delay <= 0.0) {
        return Err(CoreError::InvalidCut);
    }
    let means: Vec<f64> = delays
        .iter()
        .map(|delay| {
            let log_mean = reference.x + reference.drift * delay;
            let variance = reference.covariance + reference.diffusion * delay;
            unit_scale * (log_mean + 0.5 * variance).exp()
        })
        .collect();
    let total_mean = locked + means.iter().sum::<f64>();
    let mut total_variance = provisional_variance;
    for left in 0..delays.len() {
        for right in 0..delays.len() {
            let covariance =
                reference.covariance + reference.diffusion * delays[left].min(delays[right]);
            total_variance += means[left] * means[right] * covariance.exp_m1();
        }
    }
    Ok((total_mean, total_variance.max(0.0)))
}

fn gaussian_nodes() -> [(f64, f64); 5] {
    let normalization = 0.8_f64.sqrt();
    [
        (-2.0 / normalization, 0.05),
        (-1.0 / normalization, 0.20),
        (0.0, 0.50),
        (1.0 / normalization, 0.20),
        (2.0 / normalization, 0.05),
    ]
}

fn jump_nodes(reference: ReferenceState) -> [(f64, f64); 3] {
    [
        (-reference.jump_minus, reference.jump_probability / 2.0),
        (0.0, 1.0 - reference.jump_probability),
        (reference.jump_plus, reference.jump_probability / 2.0),
    ]
}

fn recombine_equal(nodes: &mut Vec<ScenarioNode>) {
    nodes.sort_by(|left, right| {
        quantize(left.log_level, 1e-8)
            .cmp(&quantize(right.log_level, 1e-8))
            .then_with(|| {
                quantize(left.running_sum_units, 1.0).cmp(&quantize(right.running_sum_units, 1.0))
            })
    });
    let mut combined: Vec<ScenarioNode> = Vec::with_capacity(nodes.len());
    for node in nodes.drain(..) {
        if let Some(last) = combined.last_mut()
            && quantize(last.log_level, 1e-8) == quantize(node.log_level, 1e-8)
            && quantize(last.running_sum_units, 1.0) == quantize(node.running_sum_units, 1.0)
        {
            let total = last.weight + node.weight;
            last.log_level = (last.log_level * last.weight + node.log_level * node.weight) / total;
            last.running_sum_units = (last.running_sum_units * last.weight
                + node.running_sum_units * node.weight)
                / total;
            last.weight = total;
        } else {
            combined.push(node);
        }
    }
    *nodes = combined;
}

fn compress_scenarios(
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
        left.running_sum_units
            .total_cmp(&right.running_sum_units)
            .then_with(|| left.log_level.total_cmp(&right.log_level))
    });
    if nodes.len() <= cap {
        return Ok((nodes, 0.0));
    }
    let mut output = Vec::with_capacity(cap);
    let target_mass = 1.0 / cap as f64;
    let mut cursor = 0;
    let mut remaining_weight = nodes[0].weight;
    let denominator = (threshold_twice as f64 / 2.0).abs().max(1.0);
    let mut error_scale = 0.0_f64;
    let mut error_sum_squares = 0.0_f64;
    for bin in 0..cap {
        let desired = if bin + 1 == cap {
            1.0 - output
                .iter()
                .map(|node: &ScenarioNode| node.weight)
                .sum::<f64>()
        } else {
            target_mass
        };
        let mut mass = 0.0;
        let mut log_sum = 0.0;
        let mut value_sum = 0.0;
        let mut segments = Vec::new();
        while mass < desired - 1e-15 && cursor < nodes.len() {
            let take = remaining_weight.min(desired - mass);
            mass += take;
            log_sum += take * nodes[cursor].log_level;
            value_sum += take * nodes[cursor].running_sum_units;
            segments.push((take, nodes[cursor].running_sum_units));
            remaining_weight -= take;
            if remaining_weight <= 1e-15 {
                cursor += 1;
                if cursor < nodes.len() {
                    remaining_weight = nodes[cursor].weight;
                }
            }
        }
        let centroid = value_sum / mass;
        for (weight, value) in segments {
            let normalized = weight.sqrt() * (value - centroid).abs() / denominator;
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
        output.push(ScenarioNode {
            log_level: log_sum / mass,
            running_sum_units: centroid,
            weight: mass,
        });
    }
    let normalization = output.iter().map(|node| node.weight).sum::<f64>();
    if let Some(last) = output.last_mut() {
        last.weight += 1.0 - normalization;
    }
    Ok((output, error_scale * error_sum_squares.sqrt()))
}

fn quantize(value: f64, quantum: f64) -> i64 {
    (value / quantum).round_ties_even() as i64
}

fn normal_cdf(value: f64) -> f64 {
    0.5 * (1.0 + erf(value / 2.0_f64.sqrt()))
}

fn normal_pdf(value: f64) -> f64 {
    (-0.5 * value.powi(2)).exp() / std::f64::consts::TAU.sqrt()
}

fn erf(value: f64) -> f64 {
    let sign = value.signum();
    let x = value.abs();
    let t = 1.0 / (1.0 + 0.3275911 * x);
    let polynomial = (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736)
        * t
        + 0.254829592)
        * t;
    sign * (1.0 - polynomial * (-x * x).exp())
}

fn unit_scale(decimals: u8) -> f64 {
    10_f64.powi(i32::from(decimals))
}

fn geometry_digest(geometry: &ContractGeometry) -> [u8; 32] {
    Sha256::digest(format!("{geometry:?}")).into()
}

fn book_digest(book: &OddsBook) -> [u8; 32] {
    Sha256::digest(format!("{book:?}")).into()
}

fn reference_digest(event: &ReferenceEvent) -> [u8; 32] {
    Sha256::digest(format!("{event:?}")).into()
}

fn slot_digest(event: &ClosingSampleEvent) -> [u8; 32] {
    Sha256::digest(format!("{event:?}")).into()
}

fn validate_primitives(primitives: &OddsPrimitives) -> Result<(), CoreError> {
    primitives.cut.validate()?;
    primitives.cut.admits(primitives.geometry.admission_ns)?;
    primitives.cut.admits(primitives.book.admission_ns)?;
    finite(&[
        primitives.book.yes_bid,
        primitives.book.yes_ask,
        primitives.book.no_bid,
        primitives.book.no_ask,
        primitives.book.quantity,
    ])?;
    if primitives.reference_events.len() > MAX_REFERENCE_EVENTS
        || primitives.closing_events.len() > MAX_SLOT_IDENTITIES
        || primitives.geometry.version == 0
        || primitives.book.version == 0
        || primitives.geometry.decimals > 9
        || primitives.geometry.settlement_ns <= primitives.cut.cut_ns
        || primitives.book.quantity <= 0.0
        || !(0.0..=1.0).contains(&primitives.book.yes_bid)
        || !(0.0..=1.0).contains(&primitives.book.yes_ask)
        || !(0.0..=1.0).contains(&primitives.book.no_bid)
        || !(0.0..=1.0).contains(&primitives.book.no_ask)
        || primitives.book.yes_bid > primitives.book.yes_ask
        || primitives.book.no_bid > primitives.book.no_ask
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    for event in &primitives.reference_events {
        primitives.cut.admits(event.admission_ns)?;
        finite(&[event.price])?;
        if event.price <= 0.0
            || event.source_id.is_empty()
            || event.event_id.is_empty()
            || event.payload_id.is_empty()
            || event.source_event_ns > event.receive_ns
            || event.receive_ns > event.retrieval_ns
            || event.retrieval_ns > event.admission_ns
            || event
                .publication_ns
                .is_some_and(|published| published < event.source_event_ns)
        {
            return Err(CoreError::InvalidCut);
        }
    }
    for event in &primitives.closing_events {
        if event.slot >= SLOT_COUNT || event.value_units <= 0 || event.version == 0 {
            return Err(CoreError::InvalidNumericDomain);
        }
    }
    Ok(())
}
