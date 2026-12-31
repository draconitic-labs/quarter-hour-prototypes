use std::collections::{BTreeMap, VecDeque};

use sha2::{Digest, Sha256};

use super::{
    CausalCut, CoreError, LATENCY_SCALES_SECONDS, OwnerHeader, RESPONSE_DECAYS, ResponseKernelBank,
    finite, logit, optional_decay, seconds, sigmoid,
};

const FAST_WEIGHTS: [f64; 4] = [0.55, 0.30, 0.10, 0.05];
const SLOW_WEIGHTS: [f64; 4] = [0.05, 0.15, 0.30, 0.50];
const MAX_DELAY_SAMPLES: usize = 128;
const MAX_SOURCES: usize = 64;
const MAX_REPLAY_IDENTITIES: usize = 4_096;

type ReplayIdentity = (String, String, u64, u64, String);

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AffineClockMap {
    pub c0: f64,
    pub previous_clock: f64,
    pub offset: f64,
    pub drift: f64,
    pub version: u64,
    pub reset_count: u64,
}

impl AffineClockMap {
    #[must_use]
    pub fn initialize(clock: f64, local_receive: f64) -> Self {
        Self {
            c0: clock,
            previous_clock: clock,
            offset: local_receive,
            drift: 1.0,
            version: 1,
            reset_count: 0,
        }
    }

    #[must_use]
    pub fn mapped(self, clock: f64) -> f64 {
        self.drift.mul_add(clock - self.c0, self.offset)
    }

    pub fn update(&mut self, clock: f64, local_receive: f64) -> Result<ClockUpdate, CoreError> {
        finite(&[clock, local_receive])?;
        let predicted = self.mapped(clock);
        let residual = local_receive - predicted;
        if clock < self.previous_clock || residual.abs() > 1.0 {
            let reset_count = self.reset_count.saturating_add(1);
            *self = Self::initialize(clock, local_receive);
            self.reset_count = reset_count;
            return Ok(ClockUpdate {
                mapped_before_update: local_receive,
                residual: 0.0,
                reset: true,
            });
        }
        let interval = (clock - self.previous_clock).max(1e-6);
        self.offset += (0.02 * residual).clamp(-0.20, 0.20);
        self.drift = (self.drift + 0.02 * residual / interval).clamp(0.999, 1.001);
        self.previous_clock = clock;
        self.version = self.version.saturating_add(1);
        Ok(ClockUpdate {
            mapped_before_update: predicted,
            residual,
            reset: false,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ClockUpdate {
    pub mapped_before_update: f64,
    pub residual: f64,
    pub reset: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SourceObservation {
    pub source_id: String,
    pub message_type: String,
    pub connection_generation: u64,
    pub event_id: String,
    pub sequence: u64,
    pub contract_generation: u64,
    pub source_event_seconds: f64,
    pub source_publication_seconds: Option<f64>,
    pub local_receive_ns: u64,
    pub local_admission_ns: u64,
    pub fair_probability: f64,
    pub reliability: f64,
    pub optional_half_life_seconds: Option<f64>,
    pub payload_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DriverJet {
    pub scale_seconds: f64,
    pub generation: u64,
    pub parent_version: u64,
    pub parent_admission_ns: u64,
    pub dx: f64,
    pub ddx: f64,
    pub dddx: f64,
    pub continuation_probability: f64,
    pub turn_probability: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct KalshiObservation {
    pub generation: u64,
    pub version: u64,
    pub admission_ns: u64,
    pub yes_mid: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DualClockPrimitives {
    pub cut: CausalCut,
    pub observations: Vec<SourceObservation>,
    pub driver_jets: [DriverJet; 6],
    pub kalshi: KalshiObservation,
    pub decision_to_send_seconds: Vec<(String, f64)>,
    pub send_to_ack_seconds: Vec<(String, f64)>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Sleeve {
    Fast,
    Slow,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DualClockForecast {
    pub sleeve: Sleeve,
    pub horizon_seconds: f64,
    pub delta_log_odds: f64,
    pub probability_yes: f64,
    pub probability_no: f64,
    pub uncertainty_per_contract: f64,
    pub arrival_cost_per_contract: f64,
    pub fill_cost_per_contract: f64,
    pub transport_q90_seconds: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DualClockOutput {
    pub header: OwnerHeader,
    pub fair_log_odds: f64,
    pub kalshi_log_odds: f64,
    pub residual: f64,
    pub eta_mean: f64,
    pub eta_variance: f64,
    pub fast: DualClockForecast,
    pub slow: DualClockForecast,
}

#[derive(Debug, Clone)]
struct LaneState {
    generation: u64,
    last_sequence: u64,
    event_map: AffineClockMap,
    publication_map: Option<AffineClockMap>,
    last_source_clock: f64,
    last_log_odds: f64,
    velocity: f64,
    aligned_log_odds: f64,
    reliability: f64,
    optional_half_life_seconds: Option<f64>,
    admission_ns: u64,
    transport_delays: DelayRing,
    admission_delays: DelayRing,
}

#[derive(Debug, Clone, Default)]
struct DelayRing {
    values: VecDeque<(f64, String)>,
    replay: BTreeMap<String, u64>,
}

impl DelayRing {
    fn push(&mut self, value: f64, event_id: String) -> Result<(), CoreError> {
        finite(&[value])?;
        if event_id.is_empty() || value < -1e-9 {
            return Err(CoreError::InvalidNumericDomain);
        }
        if let Some(existing) = self.replay.get(&event_id) {
            return if *existing == value.to_bits() {
                Ok(())
            } else {
                Err(CoreError::ConflictingReplay)
            };
        }
        if self.values.len() == MAX_DELAY_SAMPLES {
            if let Some((_value, retired_id)) = self.values.pop_front() {
                self.replay.remove(&retired_id);
            }
        }
        self.replay.insert(event_id.clone(), value.to_bits());
        self.values.push_back((value.max(0.0), event_id));
        Ok(())
    }

    fn quantile(&self, probability: f64) -> f64 {
        if self.values.is_empty() {
            return 0.0;
        }
        let mut values: Vec<_> = self.values.iter().cloned().collect();
        values.sort_by(|left, right| {
            left.0
                .total_cmp(&right.0)
                .then_with(|| left.1.cmp(&right.1))
        });
        let index = ((values.len() - 1) as f64 * probability.clamp(0.0, 1.0)).ceil() as usize;
        values[index].0
    }
}

#[derive(Debug, Clone, Default)]
pub struct DualClockCore {
    header: OwnerHeader,
    lanes: BTreeMap<(String, String), LaneState>,
    response: ResponseKernelBank,
    fair_log_odds: f64,
    kalshi_log_odds: f64,
    eta_mean: f64,
    eta_variance: f64,
    send_ring: DelayRing,
    ack_ring: DelayRing,
    replay: BTreeMap<ReplayIdentity, [u8; 32]>,
    replay_order: VecDeque<ReplayIdentity>,
    kalshi_version: u64,
    kalshi_digest: Option<[u8; 32]>,
    driver_versions: [u64; 6],
    driver_digests: [Option<[u8; 32]>; 6],
}

impl DualClockCore {
    pub fn advance(
        &mut self,
        primitives: &DualClockPrimitives,
    ) -> Result<DualClockOutput, CoreError> {
        let disposition = self.header.classify(primitives.cut)?;
        if primitives.kalshi.generation != primitives.cut.generation
            || primitives.kalshi.version == 0
        {
            return Err(CoreError::InvalidGeneration);
        }
        primitives.cut.admits(primitives.kalshi.admission_ns)?;
        finite(&[primitives.kalshi.yes_mid])?;
        if !(0.0 < primitives.kalshi.yes_mid && primitives.kalshi.yes_mid < 1.0) {
            return Err(CoreError::InvalidNumericDomain);
        }
        validate_driver_bank(&primitives.driver_jets, primitives.cut)?;
        if matches!(disposition, super::CutDisposition::ResetGeneration) {
            self.reset_generation();
            self.header.reset(primitives.cut);
            return Err(CoreError::MissingMandatoryTruth);
        }
        if primitives.observations.len() > MAX_REPLAY_IDENTITIES
            || primitives.decision_to_send_seconds.len() > MAX_REPLAY_IDENTITIES
            || primitives.send_to_ack_seconds.len() > MAX_REPLAY_IDENTITIES
        {
            return Err(CoreError::CapacityExceeded);
        }
        let mut staged = self.clone();
        let output = staged.advance_valid(primitives)?;
        *self = staged;
        Ok(output)
    }

    fn advance_valid(
        &mut self,
        primitives: &DualClockPrimitives,
    ) -> Result<DualClockOutput, CoreError> {
        self.bind_parents(primitives)?;
        let mut observations = primitives.observations.clone();
        observations.sort_by(|left, right| {
            left.local_admission_ns
                .cmp(&right.local_admission_ns)
                .then_with(|| left.source_id.cmp(&right.source_id))
                .then_with(|| left.message_type.cmp(&right.message_type))
                .then_with(|| left.sequence.cmp(&right.sequence))
        });
        for observation in &observations {
            self.admit_observation(observation, primitives.cut)?;
        }
        let (fair, velocity, transport_q90, admission_q90) =
            self.aggregate_fair(primitives.cut.cut_ns)?;
        let initialized = self.header.valid;
        let innovation = if initialized {
            fair - self.fair_log_odds
        } else {
            0.0
        };
        let elapsed = self
            .header
            .last_cut_ns
            .map_or(0.0, |prior| seconds(primitives.cut.cut_ns - prior));
        let prior_basis = self.response.values;
        let predicted_kalshi_move = if elapsed > 0.0 {
            prior_basis
                .iter()
                .zip(RESPONSE_DECAYS)
                .zip(FAST_WEIGHTS)
                .map(|((state, decay), weight)| weight * (1.0 - (-decay * elapsed).exp()) * state)
                .sum()
        } else {
            0.0
        };
        let next_kalshi = logit(primitives.kalshi.yes_mid);
        finite(&[next_kalshi])?;
        let observed_move = if initialized {
            next_kalshi - self.kalshi_log_odds
        } else {
            0.0
        };
        let eta = observed_move - predicted_kalshi_move;
        let prior_eta_mean = self.eta_mean;
        self.eta_mean = 0.98 * self.eta_mean + 0.02 * eta;
        self.eta_variance = 0.98 * self.eta_variance + 0.02 * (eta - prior_eta_mean).powi(2);
        self.response.advance(primitives.cut.cut_ns, innovation)?;
        self.fair_log_odds = fair;
        self.kalshi_log_odds = next_kalshi;
        for (event_id, value) in &primitives.decision_to_send_seconds {
            self.send_ring.push(*value, event_id.clone())?;
        }
        for (event_id, value) in &primitives.send_to_ack_seconds {
            self.ack_ring.push(*value, event_id.clone())?;
        }
        let delay = transport_q90 + admission_q90;
        let alignment = -0.20 * velocity * delay;
        let fast = self.forecast(
            Sleeve::Fast,
            0.250,
            0.250,
            FAST_WEIGHTS,
            0.0004,
            &primitives.driver_jets,
            alignment,
            velocity,
            delay,
        );
        let slow = self.forecast(
            Sleeve::Slow,
            2.0,
            2.0,
            SLOW_WEIGHTS,
            0.09,
            &primitives.driver_jets,
            alignment,
            velocity,
            delay,
        );
        self.header.commit(primitives.cut, true);
        Ok(DualClockOutput {
            header: self.header,
            fair_log_odds: self.fair_log_odds,
            kalshi_log_odds: self.kalshi_log_odds,
            residual: self.fair_log_odds - self.kalshi_log_odds,
            eta_mean: self.eta_mean,
            eta_variance: self.eta_variance,
            fast,
            slow,
        })
    }

    fn bind_parents(&mut self, primitives: &DualClockPrimitives) -> Result<(), CoreError> {
        let kalshi_digest = kalshi_digest(primitives.kalshi);
        if primitives.kalshi.version < self.kalshi_version {
            return Err(CoreError::InvalidGeneration);
        }
        if primitives.kalshi.version == self.kalshi_version && self.kalshi_version != 0 {
            if self.kalshi_digest != Some(kalshi_digest) {
                return Err(CoreError::ConflictingReplay);
            }
        } else {
            if self
                .header
                .last_cut_ns
                .is_some_and(|prior| primitives.kalshi.admission_ns <= prior)
            {
                return Err(CoreError::InvalidCut);
            }
            self.kalshi_version = primitives.kalshi.version;
            self.kalshi_digest = Some(kalshi_digest);
        }
        for (index, jet) in primitives.driver_jets.iter().copied().enumerate() {
            let digest = driver_digest(jet);
            if jet.parent_version < self.driver_versions[index] {
                return Err(CoreError::InvalidGeneration);
            }
            if jet.parent_version == self.driver_versions[index] && self.driver_versions[index] != 0
            {
                if self.driver_digests[index] != Some(digest) {
                    return Err(CoreError::ConflictingReplay);
                }
            } else {
                if self
                    .header
                    .last_cut_ns
                    .is_some_and(|prior| jet.parent_admission_ns <= prior)
                {
                    return Err(CoreError::InvalidCut);
                }
                self.driver_versions[index] = jet.parent_version;
                self.driver_digests[index] = Some(digest);
            }
        }
        Ok(())
    }

    fn admit_observation(
        &mut self,
        observation: &SourceObservation,
        cut: CausalCut,
    ) -> Result<(), CoreError> {
        if observation.contract_generation != cut.generation
            || observation.connection_generation == 0
            || observation.sequence == 0
            || observation.source_id.is_empty()
            || observation.message_type.is_empty()
            || observation.event_id.is_empty()
            || observation.payload_digest == [0; 32]
        {
            return Err(CoreError::InvalidGeneration);
        }
        cut.admits(observation.local_admission_ns)?;
        finite(&[
            observation.source_event_seconds,
            observation.fair_probability,
            observation.reliability,
        ])?;
        if !(0.0 < observation.fair_probability
            && observation.fair_probability < 1.0
            && (0.0..=1.0).contains(&observation.reliability))
            || observation.local_receive_ns > observation.local_admission_ns
        {
            return Err(CoreError::InvalidNumericDomain);
        }
        if observation
            .optional_half_life_seconds
            .is_some_and(|half_life| !half_life.is_finite() || half_life <= 0.0)
        {
            return Err(CoreError::InvalidNumericDomain);
        }
        let local_receive = seconds(observation.local_receive_ns);
        let local_admission = seconds(observation.local_admission_ns);
        let key = (
            observation.source_id.clone(),
            observation.message_type.clone(),
        );
        let replay_identity = (
            observation.source_id.clone(),
            observation.message_type.clone(),
            observation.connection_generation,
            observation.sequence,
            observation.event_id.clone(),
        );
        if let Some(existing) = self.replay.get(&replay_identity) {
            return if *existing == observation.payload_digest {
                Ok(())
            } else {
                Err(CoreError::ConflictingReplay)
            };
        }
        if self
            .header
            .last_cut_ns
            .is_some_and(|last_cut| observation.local_admission_ns <= last_cut)
        {
            return Err(CoreError::InvalidCut);
        }
        if let Some(existing) = self.lanes.get(&key) {
            if observation.connection_generation < existing.generation
                || observation.connection_generation > existing.generation.saturating_add(1)
            {
                return Err(CoreError::InvalidGeneration);
            }
            if observation.connection_generation == existing.generation
                && observation.sequence != existing.last_sequence.saturating_add(1)
            {
                return Err(CoreError::InvalidGeneration);
            }
            if observation.connection_generation > existing.generation && observation.sequence != 1
            {
                return Err(CoreError::InvalidGeneration);
            }
            if existing.optional_half_life_seconds.map(f64::to_bits)
                != observation.optional_half_life_seconds.map(f64::to_bits)
            {
                return Err(CoreError::ConflictingReplay);
            }
        } else if self.lanes.len() >= MAX_SOURCES {
            return Err(CoreError::CapacityExceeded);
        }
        // A contract-generation rollover clears mathematical lane state but
        // does not restart the independently owned transport connection. The
        // data plane has already proved monotone connection/sequence truth, so
        // the first lane baseline in a new contract may start above sequence 1.
        let log_odds = logit(observation.fair_probability);
        let lane = self.lanes.entry(key).or_insert_with(|| LaneState {
            generation: observation.connection_generation,
            last_sequence: 0,
            event_map: AffineClockMap::initialize(observation.source_event_seconds, local_receive),
            publication_map: observation
                .source_publication_seconds
                .map(|clock| AffineClockMap::initialize(clock, local_receive)),
            last_source_clock: observation.source_event_seconds,
            last_log_odds: log_odds,
            velocity: 0.0,
            aligned_log_odds: log_odds,
            reliability: observation.reliability,
            optional_half_life_seconds: observation.optional_half_life_seconds,
            admission_ns: observation.local_admission_ns,
            transport_delays: DelayRing::default(),
            admission_delays: DelayRing::default(),
        });
        if lane.generation != observation.connection_generation {
            *lane = LaneState {
                generation: observation.connection_generation,
                last_sequence: 0,
                event_map: AffineClockMap::initialize(
                    observation.source_event_seconds,
                    local_receive,
                ),
                publication_map: observation
                    .source_publication_seconds
                    .map(|clock| AffineClockMap::initialize(clock, local_receive)),
                last_source_clock: observation.source_event_seconds,
                last_log_odds: log_odds,
                velocity: 0.0,
                aligned_log_odds: log_odds,
                reliability: observation.reliability,
                optional_half_life_seconds: observation.optional_half_life_seconds,
                admission_ns: observation.local_admission_ns,
                transport_delays: DelayRing::default(),
                admission_delays: DelayRing::default(),
            };
        }
        let source_interval = observation.source_event_seconds - lane.last_source_clock;
        lane.velocity = if source_interval > 0.0 {
            (log_odds - lane.last_log_odds) / source_interval
        } else {
            0.0
        };
        let source_update = lane
            .event_map
            .update(observation.source_event_seconds, local_receive)?;
        let delivery_identity = format!(
            "{}:{}:{}",
            observation.connection_generation, observation.sequence, observation.event_id
        );
        lane.transport_delays.push(
            (local_receive - source_update.mapped_before_update).max(0.0),
            delivery_identity.clone(),
        )?;
        lane.admission_delays.push(
            (local_admission - local_receive).max(0.0),
            delivery_identity,
        )?;
        let publication_mapped = if let Some(clock) = observation.source_publication_seconds {
            let map = lane
                .publication_map
                .get_or_insert_with(|| AffineClockMap::initialize(clock, local_receive));
            map.update(clock, local_receive)?.mapped_before_update
        } else {
            source_update.mapped_before_update
        };
        lane.aligned_log_odds = lane
            .velocity
            .mul_add((local_admission - publication_mapped).max(0.0), log_odds);
        lane.reliability = observation.reliability;
        lane.optional_half_life_seconds = observation.optional_half_life_seconds;
        lane.last_source_clock = observation.source_event_seconds;
        lane.last_log_odds = log_odds;
        lane.last_sequence = observation.sequence;
        lane.admission_ns = observation.local_admission_ns;
        if self.replay.len() == MAX_REPLAY_IDENTITIES
            && let Some(retired) = self.replay_order.pop_front()
        {
            self.replay.remove(&retired);
        }
        self.replay
            .insert(replay_identity.clone(), observation.payload_digest);
        self.replay_order.push_back(replay_identity);
        Ok(())
    }

    fn aggregate_fair(&self, cut_ns: u64) -> Result<(f64, f64, f64, f64), CoreError> {
        let mut weight_sum = 0.0;
        let mut fair = 0.0;
        let mut velocity = 0.0;
        let mut transport = Vec::new();
        let mut admission = Vec::new();
        for lane in self.lanes.values() {
            if lane.admission_ns > cut_ns || lane.reliability <= 0.0 {
                continue;
            }
            let age = seconds(cut_ns - lane.admission_ns);
            let reliability = lane
                .optional_half_life_seconds
                .map_or(lane.reliability, |half_life| {
                    optional_decay(lane.reliability, age, half_life)
                });
            if reliability <= 0.0 {
                continue;
            }
            weight_sum += reliability;
            fair += reliability * lane.aligned_log_odds;
            velocity += reliability * lane.velocity;
            transport.push(lane.transport_delays.quantile(0.90));
            admission.push(lane.admission_delays.quantile(0.90));
        }
        if weight_sum <= 0.0 {
            return Err(CoreError::MissingMandatoryTruth);
        }
        Ok((
            fair / weight_sum,
            velocity / weight_sum,
            deterministic_quantile(&mut transport, 0.90),
            deterministic_quantile(&mut admission, 0.90),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn forecast(
        &self,
        sleeve: Sleeve,
        horizon: f64,
        tau: f64,
        weights: [f64; 4],
        model_variance: f64,
        jets: &[DriverJet; 6],
        alignment: f64,
        velocity: f64,
        delay: f64,
    ) -> DualClockForecast {
        let residual = self.fair_log_odds - self.kalshi_log_odds;
        let relaxation = 1.0 - (-horizon / tau).exp();
        let response = self.response.projected(horizon, weights);
        let cross_reference = jets
            .iter()
            .map(|jet| {
                let driver = (jet.dx * horizon
                    + 0.5 * jet.ddx * horizon.powi(2)
                    + jet.dddx * horizon.powi(3) / 6.0)
                    .clamp(-8.0, 8.0)
                    * (jet.continuation_probability - jet.turn_probability);
                driver / 12.0
            })
            .sum::<f64>();
        let delta = residual * relaxation
            + response
            + cross_reference
            + self.eta_mean * relaxation
            + alignment;
        let probability_yes = sigmoid(self.kalshi_log_odds + delta);
        let response_variance = self.eta_variance * relaxation.powi(2);
        let clock_variance = (0.05 * velocity.abs() * (delay + 0.001)).powi(2);
        let uncertainty = (probability_yes
            * (1.0 - probability_yes)
            * (model_variance + clock_variance + response_variance)
                .max(0.0)
                .sqrt())
        .clamp(0.001, 0.25);
        let response_rate = delta.abs() / horizon.max(1e-9);
        let send_q90 = self.send_ring.quantile(0.90);
        let ack_q90 = self.ack_ring.quantile(0.90);
        let arrival_cost =
            (0.25 * probability_yes * (1.0 - probability_yes) * response_rate * send_q90)
                .clamp(0.0, 0.10);
        let fill_cost =
            (0.35 * probability_yes * (1.0 - probability_yes) * response_rate * ack_q90)
                .clamp(0.0, 0.10);
        DualClockForecast {
            sleeve,
            horizon_seconds: horizon,
            delta_log_odds: delta,
            probability_yes,
            probability_no: sigmoid(-self.kalshi_log_odds - delta),
            uncertainty_per_contract: uncertainty,
            arrival_cost_per_contract: arrival_cost,
            fill_cost_per_contract: fill_cost,
            transport_q90_seconds: delay,
        }
    }

    fn reset_generation(&mut self) {
        self.lanes.clear();
        self.response.reset();
        self.fair_log_odds = 0.0;
        self.kalshi_log_odds = 0.0;
        self.eta_mean = 0.0;
        self.eta_variance = 0.0;
        self.send_ring = DelayRing::default();
        self.ack_ring = DelayRing::default();
        self.replay.clear();
        self.replay_order.clear();
        self.kalshi_version = 0;
        self.kalshi_digest = None;
        self.driver_versions = [0; 6];
        self.driver_digests = [None; 6];
    }
}

fn kalshi_digest(observation: KalshiObservation) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(observation.generation.to_be_bytes());
    hasher.update(observation.version.to_be_bytes());
    hasher.update(observation.admission_ns.to_be_bytes());
    hasher.update(observation.yes_mid.to_bits().to_be_bytes());
    hasher.finalize().into()
}

fn driver_digest(jet: DriverJet) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(jet.scale_seconds.to_bits().to_be_bytes());
    hasher.update(jet.generation.to_be_bytes());
    hasher.update(jet.parent_version.to_be_bytes());
    hasher.update(jet.parent_admission_ns.to_be_bytes());
    for value in [
        jet.dx,
        jet.ddx,
        jet.dddx,
        jet.continuation_probability,
        jet.turn_probability,
    ] {
        hasher.update(value.to_bits().to_be_bytes());
    }
    hasher.finalize().into()
}

fn validate_driver_bank(jets: &[DriverJet; 6], cut: CausalCut) -> Result<(), CoreError> {
    for (jet, expected_scale) in jets.iter().zip(LATENCY_SCALES_SECONDS) {
        if jet.generation != cut.generation
            || jet.parent_version == 0
            || (jet.scale_seconds - expected_scale).abs() > 1e-12
            || jet.parent_admission_ns > cut.cut_ns
        {
            return Err(CoreError::IncompleteBank);
        }
        finite(&[
            jet.dx,
            jet.ddx,
            jet.dddx,
            jet.continuation_probability,
            jet.turn_probability,
        ])?;
        if !(0.0..=1.0).contains(&jet.continuation_probability)
            || !(0.0..=1.0).contains(&jet.turn_probability)
        {
            return Err(CoreError::InvalidNumericDomain);
        }
    }
    Ok(())
}

fn deterministic_quantile(values: &mut [f64], probability: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_by(f64::total_cmp);
    let index = ((values.len() - 1) as f64 * probability.clamp(0.0, 1.0)).ceil() as usize;
    values[index]
}
