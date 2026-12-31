use std::collections::{BTreeMap, BTreeSet, VecDeque};

use sha2::{Digest, Sha256};

use super::{
    CausalCut, CoreError, OwnerHeader, ResponseKernelBank, finite, jacobi_eigenclip, logit,
    optional_decay, seconds, sigmoid,
};

const FAMILY_COUNT: usize = 7;
const MAX_SOURCES: usize = 64;
const SOURCE_RING: usize = 64;
const RELAY_RING: usize = 1_024;
const RELAY_TTL_NS: u64 = 10_000_000_000;
const EVENT_REPLAY_CAPACITY: usize = 4_096;
const RELIABILITY_RING_CAPACITY: usize = 4_096;
const MAX_RELIABILITY_MATURITIES_PER_CUT: usize = 8;
const FAMILY_CAPS: [f64; FAMILY_COUNT] = [0.45, 0.30, 0.25, 0.20, 0.15, 0.15, 0.10];

pub type SourceWeights = Vec<(String, f64)>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Family {
    Constituent,
    Leader,
    Derivative,
    Oracle,
    Prediction,
    Native,
    SlowContext,
}

impl Family {
    const ALL: [Self; FAMILY_COUNT] = [
        Self::Constituent,
        Self::Leader,
        Self::Derivative,
        Self::Oracle,
        Self::Prediction,
        Self::Native,
        Self::SlowContext,
    ];

    const fn index(self) -> usize {
        match self {
            Self::Constituent => 0,
            Self::Leader => 1,
            Self::Derivative => 2,
            Self::Oracle => 3,
            Self::Prediction => 4,
            Self::Native => 5,
            Self::SlowContext => 6,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SourceEvent {
    pub source_id: String,
    pub event_id: String,
    pub logical_event_id: String,
    pub family: Family,
    pub logical_publisher: String,
    pub relay_cluster: String,
    pub generation: u64,
    pub sequence: u64,
    pub admission_ns: u64,
    pub innovation: f64,
    pub base_reliability: f64,
    pub optional_half_life_seconds: Option<f64>,
    pub basis_kind: BasisKind,
    pub payload_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BasisKind {
    None,
    UsdUsdt,
    Derivative,
    Oracle,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FusionPrimitives {
    pub cut: CausalCut,
    pub source_events: Vec<SourceEvent>,
    pub geometry_probability_yes: f64,
    pub geometry_admission_ns: u64,
    pub kalshi_mid_yes: f64,
    pub kalshi_admission_ns: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OfficialReliabilityMark {
    pub event_id: String,
    pub forecast_id: String,
    pub source_id: String,
    pub generation: u64,
    pub event_ns: u64,
    pub admission_ns: u64,
    pub realized_innovation: f64,
    pub payload_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReliabilityForecast {
    pub forecast_id: String,
    pub source_id: String,
    pub generation: u64,
    pub birth_ns: u64,
    pub admission_ns: u64,
    pub predicted_innovation: f64,
    pub maturity_ns: u64,
    pub parent_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FamilyResult {
    pub family: Family,
    pub innovation: f64,
    pub reliability: f64,
    pub disagreement: f64,
    pub weight: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FusionForecast {
    pub horizon_seconds: f64,
    pub delta_log_odds: f64,
    pub probability_yes: f64,
    pub probability_no: f64,
    pub uncertainty_per_contract: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FusionOutput {
    pub header: OwnerHeader,
    pub families: [FamilyResult; FAMILY_COUNT],
    pub baseline_weight: f64,
    pub latent_correction: f64,
    pub family_variance: f64,
    pub disagreement: f64,
    pub fair_log_odds: f64,
    pub fast: FusionForecast,
    pub slow: FusionForecast,
    pub emitted_reliability_forecasts: Vec<ReliabilityForecast>,
    pub pending_reliability_forecasts: usize,
    pub consumed_reliability_forecasts: usize,
}

#[derive(Debug, Clone)]
struct SourceState {
    event: SourceEvent,
    basis: f64,
    basis_cut_ns: u64,
    ring: VecDeque<(f64, String)>,
    adaptive_reliability: f64,
    reliability_update_ns: u64,
}

#[derive(Debug, Clone)]
struct ReliabilityRecord {
    forecast: ReliabilityForecast,
}

#[derive(Debug, Clone)]
struct RelayOwner {
    candidate: (String, String, String),
    payload_digest: [u8; 32],
    first_admission_ns: u64,
}

#[derive(Debug, Clone)]
pub struct FamilyFusionCore {
    header: OwnerHeader,
    sources: BTreeMap<String, SourceState>,
    relay_owners: BTreeMap<(Family, String, String), RelayOwner>,
    relay_order: VecDeque<(Family, String, String)>,
    source_cursors: BTreeMap<String, u64>,
    event_replay: BTreeMap<(String, u64), [u8; 32]>,
    mean: [f64; FAMILY_COUNT],
    covariance: [[f64; FAMILY_COUNT]; FAMILY_COUNT],
    response: ResponseKernelBank,
    pending_reliability: BTreeMap<String, ReliabilityRecord>,
    official_mark_replay: BTreeMap<String, [u8; 32]>,
    consumed_reliability: BTreeSet<String>,
}

impl Default for FamilyFusionCore {
    fn default() -> Self {
        let mut covariance = [[0.0; FAMILY_COUNT]; FAMILY_COUNT];
        for (index, row) in covariance.iter_mut().enumerate() {
            row[index] = 1e-4;
        }
        Self {
            header: OwnerHeader::default(),
            sources: BTreeMap::new(),
            relay_owners: BTreeMap::new(),
            relay_order: VecDeque::new(),
            source_cursors: BTreeMap::new(),
            event_replay: BTreeMap::new(),
            mean: [0.0; FAMILY_COUNT],
            covariance,
            response: ResponseKernelBank::default(),
            pending_reliability: BTreeMap::new(),
            official_mark_replay: BTreeMap::new(),
            consumed_reliability: BTreeSet::new(),
        }
    }
}

impl FamilyFusionCore {
    fn admit(
        &mut self,
        event: SourceEvent,
        cut: CausalCut,
        selected_representative: bool,
    ) -> Result<bool, CoreError> {
        cut.admits(event.admission_ns)?;
        if event.source_id.is_empty()
            || event.event_id.is_empty()
            || event.logical_event_id.is_empty()
            || event.logical_publisher.is_empty()
            || event.generation != cut.generation
            || event.sequence == 0
            || event.payload_digest == [0; 32]
        {
            return Err(CoreError::InvalidGeneration);
        }
        finite(&[event.innovation, event.base_reliability])?;
        if !(0.0..=1.0).contains(&event.base_reliability) {
            return Err(CoreError::InvalidNumericDomain);
        }
        if event
            .optional_half_life_seconds
            .is_some_and(|half_life| !half_life.is_finite() || half_life <= 0.0)
        {
            return Err(CoreError::InvalidNumericDomain);
        }
        let replay_identity = (event.source_id.clone(), event.sequence);
        if let Some(existing) = self.event_replay.get(&replay_identity) {
            return if *existing == event.payload_digest {
                Ok(false)
            } else {
                Err(CoreError::ConflictingReplay)
            };
        }
        if self.event_replay.len() >= EVENT_REPLAY_CAPACITY {
            return Err(CoreError::CapacityExceeded);
        }
        if self
            .header
            .last_cut_ns
            .is_some_and(|last_cut| event.admission_ns <= last_cut)
        {
            return Err(CoreError::InvalidCut);
        }
        if let Some(sequence) = self.source_cursors.get(&event.source_id).copied() {
            if event.sequence <= sequence {
                return Err(CoreError::ConflictingReplay);
            }
            if event.sequence != sequence.saturating_add(1) {
                return Err(CoreError::InvalidGeneration);
            }
        }
        // Contract generations and transport connections have independent
        // lifetimes. After the contract owner clears its recurrence, bind the
        // already-admitted transport cursor at its current nonzero sequence;
        // the data plane remains the sequence/gap authority.
        self.source_cursors
            .insert(event.source_id.clone(), event.sequence);
        self.event_replay
            .insert(replay_identity, event.payload_digest);
        if !selected_representative {
            return Ok(false);
        }
        if self.sources.len() >= MAX_SOURCES && !self.sources.contains_key(&event.source_id) {
            return Err(CoreError::CapacityExceeded);
        }
        if let Some(existing) = self.sources.get(&event.source_id) {
            if existing.event.family != event.family
                || existing.event.logical_publisher != event.logical_publisher
                || existing.event.relay_cluster != event.relay_cluster
                || existing.event.basis_kind != event.basis_kind
                || existing.event.base_reliability.to_bits() != event.base_reliability.to_bits()
                || existing.event.optional_half_life_seconds.map(f64::to_bits)
                    != event.optional_half_life_seconds.map(f64::to_bits)
            {
                return Err(CoreError::ConflictingReplay);
            }
            if event.sequence <= existing.event.sequence {
                return if event.payload_digest == existing.event.payload_digest {
                    Ok(false)
                } else {
                    Err(CoreError::ConflictingReplay)
                };
            }
        }
        let cluster = if event.relay_cluster.is_empty() {
            event.source_id.clone()
        } else {
            event.relay_cluster.clone()
        };
        let relay_key = (event.family, cluster, event.logical_event_id.clone());
        let candidate = (
            event.logical_publisher.clone(),
            event.source_id.clone(),
            event.event_id.clone(),
        );
        if let Some(owner) = self.relay_owners.get(&relay_key) {
            if owner.candidate != candidate {
                return Ok(false);
            }
            if owner.payload_digest != event.payload_digest {
                return Err(CoreError::ConflictingReplay);
            }
            return Ok(false);
        }
        while self.relay_owners.len() >= RELAY_RING {
            let oldest = self
                .relay_order
                .pop_front()
                .ok_or(CoreError::CapacityExceeded)?;
            self.relay_owners.remove(&oldest);
        }
        self.relay_owners.insert(
            relay_key.clone(),
            RelayOwner {
                candidate,
                payload_digest: event.payload_digest,
                first_admission_ns: event.admission_ns,
            },
        );
        self.relay_order.push_back(relay_key);
        let mut ring = self
            .sources
            .get(&event.source_id)
            .map_or_else(VecDeque::new, |state| state.ring.clone());
        ring.push_back((
            event.innovation,
            format!("{}:{}", event.source_id, event.sequence),
        ));
        while ring.len() > SOURCE_RING {
            ring.pop_front();
        }
        let prior_basis = self
            .sources
            .get(&event.source_id)
            .map_or(0.0, |row| row.basis);
        let prior_cut = self
            .sources
            .get(&event.source_id)
            .map_or(event.admission_ns, |row| row.basis_cut_ns);
        let elapsed = seconds(event.admission_ns.saturating_sub(prior_cut));
        let basis = if matches!(event.basis_kind, BasisKind::None) {
            0.0
        } else {
            (-elapsed / 30.0).exp() * prior_basis
        };
        let adaptive_reliability = self
            .sources
            .get(&event.source_id)
            .map_or(event.base_reliability, |row| row.adaptive_reliability);
        let reliability_update_ns = self
            .sources
            .get(&event.source_id)
            .map_or(event.admission_ns, |row| row.reliability_update_ns);
        let event_admission_ns = event.admission_ns;
        self.sources.insert(
            event.source_id.clone(),
            SourceState {
                event,
                basis,
                basis_cut_ns: event_admission_ns,
                ring,
                adaptive_reliability,
                reliability_update_ns,
            },
        );
        Ok(true)
    }

    pub fn advance(&mut self, primitives: FusionPrimitives) -> Result<FusionOutput, CoreError> {
        self.advance_with_marks(primitives, &[])
    }

    pub fn advance_with_marks(
        &mut self,
        primitives: FusionPrimitives,
        official_marks: &[OfficialReliabilityMark],
    ) -> Result<FusionOutput, CoreError> {
        let disposition = self.header.classify(primitives.cut)?;
        primitives.cut.admits(primitives.geometry_admission_ns)?;
        primitives.cut.admits(primitives.kalshi_admission_ns)?;
        finite(&[
            primitives.geometry_probability_yes,
            primitives.kalshi_mid_yes,
        ])?;
        if !(0.0 < primitives.geometry_probability_yes
            && primitives.geometry_probability_yes < 1.0
            && 0.0 < primitives.kalshi_mid_yes
            && primitives.kalshi_mid_yes < 1.0)
        {
            return Err(CoreError::InvalidNumericDomain);
        }
        if matches!(disposition, super::CutDisposition::ResetGeneration) {
            self.reset_generation();
            self.header.reset(primitives.cut);
            return Err(CoreError::MissingMandatoryTruth);
        }
        if primitives.source_events.len() > EVENT_REPLAY_CAPACITY
            || official_marks.len() > RELIABILITY_RING_CAPACITY
        {
            return Err(CoreError::CapacityExceeded);
        }
        let mut staged = self.clone();
        let output = staged.advance_valid(primitives, official_marks)?;
        *self = staged;
        Ok(output)
    }

    fn advance_valid(
        &mut self,
        mut primitives: FusionPrimitives,
        official_marks: &[OfficialReliabilityMark],
    ) -> Result<FusionOutput, CoreError> {
        self.expire_relays(primitives.cut.cut_ns);
        let mut representatives = BTreeMap::new();
        for event in &primitives.source_events {
            let cluster = if event.relay_cluster.is_empty() {
                event.source_id.clone()
            } else {
                event.relay_cluster.clone()
            };
            let key = (event.family, cluster, event.logical_event_id.clone());
            let candidate = (
                event.logical_publisher.clone(),
                event.source_id.clone(),
                event.event_id.clone(),
            );
            representatives
                .entry(key)
                .and_modify(|owner: &mut (String, String, String)| {
                    if candidate < *owner {
                        *owner = candidate.clone();
                    }
                })
                .or_insert(candidate);
        }
        primitives.source_events.sort_by(|left, right| {
            left.admission_ns
                .cmp(&right.admission_ns)
                .then_with(|| left.source_id.cmp(&right.source_id))
                .then_with(|| left.sequence.cmp(&right.sequence))
                .then_with(|| left.event_id.cmp(&right.event_id))
        });
        let mut admitted_sources = BTreeSet::new();
        for event in primitives.source_events.drain(..) {
            let cluster = if event.relay_cluster.is_empty() {
                event.source_id.clone()
            } else {
                event.relay_cluster.clone()
            };
            let key = (event.family, cluster, event.logical_event_id.clone());
            let candidate = (
                event.logical_publisher.clone(),
                event.source_id.clone(),
                event.event_id.clone(),
            );
            let selected = representatives
                .get(&key)
                .is_some_and(|owner| owner == &candidate);
            let source_id = event.source_id.clone();
            if self.admit(event, primitives.cut, selected)? {
                admitted_sources.insert(source_id);
            }
        }
        if self.sources.is_empty() {
            return Err(CoreError::MissingMandatoryTruth);
        }
        self.update_bases(primitives.cut.cut_ns);
        self.apply_official_marks(official_marks, primitives.cut)?;
        let emitted_reliability_forecasts =
            self.emit_reliability_forecasts(&admitted_sources, primitives.cut)?;
        let mut family_locations = [0.0; FAMILY_COUNT];
        let mut family_reliability = [0.0; FAMILY_COUNT];
        let mut family_disagreement = [0.0; FAMILY_COUNT];
        let mut active = BTreeSet::new();
        for family in Family::ALL {
            let mut views = Vec::new();
            for state in self
                .sources
                .values()
                .filter(|state| state.event.family == family)
            {
                let elapsed = seconds(
                    primitives
                        .cut
                        .cut_ns
                        .saturating_sub(state.event.admission_ns),
                );
                let reliability = state
                    .event
                    .optional_half_life_seconds
                    .map_or(state.adaptive_reliability, |half_life| {
                        optional_decay(state.adaptive_reliability, elapsed, half_life)
                    });
                if reliability <= 0.0 {
                    continue;
                }
                views.push(SourceView {
                    source_id: state.event.source_id.clone(),
                    value: state.event.innovation - state.basis,
                    sigma: robust_sigma(&state.ring),
                    reliability,
                });
            }
            if views.is_empty() {
                continue;
            }
            let (location, _weights, disagreement) = robust_family_location(&views)?;
            let index = family.index();
            family_locations[index] = location;
            family_reliability[index] =
                views.iter().map(|view| view.reliability).sum::<f64>() / views.len() as f64;
            family_disagreement[index] = disagreement;
            active.insert(index);
        }
        if active.is_empty() {
            return Err(CoreError::MissingMandatoryTruth);
        }
        let residual: [f64; FAMILY_COUNT] = std::array::from_fn(|index| {
            if active.contains(&index) {
                family_locations[index] - self.mean[index]
            } else {
                0.0
            }
        });
        for (index, location) in family_locations.iter().copied().enumerate() {
            if active.contains(&index) {
                self.mean[index] = 0.98 * self.mean[index] + 0.02 * location;
            }
        }
        let mut covariance = self.covariance;
        for row in 0..FAMILY_COUNT {
            for column in 0..FAMILY_COUNT {
                covariance[row][column] =
                    0.98 * covariance[row][column] + 0.02 * residual[row] * residual[column];
            }
        }
        self.covariance = jacobi_eigenclip(covariance, 1e-10, 16.0)?;
        let raw: Vec<f64> = active
            .iter()
            .map(|index| family_reliability[*index] / (self.covariance[*index][*index] + 1e-10))
            .collect();
        let raw_sum = raw.iter().sum::<f64>();
        let normalized: Vec<f64> = raw.iter().map(|value| value / raw_sum).collect();
        let mut caps: Vec<f64> = active.iter().map(|index| FAMILY_CAPS[*index]).collect();
        caps.push(1.0);
        let mut with_baseline = normalized;
        with_baseline.push(0.0);
        let projected = project_capped_simplex(&with_baseline, &caps)?;
        let mut weights = [0.0; FAMILY_COUNT];
        for (weight, index) in projected.iter().copied().zip(active.iter().copied()) {
            weights[index] = weight;
        }
        let baseline_weight = *projected.last().unwrap_or(&1.0);
        let latent_correction = (0..FAMILY_COUNT)
            .map(|index| weights[index] * family_locations[index])
            .sum::<f64>();
        let mut family_variance: f64 = 0.0;
        for row in 0..FAMILY_COUNT {
            for column in 0..FAMILY_COUNT {
                family_variance += weights[row] * self.covariance[row][column] * weights[column];
            }
        }
        family_variance = family_variance.max(0.0);
        let disagreement = (baseline_weight * latent_correction.powi(2)
            + (0..FAMILY_COUNT)
                .map(|index| weights[index] * (family_locations[index] - latent_correction).powi(2))
                .sum::<f64>())
        .max(0.0)
        .sqrt();
        self.response
            .advance(primitives.cut.cut_ns, latent_correction)?;
        let geometry_log_odds = logit(primitives.geometry_probability_yes);
        let book_log_odds = logit(primitives.kalshi_mid_yes);
        let fair_log_odds = geometry_log_odds + 0.50 * latent_correction;
        let fast = fusion_forecast(
            0.250,
            0.35,
            fair_log_odds,
            book_log_odds,
            self.response.values,
            family_variance,
            disagreement,
        );
        let slow = fusion_forecast(
            2.000,
            0.70,
            fair_log_odds,
            book_log_odds,
            self.response.values,
            family_variance,
            disagreement,
        );
        self.header.commit(primitives.cut, true);
        Ok(FusionOutput {
            header: self.header,
            families: std::array::from_fn(|index| FamilyResult {
                family: Family::ALL[index],
                innovation: family_locations[index],
                reliability: family_reliability[index],
                disagreement: family_disagreement[index],
                weight: weights[index],
            }),
            baseline_weight,
            latent_correction,
            family_variance,
            disagreement,
            fair_log_odds,
            fast,
            slow,
            emitted_reliability_forecasts,
            pending_reliability_forecasts: self.pending_reliability.len(),
            consumed_reliability_forecasts: self.consumed_reliability.len(),
        })
    }

    fn update_bases(&mut self, cut_ns: u64) {
        let mut baseline_values: Vec<f64> = self
            .sources
            .values()
            .filter(|state| state.event.family == Family::Constituent)
            .map(|state| state.event.innovation)
            .collect();
        let baseline = if baseline_values.is_empty() {
            None
        } else {
            Some(median(&mut baseline_values))
        };
        for state in self.sources.values_mut() {
            let elapsed = seconds(cut_ns.saturating_sub(state.basis_cut_ns));
            let decay = (-elapsed / 30.0).exp();
            state.basis = if matches!(state.event.basis_kind, BasisKind::None) {
                0.0
            } else {
                let innovation = baseline.map_or(0.0, |center| state.event.innovation - center);
                (decay * state.basis + (1.0 - decay) * innovation).clamp(-0.10, 0.10)
            };
            state.basis_cut_ns = cut_ns;
        }
    }

    fn apply_official_marks(
        &mut self,
        marks: &[OfficialReliabilityMark],
        cut: CausalCut,
    ) -> Result<(), CoreError> {
        let mut ordered = marks.to_vec();
        ordered.sort_by(|left, right| {
            left.admission_ns
                .cmp(&right.admission_ns)
                .then_with(|| left.event_id.cmp(&right.event_id))
                .then_with(|| left.forecast_id.cmp(&right.forecast_id))
        });
        let mut batch_events = BTreeMap::new();
        let mut batch_forecasts = BTreeSet::new();
        let mut new_count = 0_usize;
        for mark in &ordered {
            cut.admits(mark.admission_ns)?;
            finite(&[mark.realized_innovation])?;
            if mark.event_id.is_empty()
                || mark.forecast_id.is_empty()
                || mark.source_id.is_empty()
                || mark.generation != cut.generation
                || mark.event_ns > mark.admission_ns
                || mark.payload_digest == [0; 32]
            {
                return Err(CoreError::InvalidGeneration);
            }
            let digest = reliability_mark_digest(mark);
            if let Some(existing) = self.official_mark_replay.get(&mark.event_id) {
                if existing != &digest {
                    return Err(CoreError::ConflictingReplay);
                }
                continue;
            }
            if let Some(existing) = batch_events.insert(mark.event_id.as_str(), digest)
                && existing != digest
            {
                return Err(CoreError::ConflictingReplay);
            }
            if self
                .header
                .last_cut_ns
                .is_some_and(|prior_cut| mark.admission_ns <= prior_cut)
            {
                return Err(CoreError::InvalidCut);
            }
            if !batch_forecasts.insert(mark.forecast_id.as_str()) {
                return Err(CoreError::ConflictingReplay);
            }
            if self.consumed_reliability.contains(&mark.forecast_id) {
                return Err(CoreError::ConflictingReplay);
            }
            let record = self
                .pending_reliability
                .get(&mark.forecast_id)
                .ok_or(CoreError::MissingMandatoryTruth)?;
            if record.forecast.forecast_id != forecast_id(&record.forecast)
                || record.forecast.source_id != mark.source_id
                || record.forecast.generation != mark.generation
                || record.forecast.birth_ns >= cut.cut_ns
                || mark.event_ns < record.forecast.maturity_ns
                || mark.admission_ns <= record.forecast.admission_ns
            {
                return Err(CoreError::ConflictingReplay);
            }
            let source = self
                .sources
                .get(&mark.source_id)
                .ok_or(CoreError::MissingMandatoryTruth)?;
            if source.event.admission_ns > mark.admission_ns {
                return Err(CoreError::InvalidCut);
            }
            new_count = new_count.saturating_add(1);
        }
        if new_count > MAX_RELIABILITY_MATURITIES_PER_CUT
            || self.official_mark_replay.len().saturating_add(new_count) > RELIABILITY_RING_CAPACITY
            || self.consumed_reliability.len().saturating_add(new_count) > RELIABILITY_RING_CAPACITY
        {
            return Err(CoreError::CapacityExceeded);
        }

        for mark in ordered {
            let digest = reliability_mark_digest(&mark);
            if self.official_mark_replay.contains_key(&mark.event_id) {
                continue;
            }
            let record = self
                .pending_reliability
                .remove(&mark.forecast_id)
                .ok_or(CoreError::MissingMandatoryTruth)?;
            let source = self
                .sources
                .get_mut(&mark.source_id)
                .ok_or(CoreError::MissingMandatoryTruth)?;
            let sigma = robust_sigma(&source.ring);
            let error = record.forecast.predicted_innovation - mark.realized_innovation;
            let dt = seconds(
                mark.admission_ns
                    .saturating_sub(source.reliability_update_ns),
            )
            .max(1e-6);
            let retention = (-dt / 30.0).exp();
            let quality = (-(error.powi(2) / (2.0 * sigma.powi(2))).min(16.0)).exp();
            source.adaptive_reliability = (retention * source.adaptive_reliability
                + (1.0 - retention) * quality)
                .clamp(0.0, 1.0);
            source.reliability_update_ns = mark.admission_ns;
            self.official_mark_replay.insert(mark.event_id, digest);
            if !self.consumed_reliability.insert(mark.forecast_id) {
                return Err(CoreError::ConflictingReplay);
            }
        }
        Ok(())
    }

    fn emit_reliability_forecasts(
        &mut self,
        source_ids: &BTreeSet<String>,
        cut: CausalCut,
    ) -> Result<Vec<ReliabilityForecast>, CoreError> {
        if self
            .pending_reliability
            .len()
            .saturating_add(source_ids.len())
            > RELIABILITY_RING_CAPACITY
        {
            return Err(CoreError::CapacityExceeded);
        }
        let mut emitted = Vec::with_capacity(source_ids.len());
        for source_id in source_ids {
            let source = self
                .sources
                .get(source_id)
                .ok_or(CoreError::MissingMandatoryTruth)?;
            let predicted_innovation = source.event.innovation - source.basis;
            let mut parent_hasher = Sha256::new();
            parent_hasher.update(b"FUSION-RELIABILITY-PARENT-v1\0");
            for value in [&source.event.source_id, &source.event.event_id] {
                parent_hasher.update((value.len() as u64).to_be_bytes());
                parent_hasher.update(value.as_bytes());
            }
            parent_hasher.update(source.event.sequence.to_be_bytes());
            parent_hasher.update(source.event.admission_ns.to_be_bytes());
            parent_hasher.update(source.event.payload_digest);
            parent_hasher.update(source.basis.to_bits().to_be_bytes());
            parent_hasher.update(source.adaptive_reliability.to_bits().to_be_bytes());
            let parent_digest: [u8; 32] = parent_hasher.finalize().into();
            let mut forecast = ReliabilityForecast {
                forecast_id: String::new(),
                source_id: source_id.clone(),
                generation: cut.generation,
                birth_ns: cut.cut_ns,
                admission_ns: cut.cut_ns,
                predicted_innovation,
                maturity_ns: cut.cut_ns.saturating_add(1_000_000_000),
                parent_digest,
            };
            forecast.forecast_id = forecast_id(&forecast);
            if self.pending_reliability.contains_key(&forecast.forecast_id)
                || self.consumed_reliability.contains(&forecast.forecast_id)
            {
                return Err(CoreError::ConflictingReplay);
            }
            self.pending_reliability.insert(
                forecast.forecast_id.clone(),
                ReliabilityRecord {
                    forecast: forecast.clone(),
                },
            );
            emitted.push(forecast);
        }
        Ok(emitted)
    }

    fn expire_relays(&mut self, now_ns: u64) {
        while let Some(key) = self.relay_order.front() {
            let Some(owner) = self.relay_owners.get(key) else {
                self.relay_order.pop_front();
                continue;
            };
            if now_ns < owner.first_admission_ns.saturating_add(RELAY_TTL_NS) {
                break;
            }
            let key = self
                .relay_order
                .pop_front()
                .expect("front entry was present");
            self.relay_owners.remove(&key);
        }
    }

    fn reset_generation(&mut self) {
        self.sources.clear();
        self.relay_owners.clear();
        self.relay_order.clear();
        self.source_cursors.clear();
        self.event_replay.clear();
        self.mean = [0.0; FAMILY_COUNT];
        self.covariance = [[0.0; FAMILY_COUNT]; FAMILY_COUNT];
        for (index, row) in self.covariance.iter_mut().enumerate() {
            row[index] = 1e-4;
        }
        self.response.reset();
        self.pending_reliability.clear();
        self.official_mark_replay.clear();
        self.consumed_reliability.clear();
    }
}

#[derive(Debug, Clone)]
pub struct SourceView {
    pub source_id: String,
    pub value: f64,
    pub sigma: f64,
    pub reliability: f64,
}

fn forecast_id(forecast: &ReliabilityForecast) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"FUSION-RELIABILITY-FORECAST-v1\0");
    hasher.update((forecast.source_id.len() as u64).to_be_bytes());
    hasher.update(forecast.source_id.as_bytes());
    hasher.update(forecast.generation.to_be_bytes());
    hasher.update(forecast.birth_ns.to_be_bytes());
    hasher.update(forecast.admission_ns.to_be_bytes());
    hasher.update(forecast.predicted_innovation.to_bits().to_be_bytes());
    hasher.update(forecast.maturity_ns.to_be_bytes());
    hasher.update(forecast.parent_digest);
    hex_digest(&hasher.finalize())
}

fn reliability_mark_digest(mark: &OfficialReliabilityMark) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"FUSION-OFFICIAL-MARK-v1\0");
    for value in [&mark.event_id, &mark.forecast_id, &mark.source_id] {
        hasher.update((value.len() as u64).to_be_bytes());
        hasher.update(value.as_bytes());
    }
    hasher.update(mark.generation.to_be_bytes());
    hasher.update(mark.event_ns.to_be_bytes());
    hasher.update(mark.admission_ns.to_be_bytes());
    hasher.update(mark.realized_innovation.to_bits().to_be_bytes());
    hasher.update(mark.payload_digest);
    hasher.finalize().into()
}

fn hex_digest(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(HEX[usize::from(byte >> 4)]));
        output.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    output
}

pub fn project_capped_simplex(raw: &[f64], caps: &[f64]) -> Result<Vec<f64>, CoreError> {
    if raw.is_empty()
        || raw.len() != caps.len()
        || raw.iter().any(|value| !value.is_finite() || *value < 0.0)
        || caps.iter().any(|value| !value.is_finite() || *value <= 0.0)
        || caps.iter().sum::<f64>() < 1.0 - 1e-12
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    let mut low = raw
        .iter()
        .zip(caps)
        .map(|(value, cap)| value - cap)
        .fold(f64::INFINITY, f64::min)
        - 1.0;
    let mut high = raw.iter().copied().fold(f64::NEG_INFINITY, f64::max) + 1.0;
    for _ in 0..96 {
        let theta = f64::midpoint(low, high);
        let total = raw
            .iter()
            .zip(caps)
            .map(|(value, cap)| (value - theta).max(0.0).min(*cap))
            .sum::<f64>();
        if total > 1.0 {
            low = theta;
        } else {
            high = theta;
        }
    }
    let mut values: Vec<f64> = raw
        .iter()
        .zip(caps)
        .map(|(value, cap)| (value - high).max(0.0).min(*cap))
        .collect();
    let mut residue = 1.0 - values.iter().sum::<f64>();
    for (value, cap) in values.iter_mut().zip(caps) {
        let addition = (*cap - *value).min(residue.max(0.0));
        *value += addition;
        residue -= addition;
    }
    if (values.iter().sum::<f64>() - 1.0).abs() > 1e-10 {
        return Err(CoreError::InvalidNumericDomain);
    }
    Ok(values)
}

pub fn robust_family_location(
    views: &[SourceView],
) -> Result<(f64, SourceWeights, f64), CoreError> {
    if views.is_empty()
        || views.iter().any(|view| {
            view.sigma <= 0.0
                || view.reliability <= 0.0
                || !view.value.is_finite()
                || !view.sigma.is_finite()
                || !view.reliability.is_finite()
        })
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    let mut rows = views.to_vec();
    rows.sort_by(|left, right| left.source_id.cmp(&right.source_id));
    let mut by_value = rows.clone();
    by_value.sort_by(|left, right| {
        left.value
            .total_cmp(&right.value)
            .then_with(|| left.source_id.cmp(&right.source_id))
    });
    let threshold = by_value.iter().map(|row| row.reliability).sum::<f64>() / 2.0;
    let mut cumulative = 0.0;
    let mut location = by_value.last().map_or(0.0, |row| row.value);
    for row in &by_value {
        cumulative += row.reliability;
        if cumulative >= threshold {
            location = row.value;
            break;
        }
    }
    let mut weights = vec![1.0 / rows.len() as f64; rows.len()];
    for _ in 0..8 {
        let raw: Vec<f64> = rows
            .iter()
            .map(|row| {
                let z = (row.value - location) / row.sigma;
                let huber = (1.5 / z.abs().max(1e-12)).min(1.0);
                row.reliability / row.sigma.powi(2) * huber
            })
            .collect();
        let total = raw.iter().sum::<f64>();
        if total <= 0.0 {
            return Err(CoreError::InvalidNumericDomain);
        }
        let normalized: Vec<f64> = raw.iter().map(|value| value / total).collect();
        weights = if rows.len() >= 4 {
            project_capped_simplex(&normalized, &vec![0.35; rows.len()])?
        } else {
            normalized
        };
        location = weights
            .iter()
            .zip(&rows)
            .map(|(weight, row)| weight * row.value)
            .sum();
    }
    let disagreement = weights
        .iter()
        .zip(&rows)
        .map(|(weight, row)| weight * (row.value - location).powi(2))
        .sum::<f64>()
        .max(0.0)
        .sqrt();
    Ok((
        location,
        rows.iter()
            .zip(weights)
            .map(|(row, weight)| (row.source_id.clone(), weight))
            .collect(),
        disagreement,
    ))
}

fn robust_sigma(ring: &VecDeque<(f64, String)>) -> f64 {
    if ring.is_empty() {
        return 1e-8;
    }
    let mut values: Vec<f64> = ring.iter().map(|row| row.0).collect();
    let center = median(&mut values);
    let mut deviations: Vec<f64> = values.iter().map(|value| (value - center).abs()).collect();
    (1.4826 * median(&mut deviations)).max(1e-8)
}

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    if values.len().is_multiple_of(2) {
        f64::midpoint(values[middle - 1], values[middle])
    } else {
        values[middle]
    }
}

fn fusion_forecast(
    horizon: f64,
    rho: f64,
    fair_log_odds: f64,
    book_log_odds: f64,
    basis: [f64; 4],
    family_variance: f64,
    disagreement: f64,
) -> FusionForecast {
    let kernel = basis
        .iter()
        .zip(super::RESPONSE_DECAYS)
        .map(|(value, decay)| 0.25 * (1.0 - (-decay * horizon).exp()) * value)
        .sum::<f64>();
    let delta = rho * (fair_log_odds - book_log_odds) + kernel;
    let probability_yes = sigmoid(book_log_odds + delta);
    let gain = 0.50 * rho
        + super::RESPONSE_DECAYS
            .iter()
            .map(|decay| 0.25 * (1.0 - (-decay * horizon).exp()))
            .sum::<f64>();
    let variance = gain.powi(2) * family_variance + 0.25 * disagreement.powi(2);
    FusionForecast {
        horizon_seconds: horizon,
        delta_log_odds: delta,
        probability_yes,
        probability_no: sigmoid(-book_log_odds - delta),
        uncertainty_per_contract: (probability_yes
            * (1.0 - probability_yes)
            * variance.max(0.0).sqrt())
        .clamp(0.001, 0.25),
    }
}
