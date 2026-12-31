use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
};

use sha2::{Digest, Sha256};

use super::{CausalCut, CoreError, OwnerHeader, finite, jacobi_eigenclip, seconds, sigmoid};

pub const CONTINUOUS_DIMENSION: usize = 12;
pub const MAX_BRANCHES: usize = 32;
const RESAMPLE_THRESHOLD: f64 = 16.0;

type Vector = [f64; CONTINUOUS_DIMENSION];
type Matrix = [[f64; CONTINUOUS_DIMENSION]; CONTINUOUS_DIMENSION];

const PROCESS_VARIANCE: Vector = [
    1e-6, 1e-6, 1e-6, 1e-5, 1e-4, 1e-4, 1e-4, 1e-3, 1e-5, 1e-5, 1e-4, 1e-4,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Commitment {
    SlotStart,
    Processed,
    Confirmed,
    Rooted,
    Dead,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HybridEventKind {
    PoolTickCross,
    SlotStart,
    Processed,
    Confirmed,
    Rooted,
    Dead,
    ConflictEnter,
    ConflictExit,
    OraclePublish,
    KalshiGeneration,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HybridEvent {
    pub event_id: String,
    pub generation: u64,
    pub kind: HybridEventKind,
    pub event_ns: u64,
    pub admission_ns: u64,
    pub branch_id: Option<String>,
    pub value: f64,
    pub fork_probability: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeasurementKind {
    NativePrice,
    CexPrice,
    CfPrice,
    KalshiLogOdds,
    NativeVelocity,
    CexVelocity,
    CfVelocity,
    KalshiVelocity,
    NativeCexBasis,
    CexCfBasis,
    FastResponse,
    SlowResponse,
}

impl MeasurementKind {
    const fn index(self) -> usize {
        match self {
            Self::NativePrice => 0,
            Self::CexPrice => 1,
            Self::CfPrice => 2,
            Self::KalshiLogOdds => 3,
            Self::NativeVelocity => 4,
            Self::CexVelocity => 5,
            Self::CfVelocity => 6,
            Self::KalshiVelocity => 7,
            Self::NativeCexBasis => 8,
            Self::CexCfBasis => 9,
            Self::FastResponse => 10,
            Self::SlowResponse => 11,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScalarMeasurement {
    pub measurement_id: String,
    pub generation: u64,
    pub kind: MeasurementKind,
    pub value: f64,
    pub reported_variance: f64,
    pub clock_variance: f64,
    pub sheaf_variance: f64,
    pub basis_variance: f64,
    pub admission_ns: u64,
    pub branch_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HazardOutcome {
    Survive,
    Included,
    Failed,
    Dropped,
    Dead,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NativeIntent {
    pub standardized_priority_fee: f64,
    pub account_conflict: bool,
    pub leader_reliability: f64,
    pub congestion: f64,
    pub observed_outcome: HazardOutcome,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BranchSeed {
    pub branch_id: String,
    pub probability: f64,
    pub mean: Vector,
    pub covariance_diagonal: Vector,
    pub commitment: Commitment,
    pub conflict: bool,
    pub leader_id: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HybridPrimitives {
    pub cut: CausalCut,
    pub branch_seeds: Vec<BranchSeed>,
    pub events: Vec<HybridEvent>,
    pub measurements: Vec<ScalarMeasurement>,
    pub native: NativeIntent,
    pub dependency_versions: Vec<(String, u64)>,
    pub efficient_yes_log_odds: f64,
    pub yes_spread: f64,
    pub no_spread: f64,
    pub quantity: f64,
    pub mandatory_branch_truth_valid: bool,
    pub book_admission_ns: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BranchState {
    pub branch_id: String,
    pub probability: f64,
    pub mean: Vector,
    pub covariance: Matrix,
    pub commitment: Commitment,
    pub conflict: bool,
    pub leader_id: String,
    pub slot_phase: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HazardRates {
    pub inclusion: f64,
    pub fail: f64,
    pub drop: f64,
    pub dead: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HybridForecast {
    pub horizon_seconds: f64,
    pub probability_yes: f64,
    pub probability_no: f64,
    pub bid_yes: f64,
    pub bid_no: f64,
    pub uncertainty_per_contract: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HybridOutput {
    pub header: OwnerHeader,
    pub branches: Vec<BranchState>,
    pub hazard_rates: Vec<(String, HazardRates)>,
    pub forecasts: [HybridForecast; 3],
    pub discarded_probability_mass: f64,
    pub resampled: bool,
}

#[derive(Debug, Clone, Default)]
pub struct SolSlotCore {
    header: OwnerHeader,
    branches: Vec<BranchState>,
    consumed_events: BTreeMap<String, [u8; 32]>,
    consumed_measurements: BTreeMap<String, [u8; 32]>,
    discarded_probability_mass: f64,
}

#[derive(Debug, Clone, Copy)]
enum TimelineRow<'a> {
    Event(&'a HybridEvent),
    Measurement(&'a ScalarMeasurement),
}

impl TimelineRow<'_> {
    const fn admission_ns(&self) -> u64 {
        match self {
            Self::Event(event) => event.admission_ns,
            Self::Measurement(measurement) => measurement.admission_ns,
        }
    }

    const fn rank(&self) -> u8 {
        match self {
            Self::Event(_) => 0,
            Self::Measurement(_) => 1,
        }
    }

    const fn event_ns(&self) -> u64 {
        match self {
            Self::Event(event) => event.event_ns,
            Self::Measurement(measurement) => measurement.admission_ns,
        }
    }

    fn identity(&self) -> &str {
        match self {
            Self::Event(event) => &event.event_id,
            Self::Measurement(measurement) => &measurement.measurement_id,
        }
    }

    fn cmp_key(&self, other: &Self) -> Ordering {
        self.admission_ns()
            .cmp(&other.admission_ns())
            .then_with(|| self.rank().cmp(&other.rank()))
            .then_with(|| self.event_ns().cmp(&other.event_ns()))
            .then_with(|| self.identity().cmp(other.identity()))
    }
}

impl SolSlotCore {
    #[must_use]
    pub(crate) fn needs_branch_seed(&self) -> bool {
        self.branches.is_empty()
    }

    pub fn advance(&mut self, primitives: &HybridPrimitives) -> Result<HybridOutput, CoreError> {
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

    fn advance_valid(&mut self, primitives: &HybridPrimitives) -> Result<HybridOutput, CoreError> {
        if self.branches.is_empty() {
            self.branches = initialize_branches(&primitives.branch_seeds)?;
        } else if !primitives.branch_seeds.is_empty() {
            validate_seed_replay(&self.branches, &primitives.branch_seeds)?;
        }
        let elapsed = self
            .header
            .last_cut_ns
            .map_or(0.0, |prior| seconds(primitives.cut.cut_ns - prior));
        let mut resampled = self.apply_timeline(primitives)?;
        let hazard_rates = self.apply_hazard_likelihoods(&primitives.native, elapsed.max(1e-9))?;
        self.remove_terminal_dead()?;
        normalize_branches(&mut self.branches)?;

        let effective = effective_sample_size(&self.branches);
        if self.header.last_cut_ns.is_some()
            && self.branches.len() > 1
            && effective < RESAMPLE_THRESHOLD
        {
            let offset = canonical_resampling_offset(
                primitives.cut.generation,
                &primitives.dependency_versions,
                primitives.cut.cut_ns,
                self.branches.len(),
            )?;
            self.branches = systematic_resample(&self.branches, offset)?;
            resampled = true;
        }
        let forecasts = branch_forecasts(
            &self.branches,
            primitives.efficient_yes_log_odds,
            primitives.yes_spread,
            primitives.no_spread,
            primitives.quantity,
            self.discarded_probability_mass,
        )?;
        self.header
            .commit(primitives.cut, primitives.mandatory_branch_truth_valid);
        Ok(HybridOutput {
            header: self.header,
            branches: self.branches.clone(),
            hazard_rates,
            forecasts,
            discarded_probability_mass: self.discarded_probability_mass,
            resampled,
        })
    }

    fn apply_timeline(&mut self, primitives: &HybridPrimitives) -> Result<bool, CoreError> {
        let mut rows = Vec::with_capacity(primitives.events.len() + primitives.measurements.len());
        let mut new_events = BTreeMap::new();
        let mut new_measurements = BTreeMap::new();
        let prior_cut = self.header.last_cut_ns;

        for event in &primitives.events {
            let digest = event_digest(event);
            if let Some(existing) = self.consumed_events.get(&event.event_id) {
                if existing != &digest {
                    return Err(CoreError::ConflictingReplay);
                }
                continue;
            }
            if let Some(existing) = new_events.insert(event.event_id.as_str(), digest) {
                if existing != digest {
                    return Err(CoreError::ConflictingReplay);
                }
                continue;
            }
            if prior_cut.is_some_and(|cut| event.admission_ns <= cut) {
                return Err(CoreError::InvalidCut);
            }
            rows.push(TimelineRow::Event(event));
        }
        for measurement in &primitives.measurements {
            let digest = measurement_digest(measurement);
            if let Some(existing) = self.consumed_measurements.get(&measurement.measurement_id) {
                if existing != &digest {
                    return Err(CoreError::ConflictingReplay);
                }
                continue;
            }
            if let Some(existing) =
                new_measurements.insert(measurement.measurement_id.as_str(), digest)
            {
                if existing != digest {
                    return Err(CoreError::ConflictingReplay);
                }
                continue;
            }
            if prior_cut.is_some_and(|cut| measurement.admission_ns <= cut) {
                return Err(CoreError::InvalidCut);
            }
            rows.push(TimelineRow::Measurement(measurement));
        }
        if self.consumed_events.len().saturating_add(new_events.len()) > 4_096
            || self
                .consumed_measurements
                .len()
                .saturating_add(new_measurements.len())
                > 4_096
        {
            return Err(CoreError::CapacityExceeded);
        }
        rows.sort_by(TimelineRow::cmp_key);

        let mut cursor_ns = prior_cut.unwrap_or_else(|| {
            rows.first()
                .map_or(primitives.cut.cut_ns, TimelineRow::admission_ns)
        });
        let mut resampled = false;
        for row in rows {
            let admission_ns = row.admission_ns();
            self.transition_between(cursor_ns, admission_ns)?;
            match row {
                TimelineRow::Event(event) => {
                    resampled |= self.apply_one_event(event, primitives)?;
                }
                TimelineRow::Measurement(measurement) => {
                    self.apply_one_measurement(measurement)?;
                }
            }
            cursor_ns = admission_ns;
        }
        self.transition_between(cursor_ns, primitives.cut.cut_ns)?;
        Ok(resampled)
    }

    fn transition_between(&mut self, from_ns: u64, to_ns: u64) -> Result<(), CoreError> {
        if to_ns < from_ns {
            return Err(CoreError::InvalidCut);
        }
        if to_ns == from_ns {
            return Ok(());
        }
        let elapsed = seconds(to_ns - from_ns);
        for branch in &mut self.branches {
            free_transition(branch, elapsed)?;
        }
        Ok(())
    }

    fn apply_one_event(
        &mut self,
        event: &HybridEvent,
        primitives: &HybridPrimitives,
    ) -> Result<bool, CoreError> {
        let resampled = if let Some(fork_probability) = event.fork_probability {
            self.fork_event(event, fork_probability, primitives)?
        } else {
            let mut matched = false;
            for branch in &mut self.branches {
                if event
                    .branch_id
                    .as_ref()
                    .is_none_or(|id| id == &branch.branch_id)
                {
                    matched = true;
                    let likelihood = apply_event(branch, event)?;
                    branch.probability *= likelihood.max(1e-300);
                }
            }
            if !matched {
                return Err(CoreError::MissingMandatoryTruth);
            }
            false
        };
        normalize_branches(&mut self.branches)?;
        self.remove_terminal_dead()?;
        normalize_branches(&mut self.branches)?;
        self.consumed_events
            .insert(event.event_id.clone(), event_digest(event));
        Ok(resampled)
    }

    fn fork_event(
        &mut self,
        event: &HybridEvent,
        fork_probability: f64,
        primitives: &HybridPrimitives,
    ) -> Result<bool, CoreError> {
        if !(0.0..=1.0).contains(&fork_probability) {
            return Err(CoreError::InvalidNumericDomain);
        }
        let targets: Vec<usize> = self
            .branches
            .iter()
            .enumerate()
            .filter(|(_, branch)| {
                event
                    .branch_id
                    .as_ref()
                    .is_none_or(|id| id == &branch.branch_id)
            })
            .map(|(index, _)| index)
            .collect();
        if targets.is_empty() {
            return Err(CoreError::MissingMandatoryTruth);
        }
        let mut forks = Vec::with_capacity(targets.len());
        for index in targets {
            let mut applied = self.branches[index].clone();
            let original_probability = applied.probability;
            applied.branch_id = format!("{}:{}", applied.branch_id, event.event_id);
            applied.probability = original_probability * fork_probability;
            let likelihood = apply_event(&mut applied, event)?;
            applied.probability *= likelihood.max(1e-300);
            self.branches[index].probability = original_probability * (1.0 - fork_probability);
            forks.push(applied);
        }
        self.branches.extend(forks);
        self.branches
            .sort_by(|left, right| left.branch_id.cmp(&right.branch_id));
        if self.branches.len() > MAX_BRANCHES {
            normalize_branches(&mut self.branches)?;
            let offset = canonical_resampling_offset(
                primitives.cut.generation,
                &primitives.dependency_versions,
                primitives.cut.cut_ns,
                MAX_BRANCHES,
            )?;
            self.branches = systematic_resample_to(&self.branches, MAX_BRANCHES, offset)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn apply_one_measurement(&mut self, measurement: &ScalarMeasurement) -> Result<(), CoreError> {
        let mut likelihoods = Vec::with_capacity(self.branches.len());
        let mut matched = false;
        for branch in &mut self.branches {
            if measurement
                .branch_id
                .as_ref()
                .is_none_or(|id| id == &branch.branch_id)
            {
                matched = true;
                likelihoods.push(joseph_measurement_update(branch, measurement)?);
            } else {
                likelihoods.push(1.0);
            }
        }
        if !matched {
            return Err(CoreError::MissingMandatoryTruth);
        }
        for (branch, likelihood) in self.branches.iter_mut().zip(likelihoods) {
            branch.probability *= likelihood.max(1e-300);
        }
        normalize_branches(&mut self.branches)?;
        self.consumed_measurements.insert(
            measurement.measurement_id.clone(),
            measurement_digest(measurement),
        );
        Ok(())
    }

    fn apply_hazard_likelihoods(
        &mut self,
        native: &NativeIntent,
        elapsed: f64,
    ) -> Result<Vec<(String, HazardRates)>, CoreError> {
        let mut rows = Vec::with_capacity(self.branches.len());
        for branch in &mut self.branches {
            let rates = hazard_rates(native, branch)?;
            let likelihood = competing_risk_likelihood(rates, native.observed_outcome, elapsed);
            branch.probability *= likelihood.max(1e-300);
            rows.push((branch.branch_id.clone(), rates));
        }
        normalize_branches(&mut self.branches)?;
        Ok(rows)
    }

    fn remove_terminal_dead(&mut self) -> Result<(), CoreError> {
        let dead_mass = self
            .branches
            .iter()
            .filter(|branch| branch.commitment == Commitment::Dead)
            .map(|branch| branch.probability)
            .sum::<f64>();
        self.discarded_probability_mass = dead_mass.mul_add(
            1.0 - self.discarded_probability_mass,
            self.discarded_probability_mass,
        );
        self.branches
            .retain(|branch| branch.commitment != Commitment::Dead);
        if self.branches.is_empty() {
            return Err(CoreError::MissingMandatoryTruth);
        }
        Ok(())
    }

    fn reset(&mut self) {
        self.branches.clear();
        self.consumed_events.clear();
        self.consumed_measurements.clear();
        self.discarded_probability_mass = 0.0;
    }
}

fn initialize_branches(seeds: &[BranchSeed]) -> Result<Vec<BranchState>, CoreError> {
    if seeds.is_empty() || seeds.len() > MAX_BRANCHES {
        return Err(CoreError::CapacityExceeded);
    }
    let mut ids = BTreeSet::new();
    let mut branches = Vec::with_capacity(seeds.len());
    for seed in seeds {
        finite(&seed.mean)?;
        finite(&seed.covariance_diagonal)?;
        if seed.branch_id.is_empty()
            || !ids.insert(seed.branch_id.clone())
            || seed.probability < 0.0
            || !seed.probability.is_finite()
            || seed
                .covariance_diagonal
                .iter()
                .any(|value| !(1e-10..=16.0).contains(value))
        {
            return Err(CoreError::InvalidCovariance);
        }
        let mut covariance = [[0.0; CONTINUOUS_DIMENSION]; CONTINUOUS_DIMENSION];
        for (index, value) in seed.covariance_diagonal.iter().enumerate() {
            covariance[index][index] = *value;
        }
        branches.push(BranchState {
            branch_id: seed.branch_id.clone(),
            probability: seed.probability,
            mean: seed.mean,
            covariance,
            commitment: seed.commitment,
            conflict: seed.conflict,
            leader_id: seed.leader_id.clone(),
            slot_phase: 0.0,
        });
    }
    normalize_branches(&mut branches)?;
    Ok(branches)
}

fn validate_seed_replay(branches: &[BranchState], seeds: &[BranchSeed]) -> Result<(), CoreError> {
    if branches.len() != seeds.len() {
        return Err(CoreError::ConflictingReplay);
    }
    for seed in seeds {
        let Some(branch) = branches
            .iter()
            .find(|branch| branch.branch_id == seed.branch_id)
        else {
            return Err(CoreError::ConflictingReplay);
        };
        if branch.commitment != seed.commitment
            || branch.conflict != seed.conflict
            || branch.leader_id != seed.leader_id
        {
            return Err(CoreError::ConflictingReplay);
        }
    }
    Ok(())
}

fn free_transition(branch: &mut BranchState, elapsed: f64) -> Result<(), CoreError> {
    finite(&[elapsed])?;
    if elapsed <= 0.0 {
        return Err(CoreError::InvalidCut);
    }
    let velocity_decay = (-elapsed).exp();
    let mut transition = identity_matrix();
    for (price, velocity) in [(0, 4), (1, 5), (2, 6), (3, 7)] {
        branch.mean[price] += elapsed * branch.mean[velocity];
        branch.mean[velocity] *= velocity_decay;
        transition[price][velocity] = elapsed;
        transition[velocity][velocity] = velocity_decay;
    }
    let basis_decay = (-elapsed / 5.0).exp();
    branch.mean[8] *= basis_decay;
    branch.mean[9] *= basis_decay;
    transition[8][8] = basis_decay;
    transition[9][9] = basis_decay;
    let fast_decay = (-12.0 * elapsed).exp();
    let slow_decay = (-1.5 * elapsed).exp();
    branch.mean[10] *= fast_decay;
    branch.mean[11] *= slow_decay;
    transition[10][10] = fast_decay;
    transition[11][11] = slow_decay;
    branch.slot_phase = (branch.slot_phase + elapsed / 0.4).fract();

    let first = matrix_multiply(&transition, &branch.covariance);
    branch.covariance = matrix_multiply(&first, &transpose(&transition));
    for (index, variance) in PROCESS_VARIANCE.iter().enumerate() {
        branch.covariance[index][index] += variance * elapsed;
    }
    branch.covariance = jacobi_eigenclip(branch.covariance, 1e-10, 16.0)?;
    Ok(())
}

fn apply_event(branch: &mut BranchState, event: &HybridEvent) -> Result<f64, CoreError> {
    finite(&[event.value])?;
    let mut likelihood = 1.0;
    match event.kind {
        HybridEventKind::PoolTickCross => apply_pool_saltation(branch)?,
        HybridEventKind::SlotStart => {
            branch.commitment = Commitment::SlotStart;
            branch.slot_phase = 0.0;
            if !event.value.is_finite() {
                return Err(CoreError::InvalidNumericDomain);
            }
        }
        HybridEventKind::Processed => branch.commitment = Commitment::Processed,
        HybridEventKind::Confirmed => branch.commitment = Commitment::Confirmed,
        HybridEventKind::Rooted => branch.commitment = Commitment::Rooted,
        HybridEventKind::Dead => branch.commitment = Commitment::Dead,
        HybridEventKind::ConflictEnter => {
            branch.conflict = true;
            scale_covariance_block(&mut branch.covariance, 1.5)?;
        }
        HybridEventKind::ConflictExit => {
            branch.conflict = false;
            scale_covariance_block(&mut branch.covariance, 0.9)?;
        }
        HybridEventKind::OraclePublish => {
            let measurement = ScalarMeasurement {
                measurement_id: event.event_id.clone(),
                generation: event.generation,
                kind: MeasurementKind::CfPrice,
                value: event.value,
                reported_variance: 1e-8,
                clock_variance: 0.0,
                sheaf_variance: 0.0,
                basis_variance: 0.0,
                admission_ns: event.admission_ns,
                branch_id: event.branch_id.clone(),
            };
            likelihood = joseph_measurement_update(branch, &measurement)?;
        }
        HybridEventKind::KalshiGeneration => {
            branch.mean[3] = event.value;
            branch.mean[7] = 0.0;
            branch.mean[10] = 0.0;
            branch.mean[11] = 0.0;
            for row in 0..CONTINUOUS_DIMENSION {
                for column in [3, 7, 10, 11] {
                    branch.covariance[column][row] = 0.0;
                    branch.covariance[row][column] = 0.0;
                }
            }
            for index in [3, 7, 10, 11] {
                branch.covariance[index][index] = 1e-10;
            }
        }
    }
    Ok(likelihood)
}

fn apply_pool_saltation(branch: &mut BranchState) -> Result<(), CoreError> {
    let raw_rate = branch.mean[4];
    let denominator = if raw_rate.abs() < 1e-6 {
        if raw_rate < 0.0 { -1e-6 } else { 1e-6 }
    } else {
        raw_rate
    };
    let prior_velocity = branch.mean[4];
    branch.mean[4] *= 0.75;
    branch.mean[8] = branch.mean[0] - branch.mean[1];
    let saltation =
        one_dimensional_saltation(1.0, prior_velocity, branch.mean[4], 1.0, denominator)?;
    let mut transform = identity_matrix();
    transform[0][0] = saltation;
    transform[4][4] = 0.75;
    transform[8].fill(0.0);
    transform[8][0] = 1.0;
    transform[8][1] = -1.0;
    branch.covariance = covariance_transform(&transform, &branch.covariance)?;
    if raw_rate.abs() < 1e-6 {
        branch.covariance[0][0] =
            (branch.covariance[0][0] + (1e-6 - raw_rate.abs()).min(0.25)).min(16.0);
    }
    Ok(())
}

pub fn one_dimensional_saltation(
    reset_derivative: f64,
    field_before: f64,
    field_after: f64,
    normal: f64,
    denominator: f64,
) -> Result<f64, CoreError> {
    finite(&[
        reset_derivative,
        field_before,
        field_after,
        normal,
        denominator,
    ])?;
    if denominator.abs() < 1e-15 {
        return Err(CoreError::InvalidNumericDomain);
    }
    Ok(reset_derivative + (field_after - reset_derivative * field_before) * normal / denominator)
}

pub fn hazard_rates(native: &NativeIntent, branch: &BranchState) -> Result<HazardRates, CoreError> {
    finite(&[
        native.standardized_priority_fee,
        native.leader_reliability,
        native.congestion,
    ])?;
    if !(0.0..=1.0).contains(&native.leader_reliability) {
        return Err(CoreError::InvalidNumericDomain);
    }
    let features = [
        native.standardized_priority_fee,
        if native.account_conflict || branch.conflict {
            -1.0
        } else {
            0.0
        },
        native.leader_reliability,
        -native.congestion,
    ];
    Ok(HazardRates {
        inclusion: hazard(2.0, [0.35, 0.80, 0.50, 0.40], features),
        fail: hazard(0.25, [-0.10, 0.60, -0.40, 0.50], features),
        drop: hazard(0.10, [-0.20, 0.40, -0.30, 0.60], features),
        dead: hazard(0.05, [0.0, 0.20, -0.50, 0.20], features),
    })
}

fn hazard(base: f64, beta: [f64; 4], features: [f64; 4]) -> f64 {
    let linear = beta
        .iter()
        .zip(features)
        .map(|(coefficient, feature)| coefficient * feature)
        .sum::<f64>()
        .clamp(-8.0, 8.0);
    base * softplus(linear) / softplus(0.0)
}

fn softplus(value: f64) -> f64 {
    if value > 30.0 {
        value
    } else {
        value.exp().ln_1p()
    }
}

#[must_use]
pub fn competing_risk_likelihood(rates: HazardRates, outcome: HazardOutcome, elapsed: f64) -> f64 {
    let total = rates.inclusion + rates.fail + rates.drop + rates.dead;
    let survival = (-total * elapsed).exp();
    match outcome {
        HazardOutcome::Survive => survival,
        HazardOutcome::Included => rates.inclusion / total * (1.0 - survival),
        HazardOutcome::Failed => rates.fail / total * (1.0 - survival),
        HazardOutcome::Dropped => rates.drop / total * (1.0 - survival),
        HazardOutcome::Dead => rates.dead / total * (1.0 - survival),
    }
}

pub fn normalized_posterior<const N: usize>(
    prior: [f64; N],
    likelihoods: [f64; N],
) -> Result<[f64; N], CoreError> {
    finite(&prior)?;
    finite(&likelihoods)?;
    if prior.iter().chain(&likelihoods).any(|value| *value < 0.0) {
        return Err(CoreError::InvalidNumericDomain);
    }
    let normalization = prior
        .iter()
        .zip(likelihoods)
        .map(|(probability, likelihood)| probability * likelihood)
        .sum::<f64>();
    if normalization <= 0.0 {
        return Err(CoreError::MissingMandatoryTruth);
    }
    Ok(std::array::from_fn(|index| {
        prior[index] * likelihoods[index] / normalization
    }))
}

fn joseph_measurement_update(
    branch: &mut BranchState,
    measurement: &ScalarMeasurement,
) -> Result<f64, CoreError> {
    finite(&[
        measurement.value,
        measurement.reported_variance,
        measurement.clock_variance,
        measurement.sheaf_variance,
        measurement.basis_variance,
    ])?;
    let index = measurement.kind.index();
    let variance = (measurement.reported_variance
        + measurement.clock_variance
        + measurement.sheaf_variance
        + measurement.basis_variance)
        .max(1e-10);
    let residual = measurement.value - branch.mean[index];
    let innovation_variance = branch.covariance[index][index] + variance;
    if !innovation_variance.is_finite() || innovation_variance <= 0.0 {
        return Err(CoreError::InvalidCovariance);
    }
    let gain: Vector =
        std::array::from_fn(|row| branch.covariance[row][index] / innovation_variance);
    for (row, gain_row) in gain.iter().copied().enumerate() {
        branch.mean[row] += gain_row * residual;
    }
    let mut factor = identity_matrix();
    for row in 0..CONTINUOUS_DIMENSION {
        factor[row][index] -= gain[row];
    }
    let first = matrix_multiply(&factor, &branch.covariance);
    let mut covariance = matrix_multiply(&first, &transpose(&factor));
    for row in 0..CONTINUOUS_DIMENSION {
        for column in 0..CONTINUOUS_DIMENSION {
            covariance[row][column] += gain[row] * variance * gain[column];
        }
    }
    branch.covariance = jacobi_eigenclip(covariance, 1e-10, 16.0)?;
    let log_likelihood = -0.5
        * (residual.powi(2) / innovation_variance
            + innovation_variance.ln()
            + std::f64::consts::TAU.ln());
    Ok(log_likelihood.exp())
}

fn scale_covariance_block(covariance: &mut Matrix, multiplier: f64) -> Result<(), CoreError> {
    for row in covariance.iter_mut().take(10) {
        for value in row.iter_mut().take(10) {
            *value *= multiplier;
        }
    }
    *covariance = jacobi_eigenclip(*covariance, 1e-10, 16.0)?;
    Ok(())
}

fn covariance_transform(transform: &Matrix, covariance: &Matrix) -> Result<Matrix, CoreError> {
    let first = matrix_multiply(transform, covariance);
    jacobi_eigenclip(matrix_multiply(&first, &transpose(transform)), 1e-10, 16.0)
}

fn identity_matrix() -> Matrix {
    let mut matrix = [[0.0; CONTINUOUS_DIMENSION]; CONTINUOUS_DIMENSION];
    for (index, row) in matrix.iter_mut().enumerate() {
        row[index] = 1.0;
    }
    matrix
}

fn transpose(matrix: &Matrix) -> Matrix {
    std::array::from_fn(|row| std::array::from_fn(|column| matrix[column][row]))
}

fn matrix_multiply(left: &Matrix, right: &Matrix) -> Matrix {
    std::array::from_fn(|row| {
        std::array::from_fn(|column| {
            (0..CONTINUOUS_DIMENSION)
                .map(|index| left[row][index] * right[index][column])
                .sum()
        })
    })
}

fn normalize_branches(branches: &mut [BranchState]) -> Result<(), CoreError> {
    let total = branches
        .iter()
        .map(|branch| branch.probability)
        .sum::<f64>();
    if !total.is_finite() || total <= 0.0 {
        return Err(CoreError::MissingMandatoryTruth);
    }
    for branch in branches {
        branch.probability /= total;
    }
    Ok(())
}

fn effective_sample_size(branches: &[BranchState]) -> f64 {
    1.0 / branches
        .iter()
        .map(|branch| branch.probability.powi(2))
        .sum::<f64>()
        .max(1e-12)
}

pub fn canonical_resampling_offset(
    generation: u64,
    dependency_versions: &[(String, u64)],
    cut_ns: u64,
    count: usize,
) -> Result<f64, CoreError> {
    if count == 0 || count > MAX_BRANCHES {
        return Err(CoreError::CapacityExceeded);
    }
    let mut dependencies = dependency_versions.to_vec();
    dependencies.sort();
    let mut hasher = Sha256::new();
    hasher.update(generation.to_be_bytes());
    hasher.update([0]);
    hasher.update(cut_ns.to_be_bytes());
    for (id, version) in dependencies {
        hasher.update((id.len() as u64).to_be_bytes());
        hasher.update(id.as_bytes());
        hasher.update(version.to_be_bytes());
    }
    let digest = hasher.finalize();
    let mut bytes = [0_u8; 8];
    bytes[1..].copy_from_slice(&digest[..7]);
    let high_53 = u64::from_be_bytes(bytes) >> 3;
    Ok(high_53 as f64 / ((1_u64 << 53) as f64 * count as f64))
}

fn systematic_resample(
    branches: &[BranchState],
    offset: f64,
) -> Result<Vec<BranchState>, CoreError> {
    systematic_resample_to(branches, branches.len(), offset)
}

fn systematic_resample_to(
    branches: &[BranchState],
    target_count: usize,
    offset: f64,
) -> Result<Vec<BranchState>, CoreError> {
    finite(&[offset])?;
    if branches.is_empty()
        || branches.len() > MAX_BRANCHES * 2
        || target_count == 0
        || target_count > MAX_BRANCHES
        || !(0.0..1.0 / target_count as f64).contains(&offset)
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    let mut ordered = branches.to_vec();
    ordered.sort_by(|left, right| left.branch_id.cmp(&right.branch_id));
    let mut output = Vec::with_capacity(target_count);
    let mut cumulative = ordered[0].probability;
    let mut source = 0;
    for sample in 0..target_count {
        let point = offset + sample as f64 / target_count as f64;
        while point > cumulative && source + 1 < ordered.len() {
            source += 1;
            cumulative += ordered[source].probability;
        }
        let mut branch = ordered[source].clone();
        branch.branch_id = format!("{}:R{sample:02}", branch.branch_id);
        branch.probability = 1.0 / target_count as f64;
        output.push(branch);
    }
    Ok(output)
}

fn branch_forecasts(
    branches: &[BranchState],
    current_log_odds: f64,
    yes_spread: f64,
    no_spread: f64,
    quantity: f64,
    discarded_mass: f64,
) -> Result<[HybridForecast; 3], CoreError> {
    finite(&[
        current_log_odds,
        yes_spread,
        no_spread,
        quantity,
        discarded_mass,
    ])?;
    let depth = (0.001 * quantity).min(0.05);
    Ok([0.20_f64, 1.0, 5.0].map(|horizon| {
        let values: Vec<(f64, f64)> = branches
            .iter()
            .map(|branch| {
                let driver = (branch.mean[2] - branch.mean[3])
                    + (1.0 - (-12.0 * horizon).exp()) * branch.mean[10]
                    + (1.0 - (-1.5 * horizon).exp()) * branch.mean[11];
                let commitment = match branch.commitment {
                    Commitment::Rooted => 0.10,
                    Commitment::Confirmed => 0.05,
                    Commitment::Processed => 0.02,
                    Commitment::Dead => -0.20,
                    Commitment::SlotStart => 0.0,
                };
                (
                    branch.probability,
                    sigmoid(current_log_odds + driver + commitment),
                )
            })
            .collect();
        let mean = values
            .iter()
            .map(|(weight, value)| weight * value)
            .sum::<f64>();
        let variance = values
            .iter()
            .map(|(weight, value)| weight * (value - mean).powi(2))
            .sum::<f64>()
            + discarded_mass.min(0.25);
        HybridForecast {
            horizon_seconds: horizon,
            probability_yes: mean,
            probability_no: 1.0 - mean,
            bid_yes: (mean - 0.35 * yes_spread - depth).clamp(0.001, 0.999),
            bid_no: (1.0 - mean - 0.35 * no_spread - depth).clamp(0.001, 0.999),
            uncertainty_per_contract: variance.sqrt().clamp(0.001, 0.25),
        }
    }))
}

fn event_digest(event: &HybridEvent) -> [u8; 32] {
    Sha256::digest(format!(
        "{}:{}:{:?}:{}:{}:{:?}:{:016x}:{:?}",
        event.event_id,
        event.generation,
        event.kind,
        event.event_ns,
        event.admission_ns,
        event.branch_id,
        event.value.to_bits(),
        event.fork_probability.map(f64::to_bits)
    ))
    .into()
}

fn measurement_digest(measurement: &ScalarMeasurement) -> [u8; 32] {
    Sha256::digest(format!(
        "{}:{}:{:?}:{:016x}:{:016x}:{:016x}:{:016x}:{:016x}:{}:{:?}",
        measurement.measurement_id,
        measurement.generation,
        measurement.kind,
        measurement.value.to_bits(),
        measurement.reported_variance.to_bits(),
        measurement.clock_variance.to_bits(),
        measurement.sheaf_variance.to_bits(),
        measurement.basis_variance.to_bits(),
        measurement.admission_ns,
        measurement.branch_id
    ))
    .into()
}

fn validate_primitives(primitives: &HybridPrimitives) -> Result<(), CoreError> {
    primitives.cut.validate()?;
    primitives.cut.admits(primitives.book_admission_ns)?;
    finite(&[
        primitives.efficient_yes_log_odds,
        primitives.yes_spread,
        primitives.no_spread,
        primitives.quantity,
    ])?;
    if !primitives.mandatory_branch_truth_valid {
        return Err(CoreError::MissingMandatoryTruth);
    }
    if primitives.yes_spread < 0.0
        || primitives.no_spread < 0.0
        || primitives.yes_spread > 1.0
        || primitives.no_spread > 1.0
        || primitives.quantity <= 0.0
        || primitives.branch_seeds.len() > MAX_BRANCHES
        || primitives.events.len() > 4_096
        || primitives.measurements.len() > 4_096
    {
        return Err(CoreError::CapacityExceeded);
    }
    for event in &primitives.events {
        primitives.cut.admits(event.admission_ns)?;
        if event.generation != primitives.cut.generation
            || event.event_ns > event.admission_ns
            || event.event_id.is_empty()
        {
            return Err(CoreError::InvalidGeneration);
        }
    }
    for measurement in &primitives.measurements {
        primitives.cut.admits(measurement.admission_ns)?;
        if measurement.generation != primitives.cut.generation
            || measurement.measurement_id.is_empty()
        {
            return Err(CoreError::InvalidGeneration);
        }
    }
    let mut dependencies = BTreeSet::new();
    for (identity, version) in &primitives.dependency_versions {
        if identity.is_empty() || *version == 0 || !dependencies.insert(identity.as_str()) {
            return Err(CoreError::ConflictingReplay);
        }
    }
    Ok(())
}
