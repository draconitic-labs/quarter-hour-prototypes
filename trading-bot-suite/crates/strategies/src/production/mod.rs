//! Frozen-contract production mathematical cores.
//!
//! The runtime-facing [`crate::Strategy`] trait is intentionally small.  This
//! module owns the richer causal state required by the fourteen frozen
//! mathematical constitutions.  Source adapters feed these owners only after
//! `market-data` has admitted and typed the inputs; no owner accepts a derived
//! target, candidate, future label, or caller-authored recurrence state.

use std::collections::{BTreeMap, VecDeque};

use sha2::{Digest, Sha256};
use thiserror::Error;

pub mod bindings;
pub mod btc_dual_clock;
pub mod btc_execution;
pub mod btc_family_fusion;
pub mod btc_incremental;
pub mod btc_odds;
pub mod btc_reference;
pub mod doge_lean;
pub mod sol_graph;
pub mod sol_imitation;
pub mod sol_slot;
pub mod sol_transfer;

pub use bindings::{CoreBinding, binding, bindings};

pub const RESPONSE_DECAYS: [f64; 4] = [40.0, 12.0, 4.0, 1.5];
pub const LATENCY_SCALES_SECONDS: [f64; 6] = [0.025, 0.050, 0.100, 0.250, 0.500, 1.000];
pub const MAX_HOT_STATE_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_OPERATIONS_PER_CUT: usize = 2_000_000;
pub const MAX_QUANTITY_BREAKPOINTS: usize = 256;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CoreError {
    #[error("the production implementation is inactive")]
    Inactive,
    #[error("mandatory truth is unavailable")]
    MissingMandatoryTruth,
    #[error("a numeric primitive is non-finite or outside its declared domain")]
    InvalidNumericDomain,
    #[error("the contract generation is zero, stale, or inconsistent")]
    InvalidGeneration,
    #[error("the owner cut is not strictly newer or an input is admitted after it")]
    InvalidCut,
    #[error("a required fixed-size bank is incomplete or unordered")]
    IncompleteBank,
    #[error("an ordered identity was replayed with contradictory bytes")]
    ConflictingReplay,
    #[error("an owner bound was exceeded")]
    CapacityExceeded,
    #[error("a deterministic linear system is rank deficient")]
    RankDeficient,
    #[error("a covariance matrix is invalid")]
    InvalidCovariance,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CausalCut {
    pub generation: u64,
    pub cut_ns: u64,
    pub mandatory_truth_valid: bool,
    pub implementation_active: bool,
}

impl CausalCut {
    pub fn validate(self) -> Result<(), CoreError> {
        if !self.implementation_active {
            return Err(CoreError::Inactive);
        }
        if !self.mandatory_truth_valid {
            return Err(CoreError::MissingMandatoryTruth);
        }
        if self.generation == 0 {
            return Err(CoreError::InvalidGeneration);
        }
        Ok(())
    }

    pub fn admits(self, admission_ns: u64) -> Result<(), CoreError> {
        self.validate()?;
        if admission_ns > self.cut_ns {
            return Err(CoreError::InvalidCut);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OwnerHeader {
    pub generation: u64,
    pub version: u64,
    pub last_cut_ns: Option<u64>,
    pub valid: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CutDisposition {
    Initialize,
    Advance { elapsed_ns: u64 },
    ResetGeneration,
}

impl OwnerHeader {
    pub fn classify(&self, cut: CausalCut) -> Result<CutDisposition, CoreError> {
        cut.validate()?;
        match (self.generation, self.last_cut_ns) {
            (0, None) => Ok(CutDisposition::Initialize),
            (generation, Some(_)) if cut.generation < generation => {
                Err(CoreError::InvalidGeneration)
            }
            (generation, Some(_)) if cut.generation > generation => {
                if cut.generation != generation.saturating_add(1) {
                    return Err(CoreError::InvalidGeneration);
                }
                Ok(CutDisposition::ResetGeneration)
            }
            (_, Some(last_cut_ns)) if cut.cut_ns <= last_cut_ns => Err(CoreError::InvalidCut),
            (_, Some(last_cut_ns)) => Ok(CutDisposition::Advance {
                elapsed_ns: cut.cut_ns - last_cut_ns,
            }),
            _ => Err(CoreError::InvalidGeneration),
        }
    }

    pub fn commit(&mut self, cut: CausalCut, valid: bool) {
        self.generation = cut.generation;
        self.version = self.version.saturating_add(1);
        self.last_cut_ns = Some(cut.cut_ns);
        self.valid = valid;
    }

    pub fn reset(&mut self, cut: CausalCut) {
        self.generation = cut.generation;
        self.version = self.version.saturating_add(1);
        self.last_cut_ns = Some(cut.cut_ns);
        self.valid = false;
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ResponseKernelBank {
    pub values: [f64; 4],
    pub last_cut_ns: Option<u64>,
}

impl Default for ResponseKernelBank {
    fn default() -> Self {
        Self {
            values: [0.0; 4],
            last_cut_ns: None,
        }
    }
}

impl ResponseKernelBank {
    pub fn advance(&mut self, cut_ns: u64, innovation: f64) -> Result<[f64; 4], CoreError> {
        finite(&[innovation])?;
        if let Some(last) = self.last_cut_ns {
            if cut_ns <= last {
                return Err(CoreError::InvalidCut);
            }
            let elapsed = seconds(cut_ns - last);
            for (value, decay) in self.values.iter_mut().zip(RESPONSE_DECAYS) {
                *value = (-decay * elapsed).exp().mul_add(*value, innovation);
            }
        } else {
            self.values.fill(innovation);
        }
        self.last_cut_ns = Some(cut_ns);
        Ok(self.values)
    }

    #[must_use]
    pub fn projected(&self, horizon_seconds: f64, weights: [f64; 4]) -> f64 {
        self.values
            .iter()
            .zip(RESPONSE_DECAYS)
            .zip(weights)
            .map(|((state, decay), weight)| {
                weight * (-(-decay * horizon_seconds).exp()).mul_add(*state, *state)
            })
            .sum()
    }

    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

#[derive(Debug, Clone)]
pub struct ReplayRing {
    capacity: usize,
    order: VecDeque<String>,
    payloads: BTreeMap<String, [u8; 32]>,
}

impl ReplayRing {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            order: VecDeque::new(),
            payloads: BTreeMap::new(),
        }
    }

    pub fn admit(&mut self, identity: String, payload: &[u8]) -> Result<bool, CoreError> {
        let digest: [u8; 32] = Sha256::digest(payload).into();
        if let Some(existing) = self.payloads.get(&identity) {
            return if *existing == digest {
                Ok(false)
            } else {
                Err(CoreError::ConflictingReplay)
            };
        }
        if self.payloads.len() >= self.capacity {
            return Err(CoreError::CapacityExceeded);
        }
        self.order.push_back(identity.clone());
        self.payloads.insert(identity, digest);
        Ok(true)
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.payloads.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.payloads.is_empty()
    }

    pub fn clear(&mut self) {
        self.order.clear();
        self.payloads.clear();
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FrozenRls<const N: usize> {
    pub beta: [f64; N],
    pub covariance: [[f64; N]; N],
    pub forgetting: f64,
    pub error_variance: f64,
    pub sample_count: u64,
    pub missing_maturity_mass: u64,
}

impl<const N: usize> FrozenRls<N> {
    pub fn new(forgetting: f64, prior_variance: f64) -> Result<Self, CoreError> {
        finite(&[forgetting, prior_variance])?;
        if !(0.0 < forgetting && forgetting <= 1.0) || prior_variance <= 0.0 {
            return Err(CoreError::InvalidNumericDomain);
        }
        let mut covariance = [[0.0; N]; N];
        for (index, row) in covariance.iter_mut().enumerate() {
            row[index] = prior_variance;
        }
        Ok(Self {
            beta: [0.0; N],
            covariance,
            forgetting,
            error_variance: 0.01,
            sample_count: 0,
            missing_maturity_mass: 0,
        })
    }

    pub fn predict(&self, features: &[f64; N]) -> Result<f64, CoreError> {
        finite(features)?;
        Ok(dot(&self.beta, features))
    }

    pub fn predictive_variance(&self, features: &[f64; N]) -> Result<f64, CoreError> {
        finite(features)?;
        let projected = matvec(&self.covariance, features);
        Ok((self.error_variance + dot(features, &projected)).max(0.0))
    }

    pub fn update(&mut self, features: [f64; N], observed: f64) -> Result<f64, CoreError> {
        finite(&features)?;
        finite(&[observed])?;
        let projected = matvec(&self.covariance, &features);
        let denominator = self.forgetting + dot(&features, &projected);
        if !denominator.is_finite() || denominator <= 1e-12 {
            return Err(CoreError::InvalidCovariance);
        }
        let gain = projected.map(|value| value / denominator);
        let prediction = dot(&self.beta, &features);
        let error = observed - prediction;
        for (weight, gain_value) in self.beta.iter_mut().zip(gain) {
            *weight = gain_value.mul_add(error, *weight).clamp(-8.0, 8.0);
        }
        let old = self.covariance;
        let mut updated = [[0.0; N]; N];
        for row in 0..N {
            for column in 0..N {
                let x_p = (0..N)
                    .map(|index| features[index] * old[index][column])
                    .sum::<f64>();
                updated[row][column] = (old[row][column] - gain[row] * x_p) / self.forgetting;
            }
        }
        self.covariance = jacobi_eigenclip(updated, 1e-10, 1e6)?;
        self.error_variance =
            (0.97 * self.error_variance + 0.03 * error * error).clamp(1e-10, 16.0);
        self.sample_count = self.sample_count.saturating_add(1);
        Ok(error)
    }

    pub fn mark_missing(&mut self) -> Result<(), CoreError> {
        self.missing_maturity_mass = self
            .missing_maturity_mass
            .checked_add(1)
            .ok_or(CoreError::CapacityExceeded)?;
        Ok(())
    }
}

#[allow(clippy::needless_range_loop)]
pub fn jacobi_eigenclip<const N: usize>(
    matrix: [[f64; N]; N],
    lower: f64,
    upper: f64,
) -> Result<[[f64; N]; N], CoreError> {
    if N == 0 || !lower.is_finite() || !upper.is_finite() || lower <= 0.0 || lower > upper {
        return Err(CoreError::InvalidCovariance);
    }
    for row in &matrix {
        finite(row)?;
    }
    let mut values = [[0.0; N]; N];
    for row in 0..N {
        for column in 0..N {
            values[row][column] = f64::midpoint(matrix[row][column], matrix[column][row]);
        }
    }
    let mut vectors = [[0.0; N]; N];
    for (index, row) in vectors.iter_mut().enumerate() {
        row[index] = 1.0;
    }
    for _ in 0..32 {
        for p in 0..N {
            for q in (p + 1)..N {
                let apq = values[p][q];
                if apq.abs() <= 1e-12 {
                    continue;
                }
                let angle = 0.5 * (2.0 * apq).atan2(values[q][q] - values[p][p]);
                let cosine = angle.cos();
                let sine = angle.sin();
                for index in 0..N {
                    if index != p && index != q {
                        let aip = values[index][p];
                        let aiq = values[index][q];
                        values[index][p] = cosine.mul_add(aip, -sine * aiq);
                        values[p][index] = values[index][p];
                        values[index][q] = sine.mul_add(aip, cosine * aiq);
                        values[q][index] = values[index][q];
                    }
                }
                let app = values[p][p];
                let aqq = values[q][q];
                values[p][p] =
                    cosine * cosine * app - 2.0 * sine * cosine * apq + sine * sine * aqq;
                values[q][q] =
                    sine * sine * app + 2.0 * sine * cosine * apq + cosine * cosine * aqq;
                values[p][q] = 0.0;
                values[q][p] = 0.0;
                for row in &mut vectors {
                    let vip = row[p];
                    let viq = row[q];
                    row[p] = cosine.mul_add(vip, -sine * viq);
                    row[q] = sine.mul_add(vip, cosine * viq);
                }
            }
        }
    }
    let eigenvalues: [f64; N] =
        std::array::from_fn(|index| values[index][index].clamp(lower, upper));
    let mut rebuilt = [[0.0; N]; N];
    for row in 0..N {
        for column in 0..N {
            rebuilt[row][column] = (0..N)
                .map(|index| vectors[row][index] * eigenvalues[index] * vectors[column][index])
                .sum();
        }
    }
    Ok(rebuilt)
}

pub fn finite(values: &[f64]) -> Result<(), CoreError> {
    if values.iter().all(|value| value.is_finite()) {
        Ok(())
    } else {
        Err(CoreError::InvalidNumericDomain)
    }
}

#[must_use]
pub fn seconds(nanoseconds: u64) -> f64 {
    nanoseconds as f64 / 1_000_000_000.0
}

#[must_use]
pub fn sigmoid(value: f64) -> f64 {
    1.0 / (1.0 + (-value.clamp(-60.0, 60.0)).exp())
}

#[must_use]
pub fn logit(probability: f64) -> f64 {
    let probability = probability.clamp(1e-9, 1.0 - 1e-9);
    (probability / (1.0 - probability)).ln()
}

#[must_use]
pub fn optional_decay(value: f64, elapsed_seconds: f64, half_life_seconds: f64) -> f64 {
    value * 2.0_f64.powf(-elapsed_seconds.max(0.0) / half_life_seconds.max(1e-9))
}

#[must_use]
pub fn dot<const N: usize>(left: &[f64; N], right: &[f64; N]) -> f64 {
    left.iter().zip(right).map(|(a, b)| a * b).sum()
}

#[must_use]
pub fn matvec<const N: usize>(matrix: &[[f64; N]; N], vector: &[f64; N]) -> [f64; N] {
    std::array::from_fn(|row| dot(&matrix[row], vector))
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ComplexState {
    pub re: f64,
    pub im: f64,
}

impl ComplexState {
    #[must_use]
    pub const fn new(re: f64, im: f64) -> Self {
        Self { re, im }
    }

    #[must_use]
    pub fn magnitude(self) -> f64 {
        self.re.hypot(self.im)
    }

    #[must_use]
    pub fn phase(self) -> f64 {
        self.im.atan2(self.re)
    }

    #[must_use]
    pub const fn conjugate(self) -> Self {
        Self::new(self.re, -self.im)
    }

    #[must_use]
    pub const fn add(self, other: Self) -> Self {
        Self::new(self.re + other.re, self.im + other.im)
    }

    #[must_use]
    pub const fn scale(self, scalar: f64) -> Self {
        Self::new(self.re * scalar, self.im * scalar)
    }

    #[must_use]
    pub const fn multiply(self, other: Self) -> Self {
        Self::new(
            self.re * other.re - self.im * other.im,
            self.re * other.im + self.im * other.re,
        )
    }
}

#[must_use]
pub fn complex_exponential(real: f64, imaginary: f64) -> ComplexState {
    let radius = real.exp();
    ComplexState::new(radius * imaginary.cos(), radius * imaginary.sin())
}

pub fn complex_filter_update(
    previous: ComplexState,
    value: f64,
    elapsed_seconds: f64,
    scale_seconds: f64,
) -> Result<ComplexState, CoreError> {
    finite(&[value, elapsed_seconds, scale_seconds])?;
    if elapsed_seconds < 0.0 || scale_seconds <= 0.0 {
        return Err(CoreError::InvalidNumericDomain);
    }
    let pole = complex_exponential(
        -elapsed_seconds / scale_seconds,
        std::f64::consts::TAU * elapsed_seconds / scale_seconds,
    );
    Ok(pole
        .multiply(previous)
        .add(ComplexState::new(1.0 - pole.re, -pole.im).scale(value)))
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CubicSample {
    pub event_ns: u64,
    pub value: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CubicJet {
    pub level: f64,
    pub velocity: f64,
    pub acceleration: f64,
    pub jerk: f64,
}

/// Fits the frozen causal cubic endpoint jet with triangular weights and a
/// deterministic, lowest-column-index pivot tie. Rank loss is fail-closed.
pub fn causal_cubic_jet(
    samples: &[CubicSample],
    cut_ns: u64,
    scale_seconds: f64,
) -> Result<CubicJet, CoreError> {
    finite(&[scale_seconds])?;
    if scale_seconds <= 0.0 || samples.len() < 4 || samples.len() > 64 {
        return Err(CoreError::RankDeficient);
    }
    let scale_ns = (scale_seconds * 1e9) as u64;
    let lower = cut_ns.saturating_sub(scale_ns);
    let mut rows = Vec::with_capacity(samples.len());
    for sample in samples {
        finite(&[sample.value])?;
        if sample.event_ns > cut_ns || sample.event_ns < lower {
            continue;
        }
        let u = -seconds(cut_ns - sample.event_ns) / scale_seconds;
        let weight = (1.0 + u).max(0.0).sqrt();
        rows.push((
            [weight, weight * u, weight * u * u, weight * u * u * u],
            weight * sample.value,
        ));
    }
    if rows.len() < 4 {
        return Err(CoreError::RankDeficient);
    }

    let row_count = rows.len();
    let mut columns = [
        vec![0.0; row_count],
        vec![0.0; row_count],
        vec![0.0; row_count],
        vec![0.0; row_count],
    ];
    let mut response = vec![0.0; row_count];
    for (row_index, (row, value)) in rows.into_iter().enumerate() {
        for column in 0..4 {
            columns[column][row_index] = row[column];
        }
        response[row_index] = value;
    }

    let mut permutation = [0_usize, 1, 2, 3];
    let mut q = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    let mut r = [[0.0; 4]; 4];
    for pivot in 0..4 {
        let mut selected = pivot;
        let mut selected_norm = -1.0;
        for candidate in pivot..4 {
            let mut residual = columns[candidate].clone();
            for basis in q.iter().take(pivot) {
                let projection = basis
                    .iter()
                    .zip(&residual)
                    .map(|(left, right)| left * right)
                    .sum::<f64>();
                for (value, coordinate) in residual.iter_mut().zip(basis) {
                    *value -= projection * coordinate;
                }
            }
            let norm = residual.iter().map(|value| value * value).sum::<f64>();
            if norm > selected_norm + 1e-15
                || ((norm - selected_norm).abs() <= 1e-15
                    && permutation[candidate] < permutation[selected])
            {
                selected = candidate;
                selected_norm = norm;
            }
        }
        columns.swap(pivot, selected);
        permutation.swap(pivot, selected);
        for prior in 0..pivot {
            r[prior][pivot] = q[prior]
                .iter()
                .zip(&columns[pivot])
                .map(|(left, right)| left * right)
                .sum();
            for (value, basis) in columns[pivot].iter_mut().zip(&q[prior]) {
                *value -= r[prior][pivot] * basis;
            }
        }
        let norm = columns[pivot]
            .iter()
            .map(|value| value * value)
            .sum::<f64>()
            .sqrt();
        if norm <= 1e-12 {
            return Err(CoreError::RankDeficient);
        }
        r[pivot][pivot] = norm;
        q[pivot] = columns[pivot].iter().map(|value| value / norm).collect();
    }

    let mut projected = [0.0; 4];
    for index in 0..4 {
        projected[index] = q[index]
            .iter()
            .zip(&response)
            .map(|(left, right)| left * right)
            .sum();
    }
    let mut pivoted = [0.0; 4];
    for row in (0..4).rev() {
        let upper = ((row + 1)..4)
            .map(|column| r[row][column] * pivoted[column])
            .sum::<f64>();
        pivoted[row] = (projected[row] - upper) / r[row][row];
    }
    let mut theta = [0.0; 4];
    for index in 0..4 {
        theta[permutation[index]] = pivoted[index];
    }
    finite(&theta)?;
    Ok(CubicJet {
        level: theta[0],
        velocity: theta[1] / scale_seconds,
        acceleration: 2.0 * theta[2] / scale_seconds.powi(2),
        jerk: 6.0 * theta[3] / scale_seconds.powi(3),
    })
}
