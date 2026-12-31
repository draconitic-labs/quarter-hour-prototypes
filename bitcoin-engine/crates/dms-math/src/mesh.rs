//! Public-mesh nowcast, next-official-observation forecast, spacing status, and the
//! decomposed uncertainty budget.
//!
//! Blueprint v5 sections 1.3, 1.6.2, 2.1, 2.2, and 8.4. Two separations are the
//! reason this module exists:
//!
//! * **Fidelity is not skill.** The alignment residual (mesh versus the later
//!   official value at the same calculation time) and the prediction residual
//!   (forecast versus the official value it was made before) are different
//!   objects. Nothing here merges them, and the optional direct-feed residual is a
//!   third tracker again.
//! * **Exactness is not entitlement.** A `CalibratedEnsemble` spacing model may
//!   support live predictions under its own published uncertainty, but it may
//!   never describe its output as the official index or claim bit-identical
//!   replication. That is enforced by [`BenchmarkState::may_assert_exact_functional`]
//!   and [`BenchmarkState::is_official_observation`], not by a comment.

use dms_domain::UncertaintyBudget;
use serde::{Deserialize, Serialize};

use crate::MathError;
use crate::brti::{IndexEvaluation, MethodologyParameters, ScreenReport, VenueBook, consolidate};
use crate::numeric::{RunningMoments, finite};

/// How the dynamic spacing used by the index functional was obtained.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "model", rename_all = "snake_case")]
pub enum SpacingStatus {
    /// An official rule sufficient to reproduce the spacing has actually been
    /// supplied and versioned.
    AuthorizedExact {
        methodology_version: String,
        rule_version: String,
        source_manifest_id: String,
    },
    /// Several plausible spacing hypotheses fitted on prior official observations,
    /// frozen for forward use, publishing their own uncertainty.
    CalibratedEnsemble {
        candidate_family: String,
        posterior_weights: Vec<f64>,
        fitted_through_sequence: u64,
        validation_window_ns: i64,
        uncertainty: f64,
    },
}

impl SpacingStatus {
    /// True only when an authorised rule permits an exact-functional assertion.
    pub const fn claims_exact_replication(&self) -> bool {
        matches!(self, Self::AuthorizedExact { .. })
    }

    /// A short label for journals and the UI. Neither variant is called official.
    pub const fn label(&self) -> &'static str {
        match self {
            Self::AuthorizedExact { .. } => "authorized_exact",
            Self::CalibratedEnsemble { .. } => "calibrated_ensemble",
        }
    }

    pub fn validate(&self) -> Result<(), MathError> {
        match self {
            Self::AuthorizedExact {
                methodology_version,
                rule_version,
                source_manifest_id,
            } => {
                if methodology_version.trim().is_empty()
                    || rule_version.trim().is_empty()
                    || source_manifest_id.trim().is_empty()
                {
                    return Err(MathError::invalid(
                        "an exact spacing claim requires a versioned, manifest-backed rule",
                    ));
                }
                Ok(())
            }
            Self::CalibratedEnsemble {
                posterior_weights,
                uncertainty,
                ..
            } => {
                if posterior_weights.is_empty() {
                    return Err(MathError::invalid(
                        "a calibrated spacing ensemble needs at least one hypothesis",
                    ));
                }
                if *uncertainty < 0.0 || !uncertainty.is_finite() {
                    return Err(MathError::invalid(
                        "calibrated spacing uncertainty must be finite and non-negative",
                    ));
                }
                Ok(())
            }
        }
    }
}

/// Which of the four benchmark state paths produced a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkStateKind {
    OfficialRelay,
    PublicMeshNowcast,
    MeshForecast,
    OptionalDirectCf,
}

/// A benchmark state. A consumer never receives a naked scalar.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BenchmarkState {
    pub kind: BenchmarkStateKind,
    pub value: f64,
    pub spacing: SpacingStatus,
    pub uncertainty: UncertaintyBudget,
    pub active_constituents: Vec<String>,
    pub calculation_time_ns: i64,
    pub local_receive_time_ns: i64,
    pub constituent_manifest_id: String,
    pub pair_manifest_id: String,
}

impl BenchmarkState {
    /// Only the Kalshi relay is an official observation. A mesh reconstruction with
    /// a vanishing residual is still a reconstruction.
    pub const fn is_official_observation(&self) -> bool {
        matches!(self.kind, BenchmarkStateKind::OfficialRelay)
    }

    /// Whether a branch whose correctness depends on bit-level methodology
    /// identity may run against this state.
    pub const fn may_assert_exact_functional(&self) -> bool {
        self.spacing.claims_exact_replication()
            && matches!(
                self.kind,
                BenchmarkStateKind::OfficialRelay | BenchmarkStateKind::PublicMeshNowcast
            )
    }

    pub fn validate(&self) -> Result<(), MathError> {
        finite("benchmark value", self.value)?;
        self.spacing.validate()?;
        if self.constituent_manifest_id.trim().is_empty() || self.pair_manifest_id.trim().is_empty()
        {
            return Err(MathError::invalid(
                "benchmark state must carry constituent and pair manifest identifiers",
            ));
        }
        Ok(())
    }
}

/// Alignment fidelity of the mesh reconstruction against later official values.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum FidelityStatus {
    /// Not enough paired official observations to say anything yet.
    InsufficientEvidence {
        observations: u64,
    },
    Aligned {
        root_mean_square: f64,
    },
    Drifting {
        root_mean_square: f64,
        tolerance: f64,
    },
}

/// The three residual atlases, kept apart on purpose.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct MeshResiduals {
    alignment: RunningMoments,
    prediction: RunningMoments,
    direct_comparator: RunningMoments,
}

impl MeshResiduals {
    /// `official - mesh_nowcast` for the same calculation time: benchmark fidelity.
    pub fn observe_alignment(&mut self, official: f64, nowcast: f64) -> Result<(), MathError> {
        self.alignment
            .observe(finite("alignment residual", official - nowcast)?);
        Ok(())
    }

    /// `official - forecast` for a forecast made strictly earlier: predictive skill.
    pub fn observe_prediction(&mut self, official: f64, forecast: f64) -> Result<(), MathError> {
        self.prediction
            .observe(finite("prediction residual", official - forecast)?);
        Ok(())
    }

    /// Residual against an optional direct enterprise feed. Never merged with the
    /// relay residual, because the two sources are different observations.
    pub fn observe_direct_comparator(
        &mut self,
        direct: f64,
        nowcast: f64,
    ) -> Result<(), MathError> {
        self.direct_comparator
            .observe(finite("direct residual", direct - nowcast)?);
        Ok(())
    }

    pub const fn alignment(&self) -> RunningMoments {
        self.alignment
    }

    pub const fn prediction(&self) -> RunningMoments {
        self.prediction
    }

    pub const fn direct_comparator(&self) -> RunningMoments {
        self.direct_comparator
    }

    /// Fidelity is decided by the alignment atlas alone.
    pub fn fidelity(&self, minimum_observations: u64, tolerance: f64) -> FidelityStatus {
        if self.alignment.count() < minimum_observations.max(2) {
            return FidelityStatus::InsufficientEvidence {
                observations: self.alignment.count(),
            };
        }
        let mean = self.alignment.mean();
        let root_mean_square = mean.mul_add(mean, self.alignment.variance()).sqrt();
        if root_mean_square <= tolerance {
            FidelityStatus::Aligned { root_mean_square }
        } else {
            FidelityStatus::Drifting {
                root_mean_square,
                tolerance,
            }
        }
    }
}

/// Weights over spacing/pair/timing hypotheses, living on the simplex.
///
/// Updated by the exponentiated (natural-gradient) rule of blueprint section 8.4,
/// which keeps the weights positive and normalised without coordinate-dependent
/// clipping.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HypothesisEnsemble {
    weights: Vec<f64>,
    learning_rate: f64,
}

impl HypothesisEnsemble {
    pub fn uniform(count: usize, learning_rate: f64) -> Result<Self, MathError> {
        if count == 0 {
            return Err(MathError::invalid("ensemble needs at least one hypothesis"));
        }
        if learning_rate <= 0.0 || !learning_rate.is_finite() {
            return Err(MathError::invalid(
                "ensemble learning rate must be finite and positive",
            ));
        }
        Ok(Self {
            weights: vec![1.0 / count as f64; count],
            learning_rate,
        })
    }

    /// Build the ensemble from calibrated posterior weights.
    ///
    /// This is how a `CalibratedEnsemble` spacing artifact actually enters the
    /// engine: the fitted weights are validated (finite, non-negative, non-zero
    /// total) and renormalised onto the simplex. The engine must not substitute a
    /// uniform prior for supplied calibration.
    pub fn from_weights(weights: &[f64], learning_rate: f64) -> Result<Self, MathError> {
        if weights.is_empty() {
            return Err(MathError::invalid("ensemble needs at least one hypothesis"));
        }
        if learning_rate <= 0.0 || !learning_rate.is_finite() {
            return Err(MathError::invalid(
                "ensemble learning rate must be finite and positive",
            ));
        }
        let mut total = 0.0f64;
        for &weight in weights {
            if !weight.is_finite() || weight < 0.0 {
                return Err(MathError::invalid(
                    "posterior weights must be finite and non-negative",
                ));
            }
            total += weight;
        }
        if total <= 0.0 {
            return Err(MathError::invalid("posterior weights must not all be zero"));
        }
        Ok(Self {
            weights: weights.iter().map(|w| w / total).collect(),
            learning_rate,
        })
    }

    pub fn weights(&self) -> &[f64] {
        &self.weights
    }

    fn check_len(&self, other: usize) -> Result<(), MathError> {
        if other == self.weights.len() {
            Ok(())
        } else {
            Err(MathError::invalid(
                "hypothesis vector length does not match the ensemble",
            ))
        }
    }

    /// `sum_m pi_m x_m`.
    pub fn combine(&self, values: &[f64]) -> Result<f64, MathError> {
        self.check_len(values.len())?;
        finite(
            "ensemble combination",
            self.weights
                .iter()
                .zip(values.iter())
                .map(|(w, v)| w * v)
                .sum(),
        )
    }

    /// Weighted dispersion across hypotheses: the spacing component of the
    /// uncertainty budget.
    pub fn dispersion(&self, values: &[f64]) -> Result<f64, MathError> {
        let mean = self.combine(values)?;
        finite(
            "ensemble dispersion",
            self.weights
                .iter()
                .zip(values.iter())
                .map(|(w, v)| w * (v - mean).powi(2))
                .sum(),
        )
    }

    /// Exponentiated-gradient update, then renormalise onto the simplex.
    pub fn update_exponentiated(&mut self, losses: &[f64]) -> Result<(), MathError> {
        self.check_len(losses.len())?;
        let smallest = losses.iter().copied().fold(f64::INFINITY, f64::min);
        finite("ensemble loss", smallest)?;
        let mut total = 0.0f64;
        for (weight, loss) in self.weights.iter_mut().zip(losses.iter()) {
            *weight *= (-self.learning_rate * (loss - smallest)).exp();
            total += *weight;
        }
        if total <= 0.0 || !total.is_finite() {
            return Err(MathError::OutsideEnvelope(
                "hypothesis weights collapsed".to_owned(),
            ));
        }
        for weight in &mut self.weights {
            *weight /= total;
        }
        Ok(())
    }
}

/// A public-mesh nowcast built from several spacing hypotheses.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MeshNowcast {
    pub value: f64,
    pub spacing_variance: f64,
    pub evaluations: Vec<IndexEvaluation>,
    pub screens: ScreenReport,
}

/// One retained nowcast, keyed by the local receive time it was computed at.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RetainedNowcast {
    pub receive_time_ns: i64,
    /// Index value under each spacing hypothesis, in hypothesis order.
    pub hypothesis_values: Vec<f64>,
    pub combined: f64,
}

/// Bounded causal ring of recent nowcasts for timestamp-correct alignment.
///
/// A fidelity residual compares the official value for calculation time `t_k`
/// against what the mesh knew *at or before* `t_k` — never against the latest
/// nowcast, which may already contain information the Calculation Agent had not
/// seen. `aligned_at` returns exactly that prefix state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NowcastAligner {
    span_ns: i64,
    entries: std::collections::VecDeque<RetainedNowcast>,
}

impl NowcastAligner {
    pub fn new(span_ns: i64) -> Result<Self, MathError> {
        if span_ns <= 0 {
            return Err(MathError::invalid("aligner span must be positive"));
        }
        Ok(Self {
            span_ns,
            entries: std::collections::VecDeque::new(),
        })
    }

    pub fn push(&mut self, entry: RetainedNowcast) -> Result<(), MathError> {
        finite("retained nowcast", entry.combined)?;
        if let Some(last) = self.entries.back()
            && entry.receive_time_ns < last.receive_time_ns
        {
            return Err(MathError::invalid("aligner receive time moved backwards"));
        }
        let horizon = entry.receive_time_ns.saturating_sub(self.span_ns);
        self.entries.push_back(entry);
        while self
            .entries
            .front()
            .is_some_and(|e| e.receive_time_ns < horizon)
        {
            self.entries.pop_front();
        }
        Ok(())
    }

    /// The latest nowcast whose receive time does not exceed `effective_ns`.
    pub fn aligned_at(&self, effective_ns: i64) -> Option<&RetainedNowcast> {
        self.entries
            .iter()
            .rev()
            .find(|entry| entry.receive_time_ns <= effective_ns)
    }

    pub fn latest(&self) -> Option<&RetainedNowcast> {
        self.entries.back()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Evaluate the index functional under every spacing hypothesis and combine.
///
/// The active set comes from the contingency screens with persistent
/// exclusion/reinstatement hysteresis, so a screen crossing is a visible branch
/// rather than a smooth derivative.
pub fn mesh_nowcast(
    books: &[VenueBook],
    parameters: &MethodologyParameters,
    spacings: &[f64],
    ensemble: &HypothesisEnsemble,
    memory: &mut crate::brti::ScreenMemory,
) -> Result<MeshNowcast, MathError> {
    let (surviving, screens) = crate::brti::apply_screens(books, parameters, memory);
    let refs: Vec<&VenueBook> = surviving.iter().collect();
    let consolidated = consolidate(&refs, parameters)?;

    let mut evaluations = Vec::with_capacity(spacings.len());
    for &spacing in spacings {
        evaluations.push(crate::brti::evaluate(&consolidated, spacing, parameters)?);
    }
    let values: Vec<f64> = evaluations.iter().map(|e| e.value).collect();
    Ok(MeshNowcast {
        value: ensemble.combine(&values)?,
        spacing_variance: ensemble.dispersion(&values)?,
        evaluations,
        screens,
    })
}

/// Inputs to the decomposed mesh uncertainty budget.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct UncertaintyInputs {
    pub feed: f64,
    pub retrieval: f64,
    pub pair: f64,
    pub active_set: f64,
    pub forecast: f64,
}

/// Assemble the published budget. The spacing component is the ensemble
/// dispersion, so it cannot silently collapse into one unexplained residual.
pub fn mesh_uncertainty(inputs: UncertaintyInputs, spacing_variance: f64) -> UncertaintyBudget {
    UncertaintyBudget {
        feed: inputs.feed.max(0.0),
        retrieval: inputs.retrieval.max(0.0),
        pair: inputs.pair.max(0.0),
        spacing: spacing_variance.max(0.0),
        active_set: inputs.active_set.max(0.0),
        forecast: inputs.forecast.max(0.0),
    }
}

/// A forecast of the next official observation and its variance.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct OfficialForecast {
    pub value: f64,
    pub variance: f64,
    pub horizon_seconds: f64,
}

/// Project the current mesh nowcast onto the next official calculation time using
/// leader-driven drift. Leaders may enter the forecast; they may never enter the
/// methodology nowcast.
pub fn next_official_forecast(
    nowcast: f64,
    leader_drift_per_second: f64,
    drift_variance_per_second: f64,
    horizon_seconds: f64,
) -> Result<OfficialForecast, MathError> {
    if horizon_seconds < 0.0 || !horizon_seconds.is_finite() {
        return Err(MathError::invalid(
            "forecast horizon must be finite and non-negative",
        ));
    }
    if drift_variance_per_second < 0.0 {
        return Err(MathError::invalid("drift variance must be non-negative"));
    }
    Ok(OfficialForecast {
        value: finite(
            "official forecast",
            leader_drift_per_second.mul_add(horizon_seconds, nowcast),
        )?,
        variance: drift_variance_per_second * horizon_seconds,
        horizon_seconds,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::brti::BookLevel;

    fn calibrated() -> SpacingStatus {
        SpacingStatus::CalibratedEnsemble {
            candidate_family: "depth-proportional".to_owned(),
            posterior_weights: vec![0.5, 0.5],
            fitted_through_sequence: 12,
            validation_window_ns: 60_000_000_000,
            uncertainty: 0.4,
        }
    }

    fn exact() -> SpacingStatus {
        SpacingStatus::AuthorizedExact {
            methodology_version: "v16.8".to_owned(),
            rule_version: "spacing-1".to_owned(),
            source_manifest_id: "manifest-7".to_owned(),
        }
    }

    fn state(kind: BenchmarkStateKind, spacing: SpacingStatus) -> BenchmarkState {
        BenchmarkState {
            kind,
            value: 100_000.0,
            spacing,
            uncertainty: UncertaintyBudget::default(),
            active_constituents: vec!["a".to_owned()],
            calculation_time_ns: 1,
            local_receive_time_ns: 2,
            constituent_manifest_id: "constituents-13.5".to_owned(),
            pair_manifest_id: "pairs-1".to_owned(),
        }
    }

    fn venue(name: &str, base: f64) -> VenueBook {
        VenueBook {
            venue: name.to_owned(),
            age_ns: 0,
            received_at_ns: None,
            source_time_ns: None,
            bids: (0..5)
                .map(|i| BookLevel {
                    price: base - 1.0 - f64::from(i),
                    size: 10.0,
                })
                .collect(),
            asks: (0..5)
                .map(|i| BookLevel {
                    price: base + 1.0 + f64::from(i),
                    size: 10.0,
                })
                .collect(),
        }
    }

    #[test]
    fn a_calibrated_mesh_never_claims_official_identity() {
        let mesh = state(BenchmarkStateKind::PublicMeshNowcast, calibrated());
        mesh.validate().expect("valid");
        assert!(!mesh.is_official_observation());
        assert!(!mesh.may_assert_exact_functional());
        assert_eq!(mesh.spacing.label(), "calibrated_ensemble");
        assert!(!mesh.spacing.claims_exact_replication());
    }

    #[test]
    fn an_authorized_rule_unlocks_exact_assertions_but_not_official_identity() {
        let mesh = state(BenchmarkStateKind::PublicMeshNowcast, exact());
        assert!(mesh.may_assert_exact_functional());
        assert!(!mesh.is_official_observation());

        let relay = state(BenchmarkStateKind::OfficialRelay, exact());
        assert!(relay.is_official_observation());

        // A forecast can never assert the exact functional, whatever its spacing.
        let forecast = state(BenchmarkStateKind::MeshForecast, exact());
        assert!(!forecast.may_assert_exact_functional());
    }

    #[test]
    fn an_unversioned_exact_claim_is_rejected() {
        let bad = SpacingStatus::AuthorizedExact {
            methodology_version: "v16.8".to_owned(),
            rule_version: String::new(),
            source_manifest_id: "manifest-7".to_owned(),
        };
        assert!(bad.validate().is_err());
        assert!(exact().validate().is_ok());
        assert!(calibrated().validate().is_ok());
    }

    #[test]
    fn fidelity_and_prediction_residuals_never_merge() {
        let mut residuals = MeshResiduals::default();
        for i in 0..20 {
            residuals
                .observe_alignment(100.0, 100.0 + f64::from(i % 2) * 0.02)
                .expect("alignment");
        }
        assert_eq!(residuals.alignment().count(), 20);
        assert_eq!(residuals.prediction().count(), 0);
        assert_eq!(residuals.direct_comparator().count(), 0);

        residuals
            .observe_prediction(100.0, 90.0)
            .expect("prediction");
        residuals
            .observe_prediction(100.0, 110.0)
            .expect("prediction");
        // A catastrophic forecast leaves the fidelity verdict untouched.
        assert!(matches!(
            residuals.fidelity(5, 0.05),
            FidelityStatus::Aligned { .. }
        ));
        assert!(residuals.prediction().variance() > 1.0);
    }

    #[test]
    fn fidelity_reports_insufficient_evidence_before_it_reports_a_verdict() {
        let mut residuals = MeshResiduals::default();
        assert!(matches!(
            residuals.fidelity(10, 0.1),
            FidelityStatus::InsufficientEvidence { observations: 0 }
        ));
        for _ in 0..12 {
            residuals.observe_alignment(100.0, 99.0).expect("alignment");
        }
        assert!(matches!(
            residuals.fidelity(10, 0.1),
            FidelityStatus::Drifting { .. }
        ));
    }

    #[test]
    fn ensemble_weights_stay_on_the_simplex() {
        let mut ensemble = HypothesisEnsemble::uniform(4, 0.5).expect("ensemble");
        for round in 0..50 {
            let losses = vec![0.1, 0.4, 0.9, 0.2 + f64::from(round % 3) * 0.05];
            ensemble.update_exponentiated(&losses).expect("update");
            let total: f64 = ensemble.weights().iter().sum();
            assert!((total - 1.0).abs() < 1e-12, "round {round}: {total}");
            assert!(ensemble.weights().iter().all(|w| *w > 0.0));
        }
        // The consistently best hypothesis ends up dominant, without ever hitting
        // a hard clip at zero.
        assert!(ensemble.weights()[0] > ensemble.weights()[2]);
    }

    #[test]
    fn ensemble_rejects_a_mismatched_hypothesis_vector() {
        let mut ensemble = HypothesisEnsemble::uniform(3, 0.1).expect("ensemble");
        assert!(ensemble.update_exponentiated(&[0.1, 0.2]).is_err());
        assert!(ensemble.combine(&[1.0]).is_err());
    }

    #[test]
    fn calibrated_posterior_weights_enter_the_ensemble_normalised() {
        let ensemble = HypothesisEnsemble::from_weights(&[3.0, 1.0], 0.1).expect("ensemble");
        assert!((ensemble.weights()[0] - 0.75).abs() < 1e-12);
        assert!((ensemble.weights()[1] - 0.25).abs() < 1e-12);
        // The calibrated weights change the combination; a silently substituted
        // uniform prior would give 15 here.
        let combined = ensemble.combine(&[10.0, 20.0]).expect("combine");
        assert!((combined - 12.5).abs() < 1e-12);

        assert!(HypothesisEnsemble::from_weights(&[], 0.1).is_err());
        assert!(HypothesisEnsemble::from_weights(&[0.0, 0.0], 0.1).is_err());
        assert!(HypothesisEnsemble::from_weights(&[-1.0, 2.0], 0.1).is_err());
        assert!(HypothesisEnsemble::from_weights(&[1.0], 0.0).is_err());
    }

    #[test]
    fn the_aligner_pairs_officials_with_the_prefix_nowcast() {
        let mut aligner = NowcastAligner::new(10_000).expect("aligner");
        for (at, value) in [(1_000i64, 100.0f64), (2_000, 101.0), (3_000, 102.0)] {
            aligner
                .push(RetainedNowcast {
                    receive_time_ns: at,
                    hypothesis_values: vec![value, value + 0.5],
                    combined: value,
                })
                .expect("push");
        }
        // An official calculated at 2_500 must align with the 2_000 nowcast: the
        // 3_000 nowcast contains information the Calculation Agent had not seen.
        let matched = aligner.aligned_at(2_500).expect("aligned");
        assert_eq!(matched.receive_time_ns, 2_000);
        assert!((matched.combined - 101.0).abs() < f64::EPSILON);
        // Nothing precedes 500, and the ring refuses a backwards push.
        assert!(aligner.aligned_at(500).is_none());
        assert!(
            aligner
                .push(RetainedNowcast {
                    receive_time_ns: 2_999,
                    hypothesis_values: vec![0.0, 0.0],
                    combined: 0.0,
                })
                .is_err()
        );
    }

    #[test]
    fn spacing_dispersion_flows_into_the_uncertainty_budget() {
        let parameters = MethodologyParameters::brti_v16_8();
        let books = [venue("a", 100.0), venue("b", 100.1), venue("c", 99.9)];
        let ensemble = HypothesisEnsemble::uniform(3, 0.2).expect("ensemble");
        let mut memory = crate::brti::ScreenMemory::default();
        let nowcast = mesh_nowcast(
            &books,
            &parameters,
            &[5.0, 10.0, 20.0],
            &ensemble,
            &mut memory,
        )
        .expect("nowcast");
        assert_eq!(nowcast.evaluations.len(), 3);
        assert_eq!(nowcast.screens.included.len(), 3);
        assert!(nowcast.spacing_variance >= 0.0);

        let budget = mesh_uncertainty(
            UncertaintyInputs {
                feed: 0.01,
                retrieval: 0.02,
                pair: 0.03,
                active_set: 0.04,
                forecast: 0.05,
            },
            nowcast.spacing_variance,
        );
        let expected = 0.01 + 0.02 + 0.03 + 0.04 + 0.05 + nowcast.spacing_variance;
        assert!((budget.total_variance() - expected).abs() < 1e-12);
        assert!((budget.spacing - nowcast.spacing_variance).abs() < 1e-12);
    }

    #[test]
    fn losing_a_constituent_is_lane_local_and_widens_nothing_else() {
        let parameters = MethodologyParameters::brti_v16_8();
        let mut stale = venue("stale", 100.0);
        stale.age_ns = parameters.retrieval_lag_ns + 1;
        let books = [venue("a", 100.0), venue("b", 100.1), stale];
        let ensemble = HypothesisEnsemble::uniform(1, 0.2).expect("ensemble");
        let mut memory = crate::brti::ScreenMemory::default();
        let nowcast = mesh_nowcast(&books, &parameters, &[10.0], &ensemble, &mut memory)
            .expect("nowcast survives");
        assert_eq!(nowcast.screens.included.len(), 2);
        assert_eq!(nowcast.screens.excluded.len(), 1);
        assert!(nowcast.value > 0.0);
    }

    #[test]
    fn a_forecast_carries_horizon_scaled_variance() {
        let short = next_official_forecast(100.0, 2.0, 0.5, 0.2).expect("forecast");
        let long = next_official_forecast(100.0, 2.0, 0.5, 1.0).expect("forecast");
        assert!((short.value - 100.4).abs() < 1e-12);
        assert!((long.value - 102.0).abs() < 1e-12);
        assert!(long.variance > short.variance);
        assert!(next_official_forecast(100.0, 0.0, 0.5, -1.0).is_err());
    }
}
