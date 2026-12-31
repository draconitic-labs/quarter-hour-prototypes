//! Model validity envelopes and lane-local degradation and recovery.
//!
//! Blueprint v5 sections 3.6, 6.6, and 7.6, and flagship design section 13.
//!
//! Two rules are structural. First, every decline and every disabled lane carries a
//! code, scope, timestamp, measured value, threshold, recovery condition, counters,
//! and a recent rate; there is no way to disable a lane without producing one.
//! Second, nothing in the mathematical engine can raise a global fault. A lane can
//! degrade, be excluded, and recover; only the coordinator, holding execution and
//! exposure truth, may block new risk globally. The tests pin both.

use std::collections::VecDeque;

use dms_domain::{
    HealthStatus, LaneHealth, LaneKind, PPM_ONE, ProbabilityPpm, ReasonFact, ReasonScope,
    TimestampNs,
};
use serde::{Deserialize, Serialize};

use crate::MathError;

/// An inclusive feature range the model was fitted over.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EnvelopeBound {
    pub feature: String,
    pub minimum: f64,
    pub maximum: f64,
}

/// The conditions under which a model's output is entitled to drive a decision.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ValidityEnvelope {
    pub model: String,
    pub maximum_age_ns: i64,
    pub minimum_effective_sample_size: f64,
    pub maximum_condition_proxy: f64,
    pub bounds: Vec<EnvelopeBound>,
    /// Consecutive passing observations required before a lane returns to healthy.
    pub recovery_passes: u32,
    /// Consecutive failures after which the lane is excluded rather than degraded.
    pub exclude_after_failures: u32,
    /// Variance multiplier applied while the lane is degraded or recovering.
    pub degraded_uncertainty_multiplier: f64,
}

impl ValidityEnvelope {
    pub fn validate(&self) -> Result<(), MathError> {
        if self.model.trim().is_empty() {
            return Err(MathError::invalid("validity envelope needs a model name"));
        }
        if self.recovery_passes == 0 || self.exclude_after_failures == 0 {
            return Err(MathError::invalid(
                "recovery and exclusion thresholds must be positive",
            ));
        }
        if self.degraded_uncertainty_multiplier < 1.0 {
            return Err(MathError::invalid(
                "a degraded lane may never publish tighter uncertainty than a healthy one",
            ));
        }
        Ok(())
    }

    /// Human-readable statement of what would restore the lane.
    pub fn recovery_condition(&self) -> String {
        format!(
            "{} consecutive in-envelope observations for model {}",
            self.recovery_passes, self.model
        )
    }
}

/// One causal observation offered to an envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EnvelopeObservation {
    pub age_ns: i64,
    pub effective_sample_size: f64,
    pub condition_proxy: f64,
    pub features: Vec<(String, f64)>,
}

/// The envelope verdict, carrying the measurement that produced it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "verdict", rename_all = "snake_case")]
pub enum EnvelopeVerdict {
    Inside,
    Outside {
        code: String,
        measured: f64,
        threshold: f64,
    },
}

impl EnvelopeVerdict {
    pub const fn is_inside(&self) -> bool {
        matches!(self, Self::Inside)
    }
}

impl ValidityEnvelope {
    /// Evaluate an observation. The first violated condition is reported, so the
    /// reason fact always names one measurable cause.
    pub fn evaluate(&self, observation: &EnvelopeObservation) -> EnvelopeVerdict {
        if observation.age_ns > self.maximum_age_ns {
            return EnvelopeVerdict::Outside {
                code: "MODEL_STALE".to_owned(),
                measured: observation.age_ns as f64,
                threshold: self.maximum_age_ns as f64,
            };
        }
        if observation.effective_sample_size < self.minimum_effective_sample_size {
            return EnvelopeVerdict::Outside {
                code: "MODEL_THIN_SAMPLE".to_owned(),
                measured: observation.effective_sample_size,
                threshold: self.minimum_effective_sample_size,
            };
        }
        if observation.condition_proxy > self.maximum_condition_proxy {
            return EnvelopeVerdict::Outside {
                code: "MODEL_ILL_CONDITIONED".to_owned(),
                measured: observation.condition_proxy,
                threshold: self.maximum_condition_proxy,
            };
        }
        for bound in &self.bounds {
            let Some((_, value)) = observation
                .features
                .iter()
                .find(|(name, _)| *name == bound.feature)
            else {
                return EnvelopeVerdict::Outside {
                    code: "MODEL_FEATURE_MISSING".to_owned(),
                    measured: 0.0,
                    threshold: 0.0,
                };
            };
            if *value < bound.minimum {
                return EnvelopeVerdict::Outside {
                    code: "MODEL_FEATURE_BELOW_RANGE".to_owned(),
                    measured: *value,
                    threshold: bound.minimum,
                };
            }
            if *value > bound.maximum {
                return EnvelopeVerdict::Outside {
                    code: "MODEL_FEATURE_ABOVE_RANGE".to_owned(),
                    measured: *value,
                    threshold: bound.maximum,
                };
            }
        }
        EnvelopeVerdict::Inside
    }
}

/// Health of one lane, optionally qualified by a source identifier.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct LaneState {
    lane: LaneKind,
    source: Option<String>,
    status: HealthStatus,
    consecutive_passes: u32,
    consecutive_failures: u32,
    pass_count: u64,
    fail_count: u64,
    recent: VecDeque<bool>,
    age_ns: Option<i64>,
    reasons: Vec<ReasonFact>,
    uncertainty: f64,
}

/// Lane-local health with continuously re-evaluated recovery.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LaneRegistry {
    lanes: Vec<LaneState>,
    window: usize,
}

impl LaneRegistry {
    pub fn new(window: usize) -> Result<Self, MathError> {
        if window == 0 {
            return Err(MathError::invalid("recent-rate window must be positive"));
        }
        Ok(Self {
            lanes: Vec::new(),
            window,
        })
    }

    fn index_of(&mut self, lane: LaneKind, source: Option<&str>) -> usize {
        if let Some(index) = self
            .lanes
            .iter()
            .position(|state| state.lane == lane && state.source.as_deref() == source)
        {
            return index;
        }
        self.lanes.push(LaneState {
            lane,
            source: source.map(str::to_owned),
            status: HealthStatus::Healthy,
            consecutive_passes: 0,
            consecutive_failures: 0,
            pass_count: 0,
            fail_count: 0,
            recent: VecDeque::new(),
            age_ns: None,
            reasons: Vec::new(),
            uncertainty: 1.0,
        });
        self.lanes.len() - 1
    }

    /// Record one envelope verdict for a lane and return its new status.
    pub fn record(
        &mut self,
        lane: LaneKind,
        source: Option<&str>,
        at_ns: i64,
        verdict: &EnvelopeVerdict,
        envelope: &ValidityEnvelope,
    ) -> Result<HealthStatus, MathError> {
        envelope.validate()?;
        let window = self.window;
        let index = self.index_of(lane, source);
        let state = &mut self.lanes[index];
        state.age_ns = Some(at_ns);
        state.recent.push_back(verdict.is_inside());
        while state.recent.len() > window {
            state.recent.pop_front();
        }

        let (code, measured, threshold) = match verdict {
            EnvelopeVerdict::Inside => {
                state.pass_count += 1;
                state.consecutive_passes += 1;
                state.consecutive_failures = 0;
                state.status = match state.status {
                    HealthStatus::Healthy => HealthStatus::Healthy,
                    _ if state.consecutive_passes >= envelope.recovery_passes => {
                        HealthStatus::Healthy
                    }
                    _ => HealthStatus::Recovering,
                };
                ("LANE_IN_ENVELOPE".to_owned(), 0.0, 0.0)
            }
            EnvelopeVerdict::Outside {
                code,
                measured,
                threshold,
            } => {
                state.fail_count += 1;
                state.consecutive_failures += 1;
                state.consecutive_passes = 0;
                state.status = if state.consecutive_failures >= envelope.exclude_after_failures {
                    HealthStatus::Excluded
                } else {
                    HealthStatus::Degraded
                };
                (code.clone(), *measured, *threshold)
            }
        };

        state.uncertainty = match state.status {
            HealthStatus::Healthy => 1.0,
            _ => envelope.degraded_uncertainty_multiplier,
        };

        let passes = state.recent.iter().filter(|inside| **inside).count();
        let rate = (passes as f64 / state.recent.len() as f64 * f64::from(PPM_ONE)) as u32;
        let scope = source.map_or(ReasonScope::Lane(lane), |id| {
            ReasonScope::Source(id.to_owned())
        });
        let fact = ReasonFact {
            code,
            scope,
            observed_at: TimestampNs::new(at_ns.max(0))
                .map_err(|error| MathError::invalid(error.to_string()))?,
            measured_value: Some(measured),
            threshold_or_margin: Some(threshold),
            recovery_condition: envelope.recovery_condition(),
            pass_count: state.pass_count,
            fail_count: state.fail_count,
            recent_pass_rate: ProbabilityPpm::new(rate.min(PPM_ONE))
                .map_err(|error| MathError::invalid(error.to_string()))?,
        };
        fact.validate()
            .map_err(|error| MathError::invalid(error.to_string()))?;
        state.reasons.clear();
        state.reasons.push(fact);
        Ok(state.status)
    }

    pub fn status(&self, lane: LaneKind, source: Option<&str>) -> Option<HealthStatus> {
        self.lanes
            .iter()
            .find(|state| state.lane == lane && state.source.as_deref() == source)
            .map(|state| state.status)
    }

    /// Variance multiplier for a lane. Unknown lanes are treated as healthy so a
    /// lane that has not reported yet cannot silently widen everything else.
    pub fn uncertainty_multiplier(&self, lane: LaneKind, source: Option<&str>) -> f64 {
        self.lanes
            .iter()
            .find(|state| state.lane == lane && state.source.as_deref() == source)
            .map_or(1.0, |state| state.uncertainty)
    }

    /// True when the lane's evidence must be dropped rather than merely widened.
    pub fn is_excluded(&self, lane: LaneKind, source: Option<&str>) -> bool {
        self.status(lane, source) == Some(HealthStatus::Excluded)
    }

    /// Reason facts for every lane that is not currently healthy.
    pub fn declines(&self) -> Vec<ReasonFact> {
        self.lanes
            .iter()
            .filter(|state| state.status != HealthStatus::Healthy)
            .flat_map(|state| state.reasons.iter().cloned())
            .collect()
    }

    pub fn health(&self, now_ns: i64) -> Vec<LaneHealth> {
        self.lanes
            .iter()
            .map(|state| LaneHealth {
                lane: state.lane,
                source_id: state.source.clone(),
                status: state.status,
                age_ns: state
                    .age_ns
                    .map(|observed_at| now_ns.saturating_sub(observed_at).max(0)),
                uncertainty: state.uncertainty,
                reasons: state.reasons.clone(),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: i64 = 1_000_000_000;

    fn envelope() -> ValidityEnvelope {
        ValidityEnvelope {
            model: "mesh-nowcast".to_owned(),
            maximum_age_ns: 2 * SECOND,
            minimum_effective_sample_size: 8.0,
            maximum_condition_proxy: 1.0e6,
            bounds: vec![EnvelopeBound {
                feature: "gap".to_owned(),
                minimum: -5.0,
                maximum: 5.0,
            }],
            recovery_passes: 3,
            exclude_after_failures: 2,
            degraded_uncertainty_multiplier: 4.0,
        }
    }

    fn observation(age_ns: i64, gap: f64) -> EnvelopeObservation {
        EnvelopeObservation {
            age_ns,
            effective_sample_size: 30.0,
            condition_proxy: 12.0,
            features: vec![("gap".to_owned(), gap)],
        }
    }

    #[test]
    fn the_envelope_names_the_condition_it_failed() {
        let envelope = envelope();
        assert!(envelope.evaluate(&observation(0, 1.0)).is_inside());

        let stale = envelope.evaluate(&observation(3 * SECOND, 1.0));
        assert!(
            matches!(&stale, EnvelopeVerdict::Outside { code, measured, threshold }
            if code == "MODEL_STALE" && *measured > *threshold)
        );

        let wide = envelope.evaluate(&observation(0, 9.0));
        assert!(matches!(&wide, EnvelopeVerdict::Outside { code, .. }
            if code == "MODEL_FEATURE_ABOVE_RANGE"));

        let mut thin = observation(0, 1.0);
        thin.effective_sample_size = 2.0;
        assert!(
            matches!(envelope.evaluate(&thin), EnvelopeVerdict::Outside { code, .. }
            if code == "MODEL_THIN_SAMPLE")
        );

        let mut missing = observation(0, 1.0);
        missing.features.clear();
        assert!(
            matches!(envelope.evaluate(&missing), EnvelopeVerdict::Outside { code, .. }
            if code == "MODEL_FEATURE_MISSING")
        );
    }

    #[test]
    fn losing_one_source_degrades_only_that_source() {
        let envelope = envelope();
        let mut registry = LaneRegistry::new(16).expect("registry");
        for source in ["coinbase", "kraken", "gemini"] {
            registry
                .record(
                    LaneKind::ConstituentVenue,
                    Some(source),
                    SECOND,
                    &EnvelopeVerdict::Inside,
                    &envelope,
                )
                .expect("record");
        }
        let failure = envelope.evaluate(&observation(9 * SECOND, 0.0));
        registry
            .record(
                LaneKind::ConstituentVenue,
                Some("kraken"),
                2 * SECOND,
                &failure,
                &envelope,
            )
            .expect("record");

        assert_eq!(
            registry.status(LaneKind::ConstituentVenue, Some("kraken")),
            Some(HealthStatus::Degraded)
        );
        assert_eq!(
            registry.status(LaneKind::ConstituentVenue, Some("coinbase")),
            Some(HealthStatus::Healthy)
        );
        assert_eq!(
            registry.status(LaneKind::ConstituentVenue, Some("gemini")),
            Some(HealthStatus::Healthy)
        );
        assert!(
            (registry.uncertainty_multiplier(LaneKind::ConstituentVenue, Some("kraken")) - 4.0)
                .abs()
                < f64::EPSILON
        );
        assert!(
            (registry.uncertainty_multiplier(LaneKind::ConstituentVenue, Some("coinbase")) - 1.0)
                .abs()
                < f64::EPSILON
        );
    }

    #[test]
    fn a_degraded_lane_recovers_after_the_configured_passes() {
        let envelope = envelope();
        let mut registry = LaneRegistry::new(16).expect("registry");
        let failure = envelope.evaluate(&observation(9 * SECOND, 0.0));
        for step in 0..2 {
            registry
                .record(LaneKind::Leader, None, step * SECOND, &failure, &envelope)
                .expect("record");
        }
        assert_eq!(
            registry.status(LaneKind::Leader, None),
            Some(HealthStatus::Excluded)
        );
        assert!(registry.is_excluded(LaneKind::Leader, None));

        for step in 2..4 {
            registry
                .record(
                    LaneKind::Leader,
                    None,
                    step * SECOND,
                    &EnvelopeVerdict::Inside,
                    &envelope,
                )
                .expect("record");
            assert_eq!(
                registry.status(LaneKind::Leader, None),
                Some(HealthStatus::Recovering)
            );
        }
        registry
            .record(
                LaneKind::Leader,
                None,
                4 * SECOND,
                &EnvelopeVerdict::Inside,
                &envelope,
            )
            .expect("record");
        assert_eq!(
            registry.status(LaneKind::Leader, None),
            Some(HealthStatus::Healthy)
        );
        assert!(
            (registry.uncertainty_multiplier(LaneKind::Leader, None) - 1.0).abs() < f64::EPSILON
        );
        assert!(registry.declines().is_empty());
    }

    #[test]
    fn every_disabled_lane_publishes_a_complete_reason_fact() {
        let envelope = envelope();
        let mut registry = LaneRegistry::new(4).expect("registry");
        let failure = envelope.evaluate(&observation(9 * SECOND, 0.0));
        registry
            .record(
                LaneKind::OfficialRelay,
                None,
                7 * SECOND,
                &failure,
                &envelope,
            )
            .expect("record");
        let declines = registry.declines();
        assert_eq!(declines.len(), 1);
        let fact = &declines[0];
        assert_eq!(fact.code, "MODEL_STALE");
        assert_eq!(fact.scope, ReasonScope::Lane(LaneKind::OfficialRelay));
        assert_eq!(fact.observed_at.raw(), 7 * SECOND);
        assert!(fact.measured_value.is_some());
        assert!(fact.threshold_or_margin.is_some());
        assert!(fact.recovery_condition.contains("mesh-nowcast"));
        assert_eq!(fact.fail_count, 1);
        assert_eq!(fact.recent_pass_rate.raw(), 0);
        assert!(fact.validate().is_ok());
    }

    #[test]
    fn the_mathematical_engine_can_never_raise_a_global_hard_fault() {
        let envelope = envelope();
        let mut registry = LaneRegistry::new(8).expect("registry");
        let failure = envelope.evaluate(&observation(60 * SECOND, 0.0));
        for lane in [
            LaneKind::KalshiBook,
            LaneKind::OfficialRelay,
            LaneKind::ConstituentMesh,
            LaneKind::Leader,
            LaneKind::PredictedOfficial,
            LaneKind::PredictionMarket,
            LaneKind::PublicTrade,
            LaneKind::OptionalDirectCf,
            LaneKind::OptionalContext,
            LaneKind::BaselineExtremum,
            LaneKind::ResponseKernel,
            LaneKind::Phase,
            LaneKind::Signature,
        ] {
            for step in 0..10 {
                registry
                    .record(lane, None, step * SECOND, &failure, &envelope)
                    .expect("record");
            }
        }
        // Every lane is excluded and the registry still refuses to invent a global
        // fault; that decision belongs to the coordinator with exposure truth.
        assert_eq!(registry.health(10 * SECOND).len(), 13);
        assert!(
            registry
                .health(10 * SECOND)
                .iter()
                .all(|health| health.status == HealthStatus::Excluded)
        );
        assert!(
            registry
                .health(10 * SECOND)
                .iter()
                .all(|health| health.status != HealthStatus::HardFault)
        );
    }

    #[test]
    fn an_envelope_that_would_tighten_uncertainty_is_rejected() {
        let mut bad = envelope();
        bad.degraded_uncertainty_multiplier = 0.5;
        assert!(bad.validate().is_err());
        let mut zero = envelope();
        zero.recovery_passes = 0;
        assert!(zero.validate().is_err());
        assert!(LaneRegistry::new(0).is_err());
    }

    #[test]
    fn the_recent_rate_window_is_bounded() {
        let envelope = envelope();
        let mut registry = LaneRegistry::new(4).expect("registry");
        let failure = envelope.evaluate(&observation(9 * SECOND, 0.0));
        for step in 0..4 {
            registry
                .record(LaneKind::Phase, None, step * SECOND, &failure, &envelope)
                .expect("record");
        }
        for step in 4..8 {
            registry
                .record(
                    LaneKind::Phase,
                    None,
                    step * SECOND,
                    &EnvelopeVerdict::Inside,
                    &envelope,
                )
                .expect("record");
        }
        let health = registry.health(8 * SECOND);
        let phase = health
            .iter()
            .find(|h| h.lane == LaneKind::Phase)
            .expect("phase lane");
        // The last four observations all passed, so the windowed rate is one.
        assert_eq!(phase.reasons[0].recent_pass_rate.raw(), PPM_ONE);
        assert_eq!(phase.reasons[0].fail_count, 4);
        assert_eq!(phase.reasons[0].pass_count, 4);
        assert_eq!(phase.age_ns, Some(SECOND));
    }
}
