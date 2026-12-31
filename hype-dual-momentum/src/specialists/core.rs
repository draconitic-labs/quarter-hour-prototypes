use rust_decimal::{
    prelude::{FromPrimitive, ToPrimitive},
    Decimal,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{domain::NormalizedEvent, features::FeatureFrame, state::BotState};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpecialistSignal {
    pub specialist: String,
    /// Positive supports YES, negative supports NO. This contributes to target
    /// size and urgency; it never grants or denies permission to recognize a turn.
    pub directional_evidence: Decimal,
    pub turn_up: Decimal,
    pub turn_down: Decimal,
    pub resumed_up: Decimal,
    pub resumed_down: Decimal,
    pub quality: Decimal,
    pub urgency_delta: Decimal,
    pub evidence_id: Uuid,
    pub reasons: Vec<String>,
}

impl SpecialistSignal {
    pub fn neutral(specialist: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            specialist: specialist.into(),
            directional_evidence: Decimal::ZERO,
            turn_up: Decimal::ZERO,
            turn_down: Decimal::ZERO,
            resumed_up: Decimal::ZERO,
            resumed_down: Decimal::ZERO,
            quality: Decimal::ZERO,
            urgency_delta: Decimal::ZERO,
            evidence_id: Uuid::new_v4(),
            reasons: vec![reason.into()],
        }
    }

    pub fn weighted_evidence(&self) -> Decimal {
        self.directional_evidence * clamp01(self.quality)
    }
}

pub trait Specialist: Send {
    fn name(&self) -> &'static str;
    fn observe(&mut self, _event: &NormalizedEvent, _state: &BotState) {}
    fn evaluate(&mut self, state: &BotState, features: &FeatureFrame) -> SpecialistSignal;
}

pub fn metric(state: &BotState, namespace: &str, name: &str) -> Option<Decimal> {
    state
        .slower_regime
        .metrics
        .get(&format!("{namespace}:{name}"))
        .map(|metric| metric.value)
}

pub fn normalized_difference(left: Decimal, right: Decimal) -> Decimal {
    let denominator = left.abs() + right.abs();
    if denominator.is_zero() {
        Decimal::ZERO
    } else {
        clamp_signed((left - right) / denominator)
    }
}

pub fn clamp01(value: Decimal) -> Decimal {
    value.max(Decimal::ZERO).min(Decimal::ONE)
}

pub fn clamp_signed(value: Decimal) -> Decimal {
    value.max(-Decimal::ONE).min(Decimal::ONE)
}

pub fn presence_quality(values: &[Option<Decimal>]) -> Decimal {
    if values.is_empty() {
        return Decimal::ZERO;
    }
    let present = values.iter().filter(|value| value.is_some()).count();
    Decimal::from(present as u64) / Decimal::from(values.len() as u64)
}

pub fn positive_unit(value: Option<Decimal>) -> Decimal {
    clamp01(value.unwrap_or(Decimal::ZERO))
}

pub fn smooth_signed(value: Decimal, scale: Decimal) -> Decimal {
    let value_f64 = value.to_f64().unwrap_or_default();
    let scale_f64 = scale.abs().to_f64().unwrap_or(1.0).max(1e-12);
    Decimal::from_f64((value_f64 / scale_f64).tanh()).unwrap_or(Decimal::ZERO)
}

#[derive(Debug, Clone, Copy)]
pub enum SpecialistMode {
    Directional,
    QualityOnly,
}

#[derive(Debug, Clone)]
pub struct MetricTerm {
    pub namespace: &'static str,
    pub name: &'static str,
    pub weight: Decimal,
    pub expected_scale: Decimal,
}

impl MetricTerm {
    pub fn new(
        namespace: &'static str,
        name: &'static str,
        weight: Decimal,
        expected_scale: Decimal,
    ) -> Self {
        Self {
            namespace,
            name,
            weight,
            expected_scale,
        }
    }
}

pub struct ConfiguredSpecialist {
    pub specialist_name: &'static str,
    pub blueprint_purpose: &'static str,
    pub mode: SpecialistMode,
    pub terms: Vec<MetricTerm>,
    pub quality_metrics: Vec<(&'static str, &'static str)>,
    pub urgency_multiplier: Decimal,
}

impl ConfiguredSpecialist {
    pub fn new(
        specialist_name: &'static str,
        blueprint_purpose: &'static str,
        mode: SpecialistMode,
        terms: Vec<MetricTerm>,
        quality_metrics: Vec<(&'static str, &'static str)>,
        urgency_multiplier: Decimal,
    ) -> Self {
        Self {
            specialist_name,
            blueprint_purpose,
            mode,
            terms,
            quality_metrics,
            urgency_multiplier,
        }
    }
}

impl Specialist for ConfiguredSpecialist {
    fn name(&self) -> &'static str {
        self.specialist_name
    }

    fn evaluate(&mut self, state: &BotState, features: &FeatureFrame) -> SpecialistSignal {
        let term_values: Vec<Option<Decimal>> = self
            .terms
            .iter()
            .map(|term| metric(state, term.namespace, term.name))
            .collect();
        let quality_values: Vec<Option<Decimal>> = self
            .quality_metrics
            .iter()
            .map(|(namespace, name)| metric(state, namespace, name))
            .collect();
        let term_presence = if matches!(self.mode, SpecialistMode::QualityOnly) {
            Decimal::ONE
        } else {
            presence_quality(&term_values)
        };
        let quality_presence = if quality_values.is_empty() {
            Decimal::ONE
        } else {
            presence_quality(&quality_values)
        };
        let quality_level = if quality_values.is_empty() {
            Decimal::ONE
        } else {
            let sum: Decimal = quality_values.iter().flatten().copied().map(clamp01).sum();
            if quality_values.iter().flatten().count() == 0 {
                Decimal::ZERO
            } else {
                sum / Decimal::from(quality_values.iter().flatten().count() as u64)
            }
        };
        let quality = clamp01(term_presence * quality_presence * quality_level);

        let mut raw = Decimal::ZERO;
        let mut reasons = vec![self.blueprint_purpose.to_owned()];
        for (term, value) in self.terms.iter().zip(term_values.iter()) {
            if let Some(value) = value {
                let normalized = smooth_signed(*value, term.expected_scale.max(Decimal::new(1, 9)));
                raw += term.weight * normalized;
                reasons.push(format!(
                    "{}:{}={} normalized={} weight={}",
                    term.namespace, term.name, value, normalized, term.weight
                ));
            } else {
                reasons.push(format!("{}:{} unavailable", term.namespace, term.name));
            }
        }

        let directional_evidence = match self.mode {
            SpecialistMode::Directional => clamp_signed(raw),
            SpecialistMode::QualityOnly => Decimal::ZERO,
        };
        let strongest_turn_up = features
            .scales
            .iter()
            .map(|scale| scale.leg.turn_up.max(scale.leg.exhaustion * scale.leg.rise))
            .max()
            .unwrap_or(Decimal::ZERO);
        let strongest_turn_down = features
            .scales
            .iter()
            .map(|scale| {
                scale
                    .leg
                    .turn_down
                    .max(scale.leg.exhaustion * scale.leg.fall)
            })
            .max()
            .unwrap_or(Decimal::ZERO);
        let strongest_resumed_up = features
            .scales
            .iter()
            .map(|scale| scale.leg.resumed_up)
            .max()
            .unwrap_or(Decimal::ZERO);
        let strongest_resumed_down = features
            .scales
            .iter()
            .map(|scale| scale.leg.resumed_down)
            .max()
            .unwrap_or(Decimal::ZERO);

        SpecialistSignal {
            specialist: self.specialist_name.to_owned(),
            directional_evidence,
            turn_up: clamp01(directional_evidence.max(Decimal::ZERO) * strongest_turn_up),
            turn_down: clamp01((-directional_evidence).max(Decimal::ZERO) * strongest_turn_down),
            resumed_up: clamp01(directional_evidence.max(Decimal::ZERO) * strongest_resumed_up),
            resumed_down: clamp01(
                (-directional_evidence).max(Decimal::ZERO) * strongest_resumed_down,
            ),
            quality,
            urgency_delta: clamp01(directional_evidence.abs() * self.urgency_multiplier),
            evidence_id: Uuid::new_v4(),
            reasons,
        }
    }
}
