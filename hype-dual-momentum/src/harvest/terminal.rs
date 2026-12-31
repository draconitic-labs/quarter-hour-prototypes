//! Evidence-bounded strong-form terminal bridge.
//!
//! Direction has one typed cause: the official HYPE RTI relative to the
//! generation's published floor strike. This module never mutates inventory.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::domain::ContractSide;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HypeRtiSample {
    pub value: Decimal,
    pub upstream_unix_ms: i64,
    pub received_unix_ms: i64,
    pub sequence: u64,
    pub trailing_60s: Option<Decimal>,
    pub final_window_average: Option<Decimal>,
    pub final_window_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalBridgeConfig {
    pub decision_ttc_seconds: i64,
    pub decision_tolerance_seconds: i64,
    pub separation_threshold: Decimal,
    pub max_reference_age_ms: i64,
    pub max_book_age_ms: i64,
    pub direct_min_samples_for_live: u64,
}

impl Default for TerminalBridgeConfig {
    fn default() -> Self {
        Self {
            decision_ttc_seconds: 120,
            decision_tolerance_seconds: 5,
            separation_threshold: Decimal::new(15, 4),
            max_reference_age_ms: 3_000,
            max_book_age_ms: 3_000,
            direct_min_samples_for_live: 3_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveEvidenceGate {
    pub direct_samples: u64,
    pub losses: u64,
    pub mean_net_cents: Option<Decimal>,
    pub conservative_net_cents: Option<Decimal>,
    pub artifact_sha256: Option<String>,
    pub fee_verified: bool,
    pub missingness_checked: bool,
}

impl Default for LiveEvidenceGate {
    fn default() -> Self {
        // No production evidence is implied by construction. A sealed
        // evaluator artifact must be loaded explicitly before this can turn
        // GREEN; the historical 70-row reproduction remains a research memo.
        Self {
            direct_samples: 0,
            losses: 0,
            mean_net_cents: None,
            conservative_net_cents: None,
            artifact_sha256: None,
            fee_verified: false,
            missingness_checked: false,
        }
    }
}

impl LiveEvidenceGate {
    pub fn allows_live(&self, minimum_samples: u64) -> bool {
        self.direct_samples >= minimum_samples
            && self
                .artifact_sha256
                .as_deref()
                .is_some_and(|hash| hash.len() == 64)
            && self.fee_verified
            && self.missingness_checked
            && self
                .conservative_net_cents
                .is_some_and(|value| value >= Decimal::ZERO)
    }

    pub fn reason(&self, minimum_samples: u64) -> String {
        if self.allows_live(minimum_samples) {
            return "GREEN: sealed direct-tail evidence permits live terminal entry".into();
        }
        format!(
            "RED: direct tail gate {}/{} samples, {} losses; sealed conservative expectancy, fee verification, and missingness check required",
            self.direct_samples, minimum_samples, self.losses
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TerminalPhase {
    AwaitingWindow,
    Qualified,
    Attempted,
    Holding,
    Settled,
    Missed,
    Blocked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalSignal {
    pub side: ContractSide,
    pub separation: Decimal,
    pub rti: Decimal,
    pub strike: Decimal,
    pub ttc_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalView {
    pub generation: String,
    pub phase: TerminalPhase,
    pub reason: String,
    pub reference: Option<HypeRtiSample>,
    pub separation: Option<Decimal>,
    pub selected_side: Option<ContractSide>,
    pub attempted: bool,
}

#[derive(Debug, Clone)]
pub struct TerminalBridge {
    config: TerminalBridgeConfig,
    generation: String,
    phase: TerminalPhase,
    reason: String,
    reference: Option<HypeRtiSample>,
    signal: Option<TerminalSignal>,
    attempted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TerminalEvaluation {
    Wait(String),
    Signal(TerminalSignal),
    Refuse(String),
}

impl TerminalBridge {
    pub fn new(config: TerminalBridgeConfig) -> Self {
        Self {
            config,
            generation: "unbound".into(),
            phase: TerminalPhase::AwaitingWindow,
            reason: "awaiting exact contract, official RTI, and decision window".into(),
            reference: None,
            signal: None,
            attempted: false,
        }
    }

    pub fn reset_generation(&mut self, generation: impl Into<String>) {
        self.generation = generation.into();
        self.phase = TerminalPhase::AwaitingWindow;
        self.reason = "awaiting 120-second terminal decision window".into();
        self.reference = None;
        self.signal = None;
        self.attempted = false;
    }

    pub fn observe_reference(&mut self, sample: HypeRtiSample) {
        if self
            .reference
            .as_ref()
            .is_some_and(|current| sample.upstream_unix_ms < current.upstream_unix_ms)
        {
            return;
        }
        self.reference = Some(sample);
    }

    pub fn evaluate(
        &mut self,
        now_unix_ms: i64,
        close_unix_ms: i64,
        strike: Option<Decimal>,
        book_received_unix_ms: Option<i64>,
        book_sequence_valid: bool,
    ) -> TerminalEvaluation {
        if self.attempted
            || matches!(
                self.phase,
                TerminalPhase::Settled | TerminalPhase::Missed | TerminalPhase::Blocked
            )
        {
            return TerminalEvaluation::Wait(
                "terminal decision is already final for generation".into(),
            );
        }
        let ttc_ms = close_unix_ms.saturating_sub(now_unix_ms);
        let center = self.config.decision_ttc_seconds * 1_000;
        let tolerance = self.config.decision_tolerance_seconds * 1_000;
        // Faithful online analogue of the retrospective nearest-120s cell:
        // never decide early, then consume exactly the first observation in
        // [120-tolerance, 120]. A jump through the band is a missed window.
        if ttc_ms > center {
            return self.wait("before terminal decision window");
        }
        if ttc_ms < center - tolerance {
            self.phase = TerminalPhase::Missed;
            self.reason = "terminal decision window missed".into();
            return TerminalEvaluation::Refuse(self.reason.clone());
        }
        let Some(strike) = strike.filter(|value| *value > Decimal::ZERO) else {
            return self.wait("waiting for positive venue floor strike");
        };
        if !book_sequence_valid {
            return self.wait("waiting for sequence-valid book");
        }
        let Some(book_ms) = book_received_unix_ms else {
            return self.wait("waiting for executable book");
        };
        if now_unix_ms.saturating_sub(book_ms) > self.config.max_book_age_ms {
            return self.wait("waiting for fresh executable book");
        }
        let Some(reference) = self.reference.clone() else {
            return self.wait("waiting for official HYPEUSD_RTI");
        };
        if now_unix_ms.saturating_sub(reference.received_unix_ms) > self.config.max_reference_age_ms
        {
            return self.wait("waiting for fresh official HYPEUSD_RTI");
        }
        let separation = (reference.value - strike) / strike;
        if separation.abs() < self.config.separation_threshold {
            self.phase = TerminalPhase::Missed;
            self.reason = "first terminal sample is below prespecified RTI separation".into();
            return TerminalEvaluation::Refuse(self.reason.clone());
        }
        let side = if separation >= Decimal::ZERO {
            ContractSide::Yes
        } else {
            ContractSide::No
        };
        let signal = TerminalSignal {
            side,
            separation,
            rti: reference.value,
            strike,
            ttc_ms,
        };
        self.phase = TerminalPhase::Qualified;
        self.reason = format!(
            "qualified {:?}: |d|={} >= {} at {}ms TTC",
            side,
            separation.abs(),
            self.config.separation_threshold,
            ttc_ms
        );
        self.signal = Some(signal.clone());
        TerminalEvaluation::Signal(signal)
    }

    pub fn mark_attempted(&mut self) {
        self.attempted = true;
        self.phase = TerminalPhase::Attempted;
        self.reason = "one terminal order attempted; duplicate entry disabled".into();
    }

    pub fn mark_holding(&mut self) {
        self.phase = TerminalPhase::Holding;
        self.reason = "holding terminal position to venue determination".into();
    }

    pub fn mark_settled(&mut self, reason: impl Into<String>) {
        self.phase = TerminalPhase::Settled;
        self.reason = reason.into();
    }

    pub fn view(&self) -> TerminalView {
        TerminalView {
            generation: self.generation.clone(),
            phase: self.phase.clone(),
            reason: self.reason.clone(),
            reference: self.reference.clone(),
            separation: self.signal.as_ref().map(|signal| signal.separation),
            selected_side: self.signal.as_ref().map(|signal| signal.side),
            attempted: self.attempted,
        }
    }

    fn wait(&mut self, reason: &str) -> TerminalEvaluation {
        self.phase = TerminalPhase::AwaitingWindow;
        self.reason = reason.into();
        TerminalEvaluation::Wait(reason.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(value: Decimal, received_unix_ms: i64) -> HypeRtiSample {
        HypeRtiSample {
            value,
            upstream_unix_ms: received_unix_ms - 20,
            received_unix_ms,
            sequence: 7,
            trailing_60s: None,
            final_window_average: None,
            final_window_count: 0,
        }
    }

    #[test]
    fn yes_and_no_terminal_signals_are_symmetric_and_one_shot() {
        let mut yes = TerminalBridge::new(TerminalBridgeConfig::default());
        yes.reset_generation("Y");
        yes.observe_reference(sample(Decimal::new(1002, 1), 880_000));
        let out = yes.evaluate(
            880_000,
            1_000_000,
            Some(Decimal::from(100)),
            Some(879_900),
            true,
        );
        assert!(matches!(
            out,
            TerminalEvaluation::Signal(TerminalSignal {
                side: ContractSide::Yes,
                ..
            })
        ));
        yes.mark_attempted();
        assert!(matches!(
            yes.evaluate(
                881_000,
                1_000_000,
                Some(Decimal::from(100)),
                Some(880_900),
                true
            ),
            TerminalEvaluation::Wait(_)
        ));

        let mut no = TerminalBridge::new(TerminalBridgeConfig::default());
        no.reset_generation("N");
        no.observe_reference(sample(Decimal::new(998, 1), 880_000));
        assert!(matches!(
            no.evaluate(
                880_000,
                1_000_000,
                Some(Decimal::from(100)),
                Some(879_900),
                true
            ),
            TerminalEvaluation::Signal(TerminalSignal {
                side: ContractSide::No,
                ..
            })
        ));
    }

    #[test]
    fn stale_gapped_and_missed_inputs_fail_closed() {
        let mut bridge = TerminalBridge::new(TerminalBridgeConfig::default());
        bridge.reset_generation("G");
        bridge.observe_reference(sample(Decimal::new(1002, 1), 870_000));
        assert!(matches!(
            bridge.evaluate(
                880_000,
                1_000_000,
                Some(Decimal::from(100)),
                Some(879_900),
                true
            ),
            TerminalEvaluation::Wait(_)
        ));

        let mut gapped = TerminalBridge::new(TerminalBridgeConfig::default());
        gapped.reset_generation("gap");
        gapped.observe_reference(sample(Decimal::new(1002, 1), 880_000));
        assert!(matches!(
            gapped.evaluate(
                880_000,
                1_000_000,
                Some(Decimal::from(100)),
                Some(879_900),
                false
            ),
            TerminalEvaluation::Wait(_)
        ));
        assert!(matches!(
            gapped.evaluate(
                886_000,
                1_000_000,
                Some(Decimal::from(100)),
                Some(885_900),
                false
            ),
            TerminalEvaluation::Refuse(_)
        ));

        let mut missed = TerminalBridge::new(TerminalBridgeConfig::default());
        missed.reset_generation("missed");
        missed.observe_reference(sample(Decimal::new(1002, 1), 900_000));
        assert!(matches!(
            missed.evaluate(
                900_000,
                1_000_000,
                Some(Decimal::from(100)),
                Some(899_900),
                true
            ),
            TerminalEvaluation::Refuse(_)
        ));
    }

    #[test]
    fn first_at_or_below_120s_is_the_only_decision_sample() {
        let mut weak = TerminalBridge::new(TerminalBridgeConfig::default());
        weak.reset_generation("weak");
        weak.observe_reference(sample(Decimal::new(1001, 1), 880_000));
        assert!(matches!(
            weak.evaluate(
                874_000,
                1_000_000,
                Some(Decimal::from(100)),
                Some(873_900),
                true
            ),
            TerminalEvaluation::Wait(_)
        ));
        assert!(matches!(
            weak.evaluate(
                880_000,
                1_000_000,
                Some(Decimal::from(100)),
                Some(879_900),
                true
            ),
            TerminalEvaluation::Refuse(_)
        ));
        weak.observe_reference(sample(Decimal::new(1002, 1), 881_000));
        assert!(matches!(
            weak.evaluate(
                881_000,
                1_000_000,
                Some(Decimal::from(100)),
                Some(880_900),
                true
            ),
            TerminalEvaluation::Wait(_)
        ));

        let mut jumped = TerminalBridge::new(TerminalBridgeConfig::default());
        jumped.reset_generation("jumped");
        jumped.observe_reference(sample(Decimal::new(1002, 1), 886_000));
        assert!(matches!(
            jumped.evaluate(
                886_000,
                1_000_000,
                Some(Decimal::from(100)),
                Some(885_900),
                true
            ),
            TerminalEvaluation::Refuse(_)
        ));
    }

    #[test]
    fn default_live_gate_is_red_and_not_config_bypassable() {
        let gate = LiveEvidenceGate::default();
        assert_eq!(gate.direct_samples, 0);
        assert!(gate.mean_net_cents.is_none());
        assert!(!gate.allows_live(TerminalBridgeConfig::default().direct_min_samples_for_live));
        assert!(gate.reason(3_000).starts_with("RED:"));
    }
}
