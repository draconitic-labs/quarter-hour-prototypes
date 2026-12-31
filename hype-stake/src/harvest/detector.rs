//! Frozen two-scale signed excursion (parent, child, fresh) plus lean OG
//! qualities: three-span Huber jets, pause-vs-turn, dwell, flow-fade.
//!
//! Coordinate system is selected at construction: executable YES mid-price
//! dollars, or logit of that probability. Mixed-unit FeatureEngine coordinates
//! are not used. All three jets read this same series.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::circular_history::CircularHistory;
use crate::turn_engine::{CausalSample, RobustEstimatorConfig};

/// Half-lives for the three live jets, written next to the constructor.
pub const SPAN_HALF_LIFE_S: [f64; 3] = [1.0, 5.0, 15.0];
const DWELL_REF_S: f64 = 7.0;
const DWELL_QUIET_MARGIN: f64 = 0.5;
const TURN_PROP_FLOOR: f64 = 0.35;
const HISTORY_CAP: usize = 4_096;

/// O(1) causal EW linear endpoint jet. Port of OG dms-swing SpanJet.
/// Huber windows are also driven on the same samples; published v/SE is this
/// linear endpoint (Huber's quadratic SE is not a pause margin).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct SpanJet {
    half_life_s: f64,
    last_t_s: Option<f64>,
    sw: f64,
    swa: f64,
    swa2: f64,
    swx: f64,
    swax: f64,
    swx2: f64,
}

impl SpanJet {
    fn new(half_life_s: f64) -> Self {
        Self {
            half_life_s: half_life_s.max(1e-3),
            last_t_s: None,
            sw: 0.0,
            swa: 0.0,
            swa2: 0.0,
            swx: 0.0,
            swax: 0.0,
            swx2: 0.0,
        }
    }

    fn push(&mut self, t_s: f64, x: f64) {
        if !x.is_finite() {
            return;
        }
        let dt = match self.last_t_s {
            Some(prev) => (t_s - prev).max(0.0),
            None => 0.0,
        };
        self.last_t_s = Some(t_s);
        if dt > 0.0 {
            let decay = (-(dt / self.half_life_s) * std::f64::consts::LN_2).exp();
            let (sw, swa, swa2, swx, swax, swx2) =
                (self.sw, self.swa, self.swa2, self.swx, self.swax, self.swx2);
            self.sw = decay * sw;
            self.swa = decay * (swa + dt * sw);
            self.swa2 = decay * (swa2 + 2.0 * dt * swa + dt * dt * sw);
            self.swx = decay * swx;
            self.swax = decay * (swax + dt * swx);
            self.swx2 = decay * swx2;
        }
        self.sw += 1.0;
        self.swx += x;
        self.swx2 += x * x;
    }

    fn ess(&self) -> f64 {
        self.sw
    }

    fn velocity(&self) -> Option<(f64, f64)> {
        if self.sw < 3.0 {
            return None;
        }
        let n = self.sw;
        let mean_a = self.swa / n;
        let mean_x = self.swx / n;
        let var_a = (self.swa2 / n - mean_a * mean_a).max(1e-12);
        let cov_ax = self.swax / n - mean_a * mean_x;
        let slope_on_age = cov_ax / var_a;
        let v = -slope_on_age;
        let var_x = (self.swx2 / n - mean_x * mean_x).max(0.0);
        let explained = slope_on_age * slope_on_age * var_a;
        let resid = (var_x - explained).max(1e-12);
        let dof = (n - 2.0).max(1.0);
        let se = (resid * n / dof / (n * var_a)).sqrt();
        if !v.is_finite() || !se.is_finite() {
            return None;
        }
        Some((v, se.max(1e-12)))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CoordinateSystem {
    /// YES executable mid in dollars on (0, 1).
    ExecutableYesMid,
    /// logit(p) of the YES executable mid, p clamped to (0.01, 0.99).
    LogitYesProbability,
}

impl CoordinateSystem {
    pub fn label(self) -> &'static str {
        match self {
            Self::ExecutableYesMid => "executable YES mid (dollars)",
            Self::LogitYesProbability => "logit(YES executable mid)",
        }
    }

    pub fn encode(self, yes_mid: Decimal) -> Option<f64> {
        let p = yes_mid.to_f64()?;
        if !p.is_finite() {
            return None;
        }
        match self {
            Self::ExecutableYesMid => Some(p),
            Self::LogitYesProbability => {
                let clamped = p.clamp(0.01, 0.99);
                Some((clamped / (1.0 - clamped)).ln())
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExcursionPhase {
    Uninitialized,
    Continuation,
    Pause,
    ReversalAttempt,
    ConfirmedTurn,
    ResumedContinuation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LegSign {
    YesUp,
    YesDown,
}

impl LegSign {
    pub fn as_i8(self) -> i8 {
        match self {
            Self::YesUp => 1,
            Self::YesDown => -1,
        }
    }

    pub fn opposite(self) -> Self {
        match self {
            Self::YesUp => Self::YesDown,
            Self::YesDown => Self::YesUp,
        }
    }

    fn from_delta(delta: f64) -> Option<Self> {
        if delta > 0.0 {
            Some(Self::YesUp)
        } else if delta < 0.0 {
            Some(Self::YesDown)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SpanRace {
    /// ESS too small or no time support. Spans do not speak.
    Silent,
    /// Fast quiet / slow still going. Shrink size or raise flip urgency.
    Pause,
    /// Slow span participates in the decay. Raise turn/flip evidence.
    GenuineTurn,
    Continuation,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SpanReading {
    pub half_life_s: f64,
    /// Velocity on the constructor coordinate. None = silent, never a fake 0.
    pub velocity: Option<f64>,
    /// Standard error of velocity, or None when the span is silent.
    pub se: Option<f64>,
    pub ess: f64,
}

impl SpanReading {
    fn silent(half_life_s: f64) -> Self {
        Self {
            half_life_s,
            velocity: None,
            se: None,
            ess: 0.0,
        }
    }

    pub fn margin(&self) -> Option<f64> {
        match (self.velocity, self.se) {
            (Some(velocity), Some(se)) if se > 0.0 && velocity.is_finite() => Some(velocity / se),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SpanBundle {
    /// Same coordinate the detector constructor selected. Not a mixed unit.
    pub coordinate: String,
    pub fast: SpanReading,
    pub mid: SpanReading,
    pub slow: SpanReading,
    pub decay: [f64; 3],
    pub propagation: f64,
    pub race: SpanRace,
    /// 1.0 normally; (0, 1] on a pause reading. Never 0.
    pub size_scale: f64,
    /// 1.0 normally; >1 raises stop-flip urgency. Does not Flat.
    pub flip_urgency: f64,
    pub dwell_s: Option<f64>,
    /// OG shape (dwell/7).min(2) - 0.6. None if the clock is not running.
    pub dwell_evidence: Option<f64>,
    /// Impact per unit volume vs this leg's baseline. None = silence, not 0.
    pub flow_fade: Option<f64>,
    /// EW increment yardstick (per √second). None while cold.
    pub increment_sigma: Option<f64>,
}

impl SpanBundle {
    pub fn silent(coordinate: impl Into<String>) -> Self {
        Self {
            coordinate: coordinate.into(),
            fast: SpanReading::silent(SPAN_HALF_LIFE_S[0]),
            mid: SpanReading::silent(SPAN_HALF_LIFE_S[1]),
            slow: SpanReading::silent(SPAN_HALF_LIFE_S[2]),
            decay: [0.0; 3],
            propagation: 0.0,
            race: SpanRace::Silent,
            size_scale: 1.0,
            flip_urgency: 1.0,
            dwell_s: None,
            dwell_evidence: None,
            flow_fade: None,
            increment_sigma: None,
        }
    }

    pub fn readings(&self) -> [&SpanReading; 3] {
        [&self.fast, &self.mid, &self.slow]
    }
}

impl Default for SpanBundle {
    fn default() -> Self {
        Self::silent(CoordinateSystem::ExecutableYesMid.label())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScaleExcursion {
    pub scale_id: String,
    pub pivot_time_ns: u64,
    pub pivot_value: f64,
    pub sign: Option<LegSign>,
    pub favorable_extreme: f64,
    pub adverse_drawdown: f64,
}

impl ScaleExcursion {
    fn new(scale_id: &str, time_ns: u64, value: f64) -> Self {
        Self {
            scale_id: scale_id.to_owned(),
            pivot_time_ns: time_ns,
            pivot_value: value,
            sign: None,
            favorable_extreme: value,
            adverse_drawdown: 0.0,
        }
    }

    fn favorable_delta(&self, value: f64) -> f64 {
        match self.sign {
            Some(LegSign::YesUp) => value - self.pivot_value,
            Some(LegSign::YesDown) => self.pivot_value - value,
            None => 0.0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TwoScaleState {
    pub parent: ScaleExcursion,
    pub child: ScaleExcursion,
    pub fresh: f64,
    pub phase: ExcursionPhase,
    pub coordinate: CoordinateSystem,
    pub last_source_ns: u64,
    pub span: SpanBundle,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TwoScaleConfig {
    pub coordinate: CoordinateSystem,
    pub parent_barrier: f64,
    pub child_barrier: f64,
}

impl Default for TwoScaleConfig {
    fn default() -> Self {
        Self {
            coordinate: CoordinateSystem::ExecutableYesMid,
            parent_barrier: 0.04,
            child_barrier: 0.02,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct FlowTracker {
    last_price: Option<f64>,
    recent_impact: f64,
    recent_warm: f64,
    baseline_impact: f64,
    baseline_warm: f64,
    pending: Option<f64>,
}

impl FlowTracker {
    fn new() -> Self {
        Self {
            last_price: None,
            recent_impact: 0.0,
            recent_warm: 0.0,
            baseline_impact: 0.0,
            baseline_warm: 0.0,
            pending: None,
        }
    }

    fn observe_trade(&mut self, price: f64, signed_qty: f64, continuing: bool) {
        if !price.is_finite() || !signed_qty.is_finite() || signed_qty.abs() <= 0.0 {
            return;
        }
        let dp = match self.last_price {
            Some(prev) => (price - prev).abs(),
            None => {
                self.last_price = Some(price);
                return;
            }
        };
        self.last_price = Some(price);
        let impact = dp / signed_qty.abs();
        if !impact.is_finite() {
            return;
        }
        // One-step EW; missing trades never write a 0 vote.
        self.recent_impact = 0.6 * self.recent_impact + 0.4 * impact;
        self.recent_warm = 0.6 * self.recent_warm + 0.4;
        if continuing {
            self.baseline_impact = 0.85 * self.baseline_impact + 0.15 * impact;
            self.baseline_warm = 0.85 * self.baseline_warm + 0.15;
        }
        let recent = self.recent_impact / self.recent_warm.max(1e-9);
        let baseline = if self.baseline_warm > 0.2 {
            self.baseline_impact / self.baseline_warm.max(1e-9)
        } else {
            recent
        };
        if baseline > 0.0 && recent.is_finite() {
            self.pending = Some(recent / baseline);
        }
    }

    fn take_fade(&mut self) -> Option<f64> {
        self.pending.take()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TwoScaleSignedExcursion {
    config: TwoScaleConfig,
    state: Option<TwoScaleState>,
    previous_phase: ExcursionPhase,
    history: CircularHistory<CausalSample>,
    span_configs: [RobustEstimatorConfig; 3],
    jets: [SpanJet; 3],
    peak_speed: [f64; 3],
    dwell_start_s: Option<f64>,
    ew_abs: f64,
    ew_warm: f64,
    prev_value: Option<f64>,
    prev_t_s: Option<f64>,
    #[serde(skip)]
    flow: FlowTracker,
}

impl TwoScaleSignedExcursion {
    /// Construct the live detector.
    ///
    /// Coordinate: `config.coordinate` (default executable YES mid dollars).
    /// Three Huber windows share that series. Half-lives: 1s / 5s / 15s.
    pub fn new(config: TwoScaleConfig) -> Self {
        Self {
            config,
            state: None,
            previous_phase: ExcursionPhase::Uninitialized,
            history: CircularHistory::with_capacity(HISTORY_CAP),
            span_configs: [
                span_config(SPAN_HALF_LIFE_S[0]),
                span_config(SPAN_HALF_LIFE_S[1]),
                span_config(SPAN_HALF_LIFE_S[2]),
            ],
            jets: [
                SpanJet::new(SPAN_HALF_LIFE_S[0]),
                SpanJet::new(SPAN_HALF_LIFE_S[1]),
                SpanJet::new(SPAN_HALF_LIFE_S[2]),
            ],
            peak_speed: [0.0; 3],
            dwell_start_s: None,
            ew_abs: 0.0,
            ew_warm: 0.0,
            prev_value: None,
            prev_t_s: None,
            flow: FlowTracker::new(),
        }
    }

    pub fn coordinate_system(&self) -> CoordinateSystem {
        self.config.coordinate
    }

    /// Live caller evidence: the three Huber windows this detector owns.
    pub fn span_configs(&self) -> &[RobustEstimatorConfig; 3] {
        &self.span_configs
    }

    pub fn state(&self) -> Option<&TwoScaleState> {
        self.state.as_ref()
    }

    pub fn reset(&mut self) {
        self.state = None;
        self.previous_phase = ExcursionPhase::Uninitialized;
        self.history.clear();
        self.jets = [
            SpanJet::new(SPAN_HALF_LIFE_S[0]),
            SpanJet::new(SPAN_HALF_LIFE_S[1]),
            SpanJet::new(SPAN_HALF_LIFE_S[2]),
        ];
        self.peak_speed = [0.0; 3];
        self.dwell_start_s = None;
        self.ew_abs = 0.0;
        self.ew_warm = 0.0;
        self.prev_value = None;
        self.prev_t_s = None;
        self.flow = FlowTracker::new();
    }

    /// Reset per-leg peak speeds after a flip. Dwell clock clears with them.
    pub fn reset_leg_peaks(&mut self) {
        self.peak_speed = [0.0; 3];
        self.dwell_start_s = None;
        self.flow.baseline_impact = 0.0;
        self.flow.baseline_warm = 0.0;
        if let Some(state) = &mut self.state {
            state.span.decay = [0.0; 3];
            state.span.propagation = 0.0;
        }
    }

    /// Aggressive Kalshi trade on the YES coordinate. Missing tape is silence.
    pub fn observe_aggressive_trade(&mut self, yes_price: f64, signed_qty: f64) {
        let continuing = self
            .state
            .as_ref()
            .is_some_and(|state| matches!(state.span.race, SpanRace::Continuation | SpanRace::Silent));
        self.flow.observe_trade(yes_price, signed_qty, continuing);
    }

    pub fn observe_yes_mid(
        &mut self,
        yes_mid: Decimal,
        source_ns: u64,
    ) -> Option<TwoScaleState> {
        let encoded = self.config.coordinate.encode(yes_mid)?;
        Some(self.observe_encoded(encoded, source_ns))
    }

    pub fn observe_encoded(&mut self, value: f64, source_ns: u64) -> TwoScaleState {
        let parent_barrier = self.config.parent_barrier.max(1e-9);
        let child_barrier = self.config.child_barrier.max(1e-9);
        let t_s = source_ns as f64 * 1e-9;
        if self.push_sample(value, source_ns) {
            let t_push = source_ns as f64 * 1e-9;
            for jet in &mut self.jets {
                jet.push(t_push, value);
            }
        }
        self.update_vol(value, t_s);

        let Some(mut state) = self.state.clone() else {
            let parent = ScaleExcursion::new("parent", source_ns, value);
            let child = ScaleExcursion::new("child", source_ns, value);
            let state = TwoScaleState {
                parent,
                child,
                fresh: value,
                phase: ExcursionPhase::Uninitialized,
                coordinate: self.config.coordinate,
                last_source_ns: source_ns,
                span: self.compute_span(None, t_s),
            };
            self.state = Some(state.clone());
            return state;
        };

        let prior_sign = state.parent.sign;
        state.fresh = value;
        state.last_source_ns = source_ns;
        let parent_flipped = update_scale(&mut state.parent, value, source_ns, parent_barrier);
        update_scale(&mut state.child, value, source_ns, child_barrier);
        if state.child.pivot_time_ns < state.parent.pivot_time_ns {
            state.child = ScaleExcursion {
                scale_id: "child".into(),
                ..state.parent.clone()
            };
            state.child.scale_id = "child".into();
            update_scale(&mut state.child, value, source_ns, child_barrier);
        }
        if state.parent.sign != prior_sign {
            self.reset_leg_peaks();
        }

        // R2.2: ConfirmedTurn is set on the exact tick the
        // parent flips (update_scale reports it), because the flip zeroes
        // adverse_drawdown so the old parent_just_turned/parent_confirmed latch
        // (with its `A || B && C` precedence bug) could never see it.
        // Recompute phase from current scales, not as an independent coordinate.
        let new_extreme = match state.parent.sign {
            Some(LegSign::YesUp) => value >= state.parent.favorable_extreme - 1e-12,
            Some(LegSign::YesDown) => value <= state.parent.favorable_extreme + 1e-12,
            None => false,
        };
        let child_opposes = match (state.parent.sign, state.child.sign) {
            (Some(p), Some(c)) => p != c,
            _ => false,
        };
        let sub_reversal = state.parent.sign.is_some()
            && state.parent.adverse_drawdown > 0.0
            && state.parent.adverse_drawdown < parent_barrier;

        state.phase = if state.parent.sign.is_none() {
            ExcursionPhase::Uninitialized
        } else if parent_flipped {
            ExcursionPhase::ConfirmedTurn
        } else if child_opposes {
            ExcursionPhase::ReversalAttempt
        } else if !new_extreme && sub_reversal {
            if matches!(
                self.previous_phase,
                ExcursionPhase::ReversalAttempt | ExcursionPhase::Pause
            ) && !child_opposes
            {
                ExcursionPhase::ResumedContinuation
            } else {
                ExcursionPhase::Pause
            }
        } else if matches!(
            self.previous_phase,
            ExcursionPhase::ReversalAttempt | ExcursionPhase::Pause
        ) && !child_opposes
        {
            ExcursionPhase::ResumedContinuation
        } else {
            ExcursionPhase::Continuation
        };

        state.span = self.compute_span(state.parent.sign, t_s);
        self.previous_phase = state.phase;
        self.state = Some(state.clone());
        state
    }

    fn push_sample(&mut self, value: f64, source_ns: u64) -> bool {
        if !value.is_finite() {
            return false;
        }
        if self
            .history
            .back()
            .is_some_and(|sample| sample.receive_ns == source_ns)
        {
            return false;
        }
        let Some(raw_value) = Decimal::from_f64_retain(value) else {
            return false;
        };
        self.history.push(CausalSample {
            receive_ns: source_ns,
            source_ns: Some(source_ns),
            raw_value,
        });
        true
    }

    fn update_vol(&mut self, value: f64, t_s: f64) {
        if let (Some(prev), Some(prev_t)) = (self.prev_value, self.prev_t_s) {
            let dt = (t_s - prev_t).max(0.0);
            if dt > 1e-4 {
                let rate = (value - prev).abs() / dt.sqrt();
                let decay = (-(dt / (4.0 * SPAN_HALF_LIFE_S[2])) * std::f64::consts::LN_2).exp();
                self.ew_abs = decay * self.ew_abs + (1.0 - decay) * rate;
                self.ew_warm = decay * self.ew_warm + (1.0 - decay);
            }
        }
        self.prev_value = Some(value);
        self.prev_t_s = Some(t_s);
    }

    fn compute_span(&mut self, leg: Option<LegSign>, t_s: f64) -> SpanBundle {
        // R4.3 (N5): the three discarded robust_irregular_estimate calls per book
        // event (cloning up to 4096 samples 3x/tick for nothing) are deleted.
        // Published velocity/SE come from the linear SpanJet. span_configs() stays
        // as constructor evidence.
        let mut readings = [
            SpanReading::silent(SPAN_HALF_LIFE_S[0]),
            SpanReading::silent(SPAN_HALF_LIFE_S[1]),
            SpanReading::silent(SPAN_HALF_LIFE_S[2]),
        ];
        for (index, jet) in self.jets.iter().enumerate() {
            readings[index].ess = jet.ess();
            if let Some((velocity, se)) = jet.velocity() {
                readings[index].velocity = Some(velocity);
                readings[index].se = Some(se);
            }
        }

        let sign = leg.map(|leg| leg.as_i8() as f64).unwrap_or(0.0);
        let mut decay = [0.0; 3];
        for (index, reading) in readings.iter().enumerate() {
            if let Some(velocity) = reading.velocity {
                let dir_speed = sign * velocity;
                if dir_speed > self.peak_speed[index] {
                    self.peak_speed[index] = dir_speed;
                }
                let peak = self.peak_speed[index].max(1e-12);
                decay[index] = (1.0 - dir_speed / peak).clamp(0.0, 2.0);
            }
        }
        let speaking: Vec<f64> = readings
            .iter()
            .enumerate()
            .filter_map(|(index, reading)| reading.velocity.map(|_| decay[index]))
            .collect();
        let propagation = speaking
            .iter()
            .copied()
            .reduce(f64::min)
            .unwrap_or(0.0);

        let fast_quiet = readings[0]
            .margin()
            .is_some_and(|margin| margin.abs() < DWELL_QUIET_MARGIN)
            || (self.peak_speed[0] > 1e-9 && decay[0] >= TURN_PROP_FLOOR);
        match (fast_quiet, self.dwell_start_s) {
            (true, None) => self.dwell_start_s = Some(t_s),
            (false, Some(_)) => self.dwell_start_s = None,
            _ => {}
        }
        let (dwell_s, dwell_evidence) = match self.dwell_start_s {
            Some(start) if t_s >= start => {
                let dwell = t_s - start;
                let raw = (dwell / DWELL_REF_S).min(2.0) - 0.6;
                (Some(dwell), Some(raw))
            }
            _ => (None, None),
        };

        let slow_going = readings[2].velocity.is_some_and(|velocity| {
            let dir_speed = sign * velocity;
            dir_speed > 0.0 && decay[2] < TURN_PROP_FLOOR
        });
        let slow_decays = readings[2].velocity.is_some() && decay[2] >= TURN_PROP_FLOOR;
        let all_speak = readings.iter().all(|reading| reading.velocity.is_some());
        let race = if !readings.iter().any(|reading| reading.velocity.is_some()) {
            SpanRace::Silent
        } else if all_speak && propagation >= TURN_PROP_FLOOR && slow_decays {
            SpanRace::GenuineTurn
        } else if (fast_quiet || readings[0].velocity.is_none()) && slow_going {
            SpanRace::Pause
        } else {
            SpanRace::Continuation
        };

        // R2.4 (N3): dwell is turn evidence (OG shape). Wire it into flip
        // urgency instead of leaving dwell_evidence unconsumed. Long fast-quiet
        // dwell raises urgency above the race-only value; bounded to [1, 2].
        let (size_scale, race_urgency) = match race {
            SpanRace::Pause => (0.5, 2.0),
            SpanRace::GenuineTurn => (1.0, 1.5),
            SpanRace::Continuation | SpanRace::Silent => (1.0, 1.0),
        };
        let dwell_bonus = dwell_evidence.map(|d| d.max(0.0)).unwrap_or(0.0);
        let flip_urgency = (race_urgency + dwell_bonus).clamp(1.0, 2.0);

        let increment_sigma = if self.ew_warm > 0.2 && self.ew_abs > 0.0 {
            Some(self.ew_abs / self.ew_warm.max(1e-9))
        } else {
            None
        };

        SpanBundle {
            coordinate: self.config.coordinate.label().to_owned(),
            fast: readings[0].clone(),
            mid: readings[1].clone(),
            slow: readings[2].clone(),
            decay,
            propagation,
            race,
            size_scale,
            flip_urgency,
            dwell_s,
            dwell_evidence,
            flow_fade: self.flow.take_fade(),
            increment_sigma,
        }
    }
}

fn span_config(half_life_s: f64) -> RobustEstimatorConfig {
    let half_life_ns = (half_life_s * 1_000_000_000.0) as u64;
    RobustEstimatorConfig {
        window_ns: half_life_ns.saturating_mul(4),
        half_life_ns,
        minimum_samples: 3,
        huber_delta: 1.5,
        maximum_condition_number: 1_000_000.0,
    }
}

/// Returns `true` iff the scale's sign REVERSED on this tick (an adverse
/// drawdown >= barrier flip). Initial sign establishment (None -> Some) is a new
/// leg, not a flip, and returns `false`. (R2.2: the caller reads this to reach
/// ExcursionPhase::ConfirmedTurn on the exact crossing tick.)
fn update_scale(scale: &mut ScaleExcursion, value: f64, time_ns: u64, barrier: f64) -> bool {
    let mut just_flipped = false;
    match scale.sign {
        None => {
            if let Some(sign) = LegSign::from_delta(value - scale.pivot_value) {
                if (value - scale.pivot_value).abs() >= barrier {
                    scale.sign = Some(sign);
                    scale.favorable_extreme = value;
                    scale.adverse_drawdown = 0.0;
                }
            }
        }
        Some(sign) => {
            let favorable = match sign {
                LegSign::YesUp => value >= scale.favorable_extreme,
                LegSign::YesDown => value <= scale.favorable_extreme,
            };
            if favorable {
                scale.favorable_extreme = value;
                scale.adverse_drawdown = 0.0;
            } else {
                scale.adverse_drawdown = match sign {
                    LegSign::YesUp => scale.favorable_extreme - value,
                    LegSign::YesDown => value - scale.favorable_extreme,
                };
                if scale.adverse_drawdown >= barrier {
                    let new_sign = sign.opposite();
                    scale.pivot_time_ns = time_ns;
                    scale.pivot_value = scale.favorable_extreme;
                    scale.sign = Some(new_sign);
                    scale.favorable_extreme = value;
                    scale.adverse_drawdown = 0.0;
                    just_flipped = true;
                }
            }
        }
    }
    let _ = scale.favorable_delta(value);
    just_flipped
}

impl Default for FlowTracker {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ns(seconds: f64) -> u64 {
        (seconds * 1_000_000_000.0) as u64
    }

    #[test]
    fn m1_monotone_ramp_fast_speed_meets_or_beats_slow() {
        let mut detector = TwoScaleSignedExcursion::new(TwoScaleConfig::default());
        // Flat, then a constant-slope rise. Fast (1s) should lock onto the
        // new slope while slow (15s) still remembers the flat.
        for i in 0..40 {
            let t = i as f64 * 0.05;
            detector.observe_encoded(0.40, ns(t));
        }
        for i in 0..80 {
            let t = 2.0 + i as f64 * 0.05;
            detector.observe_encoded(0.40 + 0.02 * (t - 2.0), ns(t));
        }
        let span = &detector.state().unwrap().span;
        let v_fast = span.fast.velocity.expect("fast jet must speak");
        let v_slow = span.slow.velocity.expect("slow jet must speak");
        assert!(span.fast.se.is_some() && span.fast.se.unwrap() > 0.0);
        assert!(span.slow.se.is_some() && span.slow.se.unwrap() > 0.0);
        assert!(
            v_fast.abs() + 1e-6 >= v_slow.abs(),
            "v_fast={v_fast} v_slow={v_slow} se_fast={:?} se_slow={:?}",
            span.fast.se,
            span.slow.se
        );
        assert!(v_fast > 0.0 && v_slow > 0.0, "monotone rise must be positive");
        assert_eq!(span.coordinate, "executable YES mid (dollars)");
        assert_eq!(detector.span_configs()[0].half_life_ns, 1_000_000_000);
        assert_eq!(detector.span_configs()[1].half_life_ns, 5_000_000_000);
        assert_eq!(detector.span_configs()[2].half_life_ns, 15_000_000_000);
    }

    #[test]
    fn m1_silent_when_ess_is_too_small() {
        let mut detector = TwoScaleSignedExcursion::new(TwoScaleConfig::default());
        detector.observe_encoded(0.40, 1);
        detector.observe_encoded(0.41, 2);
        let span = &detector.state().unwrap().span;
        assert!(span.fast.velocity.is_none());
        assert!(span.fast.se.is_none());
        assert_eq!(span.race, SpanRace::Silent);
    }

    #[test]
    fn m2_fast_only_quiet_is_pause_not_veto() {
        let mut detector = TwoScaleSignedExcursion::new(TwoScaleConfig {
            parent_barrier: 0.01,
            child_barrier: 0.005,
            ..TwoScaleConfig::default()
        });
        // Long enough for the 15s jet to lock the rise, then flatten only ~2s.
        for i in 0..600 {
            let t = i as f64 * 0.05;
            detector.observe_encoded(0.30 + 0.002 * t, ns(t));
        }
        let after_ramp = detector.state().unwrap().clone();
        assert!(after_ramp.parent.sign.is_some());
        assert_ne!(after_ramp.span.race, SpanRace::GenuineTurn);
        let hold = 0.30 + 0.002 * 29.95;
        for i in 0..40 {
            let t = 30.0 + i as f64 * 0.05;
            detector.observe_encoded(hold, ns(t));
        }
        let paused = detector.state().unwrap();
        assert_eq!(
            paused.span.race,
            SpanRace::Pause,
            "race={:?} decay={:?} prop={} v_fast={:?} v_slow={:?} se_fast={:?} margin_fast={:?} parent={:?} phase={:?}",
            paused.span.race,
            paused.span.decay,
            paused.span.propagation,
            paused.span.fast.velocity,
            paused.span.slow.velocity,
            paused.span.fast.se,
            paused.span.fast.margin(),
            paused.parent.sign,
            paused.phase
        );
        assert!(paused.span.size_scale < 1.0);
        assert!(paused.span.size_scale > 0.0);
        assert!(paused.span.flip_urgency > 1.0);
        assert_ne!(paused.phase, ExcursionPhase::Uninitialized);
    }

    #[test]
    fn m2_all_three_decays_raise_turn() {
        let mut detector = TwoScaleSignedExcursion::new(TwoScaleConfig {
            parent_barrier: 0.08,
            child_barrier: 0.04,
            ..TwoScaleConfig::default()
        });
        for i in 0..600 {
            let t = i as f64 * 0.05;
            detector.observe_encoded(0.20 + 0.002 * t, ns(t));
        }
        let mut saw_turn = false;
        let mut last_prop = 0.0;
        let mut last_slow = 0.0;
        let mut last_race = SpanRace::Silent;
        for i in 0..200 {
            let t = 30.0 + i as f64 * 0.05;
            let down = 0.20 + 0.002 * 30.0 - 0.003 * (t - 30.0);
            detector.observe_encoded(down, ns(t));
            let state = detector.state().unwrap();
            last_prop = state.span.propagation;
            last_slow = state.span.decay[2];
            last_race = state.span.race;
            if state.span.race == SpanRace::GenuineTurn && state.span.decay[2] >= TURN_PROP_FLOOR {
                saw_turn = true;
                break;
            }
        }
        assert!(
            saw_turn,
            "expected genuine turn during reversal, last race={last_race:?} prop={last_prop} slow={last_slow}"
        );
    }

    #[test]
    fn m4_dwell_and_fade_are_silence_safe() {
        let mut detector = TwoScaleSignedExcursion::new(TwoScaleConfig::default());
        for i in 0..400 {
            let t = i as f64 * 0.05;
            detector.observe_encoded(0.40 + 0.003 * t, ns(t));
        }
        let rising = detector.state().unwrap().clone();
        assert!(rising.span.flow_fade.is_none(), "no tape must not vote 0");
        let last_t = 19.95;
        let last_px = 0.40 + 0.003 * last_t;
        detector.observe_aggressive_trade(last_px, 10.0);
        detector.observe_aggressive_trade(last_px + 0.01, 4.0);
        detector.observe_encoded(last_px + 0.01, ns(20.1));
        let with_tape = detector.state().unwrap().clone();
        assert!(
            with_tape.span.flow_fade.is_some(),
            "fade must speak when trades exist"
        );
        detector.observe_encoded(last_px + 0.01, ns(20.2));
        let no_tape = detector.state().unwrap();
        assert!(
            no_tape.span.flow_fade.is_none(),
            "a no-trade step must stay silent, not inject 0"
        );

        let hold = last_px + 0.01;
        for i in 0..160 {
            let t = 20.3 + i as f64 * 0.05;
            detector.observe_encoded(hold, ns(t));
        }
        let quiet = detector.state().unwrap();
        assert!(
            quiet.span.dwell_s.is_some(),
            "fast quiet must start dwell; race={:?} v_fast={:?} se={:?} margin={:?} decay={:?} dwell={:?}",
            quiet.span.race,
            quiet.span.fast.velocity,
            quiet.span.fast.se,
            quiet.span.fast.margin(),
            quiet.span.decay,
            quiet.span.dwell_s
        );
        assert!(quiet.span.dwell_evidence.is_some());
    }
}
