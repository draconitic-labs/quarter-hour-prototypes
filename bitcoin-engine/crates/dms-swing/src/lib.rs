//! # dms-swing — the Swing Core
//!
//! The always-in, two-sided decision engine the prototype is built around.
//!
//! Contract in one paragraph: callers feed [`Snapshot`]s on a strictly
//! non-decreasing receive clock; the engine returns a [`TargetOutput`] —
//! a **signed target scale** (the operator's `Q_op` cash dial scales it
//! outside), with full per-lane attribution. There is no
//! entry permission anywhere in this crate. Qualities allocate (size,
//! weights, urgency); they never zero the target. The only zeroing inputs
//! remain visible even when the caller reports that exchange expression is
//! temporarily unavailable through [`Snapshot::bounds`].
//!
//! Determinism: no wall clock, no randomness, no I/O. Same snapshot
//! prefix ⇒ bit-identical outputs.

mod engine;
mod jet;

pub use engine::{LaneId, SwingCore, LANE_COUNT};
pub use jet::SpanJet;

/// Operator-owned configuration. Every number the strategy uses lives
/// here (shipped as a reviewed profile), none in code. Defaults below are
/// the blueprint's stated starting values.
#[derive(Clone, Debug)]
pub struct Config {
    /// Jet spans in seconds, fast → slow. Blueprint default 1 / 5 / 15 s
    /// (the measured turn-vs-pause separations live at the slow span).
    pub spans_s: [f64; 3],
    /// Sequential-test target error rates: alpha = P(false flip),
    /// beta = P(missed flip) per leg. Wald boundaries derive from these.
    pub alpha: f64,
    pub beta: f64,
    /// Exponentiated-gradient learning rate for lane weights.
    pub eg_eta: f64,
    /// Probe floor: minimum |target| after the first causal sample. A valid
    /// causal view always earns at least this much. Never zero.
    pub s_min: f64,
    /// Friction multiple: expected next-leg amplitude must be this many
    /// round trips to earn full size (size scales continuously below it).
    pub friction_multiple: f64,
    /// Stop-flip CUSUM drift allowance `k` and alarm level `h`, in
    /// standardized-increment units.
    pub cusum_k: f64,
    pub cusum_h: f64,
    /// Optional post-flip evidence boost. The flagship profile keeps this at
    /// zero so an ordinary corrective reversal has no elapsed-time penalty.
    pub refractory_boost: f64,
    pub refractory_half_life_s: f64,
    /// Late-window tightening: sizing ramps down linearly once remaining
    /// time falls below this fraction of the contract window.
    pub late_ramp_frac: f64,
    /// Leg-side confirmation margin: |velocity|/SE at the mid span that
    /// defines a live leg direction for the always-in posture.
    pub leg_margin: f64,
    /// Dwell reference (seconds): measured scale separating fast-resuming
    /// pauses from genuinely dwelling turns (BDSR medians 4 s vs 10 s).
    pub dwell_ref_s: f64,
    /// Aftershock reference (seconds): jump proximity below this argues
    /// continuation (BDSR: pauses cluster ~78 s from jumps, turns ~627 s).
    pub aftershock_ref_s: f64,
    /// Per-step cap on any single lane's log-likelihood contribution.
    pub lane_cap: f64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            spans_s: [1.0, 5.0, 15.0],
            alpha: 0.10,
            beta: 0.20,
            eg_eta: 0.10,
            s_min: 0.05,
            friction_multiple: 2.0,
            cusum_k: 0.5,
            cusum_h: 4.0,
            refractory_boost: 0.0,
            refractory_half_life_s: 5.0,
            late_ramp_frac: 0.15,
            leg_margin: 1.0,
            dwell_ref_s: 7.0,
            aftershock_ref_s: 120.0,
            lane_cap: 0.35,
        }
    }
}

/// Execution facts owned by the caller. They are surfaced to expression but
/// do not erase strategic intent.
#[derive(Clone, Copy, Debug)]
pub struct Bounds {
    /// A synchronized, uncrossed executable book exists right now.
    pub execution_available: bool,
    /// Execution-budget telemetry retained for compatibility and reporting;
    /// it never scales or erases the strategic target.
    pub budget_frac: f64,
}

/// Per-tape-pooled flow state, computed by the instrument layer.
#[derive(Clone, Copy, Debug, Default)]
pub struct Flow {
    /// Pooled signed volume over ~1 s, in units of its own EW scale
    /// (positive = aggressive buying).
    pub signed_1s: f64,
    /// Fade statistic: recent price impact per unit flow relative to the
    /// leg baseline. > 1 means flow is achieving less (fading) — the
    /// measured genuine-turn signature (1.49 vs 0.39 at pauses).
    pub fade: f64,
}

/// One instrument snapshot on the receive clock. `f64::NAN` in any
/// optional field means "lane silent this step" — silence is never
/// evidence and never a fault.
#[derive(Clone, Copy, Debug)]
pub struct Snapshot {
    /// Receive-clock nanoseconds; strictly non-decreasing.
    pub t_ns: i64,
    /// Underlying composite level (mesh-primary), in level units.
    pub u: f64,
    /// Receive time of the actual level observation represented by `u`.
    /// Cached publication on unrelated events carries `None`.
    pub u_sample_at_ns: Option<i64>,
    /// Kalshi belief path: mid probability of YES in [0,1]. NAN if the
    /// book is momentarily unusable (crossed/one-sided).
    pub k_prob: f64,
    /// Receive time of the last real Kalshi crowd-path update. Repeated
    /// publication of cached quotes does not create a new jet sample.
    pub k_sample_at_ns: Option<i64>,
    /// Gemini belief path, normalized to the same event frame. NAN if
    /// absent.
    pub g_prob: f64,
    /// Receive time of the last real external crowd-path update.
    pub g_sample_at_ns: Option<i64>,
    /// Flow state.
    pub flow: Flow,
    /// Directional result of the active sub-10-ms expert bank.
    pub fast_direction: f64,
    /// `B_j,10`: positive receive gaps at or below 10 ms, reliability pooled.
    pub burst_10ms: f64,
    /// `M_j,10`: same-receive/batched event density.
    pub same_receive_10ms: f64,
    /// `I_j,10`: transformed trailing-10-ms event count.
    pub intensity_10ms: f64,
    /// Pooled disagreement, age, gap, and model uncertainty.
    pub uncertainty: f64,
    /// Seconds since the last benchmark jump beyond threshold. Large =
    /// calm; small = aftershock regime.
    pub seconds_since_jump: f64,
    /// Hawkes branching-ratio estimate in [0,1). Near 1 = self-sustaining
    /// cascade.
    pub hawkes_branching: f64,
    /// Response-kernel incorporation completeness in [0,1]: how much of
    /// the recent driver impulse the market has already absorbed. NAN if
    /// the kernel is cold.
    pub incorporation: f64,
    /// Probability points of contract-price response per unit of
    /// underlying move (local gamma), measured by the instrument layer.
    pub points_per_unit: f64,
    /// Measured round-trip friction for the intended expression, in
    /// probability points (maker-first per blueprint §1).
    pub friction_points: f64,
    /// Contract clock.
    pub remaining_s: f64,
    pub total_s: f64,
    /// Signed-boundary facts.
    pub bounds: Bounds,
}

/// Expression preference the core hands to execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expression {
    /// Rest maker quotes around the anticipated turn zone.
    Maker,
    /// Cross now (stop-flip, hard evidence, or short runway).
    Taker,
}

/// A side flip the execution layer should perform as one paired
/// close-and-open transition.
#[derive(Clone, Copy, Debug)]
pub struct FlipIntent {
    /// New side: +1 = YES, -1 = NO.
    pub to_side: i8,
    /// True when triggered by the stop-flip reflex (urgent).
    pub stop_flip: bool,
}

/// Per-lane evidence attribution for the journal and UI.
#[derive(Clone, Copy, Debug, Default)]
pub struct LaneReading {
    /// This step's capped log-likelihood contribution (positive = toward
    /// "the current leg is ending").
    pub contribution: f64,
    /// Current EG weight.
    pub weight: f64,
}

/// The engine's output each step.
#[derive(Clone, Debug)]
pub struct TargetOutput {
    /// Signed target scale; the operator's Q_op cash dial scales it outside.
    /// It is nonzero from the first causal usable observation.
    pub q_target: f64,
    /// Current leg side: +1 YES-favoring leg, -1 NO-favoring leg, 0 only
    /// during warmup before any leg has formed.
    pub side: i8,
    /// Posterior probability that the current leg is ending.
    pub p_turn: f64,
    /// Accumulated sequential log-evidence toward a turn.
    pub lambda: f64,
    /// Preferred expression.
    pub expression: Expression,
    /// Present exactly when the side changed this step.
    pub flip: Option<FlipIntent>,
    /// Per-lane attribution, indexed by [`LaneId`].
    pub lanes: [LaneReading; LANE_COUNT],
    /// Dimensionless friction margin m = expected amplitude /
    /// (multiple × friction); sizing input, surfaced for the UI.
    pub friction_margin: f64,
}
