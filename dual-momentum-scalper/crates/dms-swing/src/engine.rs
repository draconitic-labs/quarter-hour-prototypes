//! The Swing Core state machine: leg tracking, the turn-evidence
//! sequential process, the target law, the stop-flip reflex, and the EG
//! lane allocator. Blueprint §3 is the specification; this file is its
//! implementation. Builders: coding bugs may be fixed; semantics may not.

use crate::jet::{SpanJet, VolYardstick};
use crate::{Config, Expression, FlipIntent, LaneReading, Snapshot, TargetOutput};

/// Evidence lanes, in fixed order. Seeds reflect the measured BDSR
/// separations (exhaustion / flow fade / dwell validated; aftershock
/// strong-directional); the EG allocator re-earns weights online.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LaneId {
    /// Multi-scale exhaustion: leg velocity decay propagating fast→slow.
    Exhaustion = 0,
    /// Flow achieving less per unit volume than the leg baseline.
    FlowFade = 1,
    /// Consolidation dwell: real turns dwell, knife-pauses resume fast.
    Dwell = 2,
    /// Aftershock/cascade context (negative lane: argues continuation).
    Aftershock = 3,
    /// Response-kernel incorporation completeness.
    Incorporation = 4,
    /// Two-crowd: the other belief path turning first / diverging.
    TwoCrowd = 5,
}

pub const LANE_COUNT: usize = 6;

const LANE_SEEDS: [f64; LANE_COUNT] = [0.30, 0.25, 0.20, 0.15, 0.05, 0.05];

/// Per-leg bookkeeping.
#[derive(Clone, Debug)]
struct Leg {
    side: i8,
    /// Reserved for P2 harvest-ledger wiring (leg age reporting).
    #[allow(dead_code)]
    born_t_s: f64,
    /// Ratcheted best level in the leg direction (two-print rule).
    extreme: f64,
    extreme_candidate: Option<f64>,
    /// Peak |velocity| per span seen during this leg (decay reference).
    peak_speed: [f64; 3],
    /// EW amplitude of completed legs (underlying units), engine-wide.
    dwell_start_s: Option<f64>,
}

/// The engine. One instance per contract session.
pub struct SwingCore {
    cfg: Config,
    // Path estimators (underlying is the leg/turn authority; the two
    // belief paths feed the two-crowd lane).
    u_jets: [SpanJet; 3],
    u_vol: VolYardstick,
    k_jet_mid: SpanJet,
    g_jet_mid: SpanJet,
    // Sequential evidence toward "the current leg is ending".
    lambda: f64,
    weights: [f64; LANE_COUNT],
    /// EW per-lane evidence mean over the current leg (for EG update).
    lane_leg_mean: [f64; LANE_COUNT],
    // Leg + flip state.
    leg: Option<Leg>,
    last_flip_t_s: Option<f64>,
    stop_watch: Option<StopWatch>,
    // EW amplitude of completed legs (underlying units).
    ew_leg_amp: f64,
    ew_leg_amp_warm: f64,
    last_t_s: Option<f64>,
    prev_u: f64,
}

/// Post-flip continuation watch: CUSUM on standardized increments
/// AGAINST the new side.
#[derive(Clone, Debug)]
struct StopWatch {
    g: f64,
    side: i8,
}

impl SwingCore {
    pub fn new(cfg: Config) -> Self {
        let s = cfg.spans_s;
        Self {
            u_jets: [SpanJet::new(s[0]), SpanJet::new(s[1]), SpanJet::new(s[2])],
            u_vol: VolYardstick::new(4.0 * s[2]),
            k_jet_mid: SpanJet::new(s[1]),
            g_jet_mid: SpanJet::new(s[1]),
            lambda: 0.0,
            weights: LANE_SEEDS,
            lane_leg_mean: [0.0; LANE_COUNT],
            leg: None,
            last_flip_t_s: None,
            stop_watch: None,
            ew_leg_amp: 0.0,
            ew_leg_amp_warm: 0.0,
            last_t_s: None,
            prev_u: f64::NAN,
            cfg,
        }
    }

    /// Wald acceptance boundary for "the leg is ending".
    fn boundary_a(&self) -> f64 {
        ((1.0 - self.cfg.beta) / self.cfg.alpha).ln()
    }
    /// Lower reflection for "the leg continues" (evidence floor).
    fn boundary_b(&self) -> f64 {
        (self.cfg.beta / (1.0 - self.cfg.alpha)).ln()
    }

    /// One step. `snap.t_ns` must be non-decreasing; violations are a
    /// caller bug and panic in debug builds only.
    pub fn step(&mut self, snap: &Snapshot) -> TargetOutput {
        let t_s = snap.t_ns as f64 * 1e-9;
        debug_assert!(self.last_t_s.map_or(true, |p| t_s >= p), "clock ran backward");
        let dt = self.last_t_s.map_or(0.0, |p| (t_s - p).max(0.0));
        self.last_t_s = Some(t_s);

        // ---- feed estimators -------------------------------------------------
        if snap.u.is_finite() {
            for j in &mut self.u_jets {
                j.push(t_s, snap.u);
            }
            self.u_vol.push(t_s, snap.u);
        }
        if snap.k_prob.is_finite() {
            self.k_jet_mid.push(t_s, snap.k_prob);
        }
        if snap.g_prob.is_finite() {
            self.g_jet_mid.push(t_s, snap.g_prob);
        }

        let margins: [Option<f64>; 3] = [
            self.u_jets[0].margin(),
            self.u_jets[1].margin(),
            self.u_jets[2].margin(),
        ];
        // Signed velocities per span (leg-direction sign applied later).
        let vels: [f64; 3] = [
            self.u_jets[0].velocity().map_or(0.0, |(v, _)| v),
            self.u_jets[1].velocity().map_or(0.0, |(v, _)| v),
            self.u_jets[2].velocity().map_or(0.0, |(v, _)| v),
        ];

        // ---- leg formation / maintenance ------------------------------------
        let mid_margin = margins[1].unwrap_or(0.0);
        if self.leg.is_none() && mid_margin.abs() >= self.cfg.leg_margin {
            let side = if mid_margin > 0.0 { 1 } else { -1 };
            self.leg = Some(Leg {
                side,
                born_t_s: t_s,
                extreme: snap.u,
                extreme_candidate: None,
                peak_speed: [0.0; 3],
                dwell_start_s: None,
            });
            // The reflex exists from leg birth, not only after flips: a
            // sustained move against the live leg always commands
            // reversal (blueprint §3.3 — the per-flip stop IS reversal).
            self.stop_watch = Some(StopWatch { g: 0.0, side });
        }
        if let Some(leg) = &mut self.leg {
            // Two-print extremum ratchet in the leg direction.
            let better = |a: f64, b: f64| {
                if leg.side > 0 {
                    a > b
                } else {
                    a < b
                }
            };
            if snap.u.is_finite() {
                match leg.extreme_candidate {
                    Some(c) if better(snap.u, leg.extreme) && better(c, leg.extreme) => {
                        leg.extreme = if better(snap.u, c) { c } else { snap.u };
                        leg.extreme_candidate = Some(snap.u);
                    }
                    _ if better(snap.u, leg.extreme) => leg.extreme_candidate = Some(snap.u),
                    _ => leg.extreme_candidate = None,
                }
            }
            for i in 0..3 {
                let dir_speed = (leg.side as f64) * vels[i];
                if dir_speed > leg.peak_speed[i] {
                    leg.peak_speed[i] = dir_speed;
                }
            }
            // Dwell clock: runs while the fast scale is quiet.
            let fast_quiet = margins[0].map_or(false, |m| m.abs() < 0.5);
            match (fast_quiet, leg.dwell_start_s) {
                (true, None) => leg.dwell_start_s = Some(t_s),
                (false, Some(_)) => leg.dwell_start_s = None,
                _ => {}
            }
        }

        // ---- evidence lanes --------------------------------------------------
        let mut lanes = [LaneReading::default(); LANE_COUNT];
        let cap = self.cfg.lane_cap;
        let mut total = 0.0;
        if let Some(leg) = &self.leg {
            let read = |id: usize, raw: f64| -> f64 { raw.clamp(-cap, cap) * self_weight(&self.weights, id) };

            // 1. Exhaustion: leg-direction velocity falling from its own
            //    leg peak — and past zero into reversal — REQUIRING
            //    propagation to the slow span (the validated anti-pause
            //    discriminator: a pause flattens the fast span while the
            //    slow span still carries the move; a genuine turn decays
            //    them all, and outright counter-movement is the strongest
            //    reading, worth up to decay = 2).
            let decay = |i: usize| -> f64 {
                let peak = leg.peak_speed[i].max(1e-12);
                let dir_speed = (leg.side as f64) * vels[i];
                (1.0 - dir_speed / peak).clamp(0.0, 2.0)
            };
            let prop = decay(0).min(decay(1)).min(decay(2));
            let raw_exh = 2.0 * cap * (prop - 0.35);
            let c = read(LaneId::Exhaustion as usize, raw_exh);
            lanes[LaneId::Exhaustion as usize].contribution = c;
            total += c;

            // 2. Flow fade: measured genuine-turn signature.
            if snap.flow.fade.is_finite() && snap.flow.fade > 0.0 {
                let raw = cap * (snap.flow.fade.ln() / 2.0_f64.ln()) * 0.5;
                let c = read(LaneId::FlowFade as usize, raw);
                lanes[LaneId::FlowFade as usize].contribution = c;
                total += c;
            }

            // 3. Dwell: real turns dwell (10 s) vs fast-resuming pauses (4 s).
            if let Some(d0) = leg.dwell_start_s {
                let dwell = t_s - d0;
                let raw = cap * ((dwell / self.cfg.dwell_ref_s).min(2.0) - 0.6);
                let c = read(LaneId::Dwell as usize, raw);
                lanes[LaneId::Dwell as usize].contribution = c;
                total += c;
            }

            // 4. Aftershock/cascade: argues CONTINUATION when close to a
            //    jump or when excitation is near-critical.
            let mut raw_after = 0.0;
            if snap.seconds_since_jump.is_finite() {
                raw_after -= cap * (1.0 - (snap.seconds_since_jump / self.cfg.aftershock_ref_s).min(1.0));
            }
            if snap.hawkes_branching.is_finite() {
                raw_after -= cap * snap.hawkes_branching.clamp(0.0, 1.0) * 0.5;
            }
            let c = read(LaneId::Aftershock as usize, raw_after);
            lanes[LaneId::Aftershock as usize].contribution = c;
            total += c;

            // 5. Incorporation completeness: a pause with mass still owed
            //    is a breather; ~complete incorporation supports a turn.
            if snap.incorporation.is_finite() {
                let raw = cap * (snap.incorporation.clamp(0.0, 1.0) - 0.5);
                let c = read(LaneId::Incorporation as usize, raw);
                lanes[LaneId::Incorporation as usize].contribution = c;
                total += c;
            }

            // 6. Two-crowd: either belief path already moving AGAINST the
            //    current leg is turn evidence (first-mover reading).
            let crowd = |m: Option<f64>| -> f64 {
                m.map_or(0.0, |mm| {
                    let against = -(leg.side as f64) * mm;
                    (against / 2.0).clamp(-1.0, 1.0)
                })
            };
            let raw_crowd = cap * 0.5 * (crowd(self.k_jet_mid.margin()) + crowd(self.g_jet_mid.margin()));
            let c = read(LaneId::TwoCrowd as usize, raw_crowd);
            lanes[LaneId::TwoCrowd as usize].contribution = c;
            total += c;
        }
        for (i, l) in lanes.iter_mut().enumerate() {
            l.weight = self.weights[i];
        }

        // ---- sequential accumulation with refractory boundary ----------------
        // Scale per-step evidence by elapsed time (events per second parity).
        let step_scale = (dt / 0.25).clamp(0.0, 4.0);
        self.lambda = (self.lambda + total * step_scale).max(self.boundary_b());
        // EW per-lane means for the EG update at leg resolution.
        if self.leg.is_some() && dt > 0.0 {
            let d = (-(dt / 10.0) * std::f64::consts::LN_2).exp();
            for i in 0..LANE_COUNT {
                self.lane_leg_mean[i] = d * self.lane_leg_mean[i] + (1.0 - d) * lanes[i].contribution;
            }
        }
        let refractory = match self.last_flip_t_s {
            Some(f) => {
                self.cfg.refractory_boost
                    * (-((t_s - f) / self.cfg.refractory_half_life_s) * std::f64::consts::LN_2).exp()
            }
            None => 0.0,
        };
        let a_eff = self.boundary_a() + refractory;

        // ---- stop-flip reflex ------------------------------------------------
        let mut flip: Option<FlipIntent> = None;
        if snap.u.is_finite() && self.prev_u.is_finite() && dt > 0.0 {
            if let (Some(watch), Some(sigma)) = (&mut self.stop_watch, self.u_vol.sigma()) {
                let z = (snap.u - self.prev_u) / (sigma * dt.sqrt()).max(1e-12);
                let against = -(watch.side as f64) * z;
                watch.g = (watch.g + against - self.cfg.cusum_k).max(0.0);
                if watch.g > self.cfg.cusum_h {
                    let to = -watch.side;
                    self.execute_flip(t_s, to, snap.u);
                    flip = Some(FlipIntent { to_side: to, stop_flip: true });
                }
            }
        }
        if snap.u.is_finite() {
            self.prev_u = snap.u;
        }

        // ---- evidence flip ---------------------------------------------------
        if flip.is_none() && self.lambda >= a_eff {
            if let Some(side) = self.leg.as_ref().map(|l| l.side) {
                let to = -side;
                self.execute_flip(t_s, to, snap.u);
                flip = Some(FlipIntent { to_side: to, stop_flip: false });
            }
        }

        // ---- target law ------------------------------------------------------
        let p_turn = sigmoid(self.lambda);
        let side = self.leg.as_ref().map_or(0, |l| l.side);
        let expected_amp_units = if self.ew_leg_amp_warm > 0.2 {
            self.ew_leg_amp / self.ew_leg_amp_warm
        } else {
            // Cold start: a σ·√(span_slow) move is the naive expectation.
            self.u_vol.sigma().map_or(0.0, |s| s * self.cfg.spans_s[2].sqrt())
        };
        let expected_points = expected_amp_units * snap.points_per_unit.max(0.0);
        let friction_margin = if snap.friction_points > 1e-9 {
            expected_points / (self.cfg.friction_multiple * snap.friction_points)
        } else {
            1.0
        };
        let margin_factor = friction_margin.clamp(0.0, 1.0);
        let runway_frac = if snap.total_s > 0.0 {
            (snap.remaining_s / snap.total_s).clamp(0.0, 1.0)
        } else {
            1.0
        };
        let runway_factor = (runway_frac / self.cfg.late_ramp_frac).clamp(0.0, 1.0);
        let turn_discount = 1.0 - 0.7 * p_turn;
        let quality = margin_factor * runway_factor * turn_discount;
        let f_size = self.cfg.s_min + (1.0 - self.cfg.s_min) * quality.clamp(0.0, 1.0);
        let q_target = if !snap.bounds.tradable || side == 0 {
            0.0
        } else {
            (side as f64) * f_size * snap.bounds.budget_frac.clamp(0.0, 1.0)
        };

        let urgent = flip.map_or(false, |f| f.stop_flip)
            || runway_frac < self.cfg.late_ramp_frac
            || p_turn > 0.85;
        let expression = if urgent { Expression::Taker } else { Expression::Maker };

        TargetOutput {
            q_target,
            side,
            p_turn,
            lambda: self.lambda,
            expression,
            flip,
            lanes,
            friction_margin,
        }
    }

    /// Side change: close the leg, learn from it, arm the stop-watch,
    /// reset the evidence process, refresh amplitude statistics.
    fn execute_flip(&mut self, t_s: f64, to_side: i8, u_now: f64) {
        if let Some(old) = self.leg.take() {
            // Realized leg amplitude (extreme vs current level).
            if u_now.is_finite() {
                let amp = (old.extreme - u_now).abs();
                self.ew_leg_amp = 0.8 * self.ew_leg_amp + 0.2 * amp;
                self.ew_leg_amp_warm = 0.8 * self.ew_leg_amp_warm + 0.2;
            }
            // EG update: flipping means the engine judged the old leg
            // over. Lanes whose leg-mean evidence agreed (positive)
            // "win" this round; disagreeing lanes lose. This is the
            // allocator earning weights from its own decisions; the
            // harvest ledger's realized outcomes refine it at P2 wiring.
            let mut sum = 0.0;
            for i in 0..LANE_COUNT {
                let loss = if self.lane_leg_mean[i] > 0.0 { 0.0 } else { 1.0 };
                self.weights[i] *= (-self.cfg.eg_eta * loss).exp();
                sum += self.weights[i];
            }
            if sum > 1e-12 {
                for w in &mut self.weights {
                    *w /= sum;
                }
            } else {
                self.weights = LANE_SEEDS;
            }
            self.lane_leg_mean = [0.0; LANE_COUNT];
        }
        self.leg = Some(Leg {
            side: to_side,
            born_t_s: t_s,
            extreme: u_now,
            extreme_candidate: None,
            peak_speed: [0.0; 3],
            dwell_start_s: None,
        });
        self.lambda = 0.0;
        self.last_flip_t_s = Some(t_s);
        self.stop_watch = Some(StopWatch { g: 0.0, side: to_side });
    }
}

fn self_weight(w: &[f64; LANE_COUNT], id: usize) -> f64 {
    w[id] / LANE_SEEDS.iter().sum::<f64>().max(1e-12) * LANE_COUNT as f64 * 0.25
}

fn sigmoid(x: f64) -> f64 {
    1.0 / (1.0 + (-x).exp())
}

// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Bounds, Flow, Snapshot};

    fn snap(t_s: f64, u: f64) -> Snapshot {
        Snapshot {
            t_ns: (t_s * 1e9) as i64,
            u,
            k_prob: f64::NAN,
            g_prob: f64::NAN,
            flow: Flow { signed_1s: 0.0, fade: f64::NAN },
            seconds_since_jump: 1_000.0,
            hawkes_branching: 0.0,
            incorporation: f64::NAN,
            points_per_unit: 1.0,
            friction_points: 0.1,
            remaining_s: 3_000.0,
            total_s: 3_600.0,
            bounds: Bounds { tradable: true, budget_frac: 1.0 },
        }
    }

    /// Deterministic triangle-wave path: the engine must be positioned
    /// nearly always and flip a sensible number of times (act by
    /// default — the drawing as a unit test).
    #[test]
    fn harvests_oscillation_always_in() {
        let mut core = SwingCore::new(Config::default());
        let period = 60.0;
        let mut positioned = 0usize;
        let mut steps = 0usize;
        let mut flips = 0usize;
        let mut t: f64 = 0.0;
        while t < 600.0 {
            let phase = (t / period).fract();
            let tri = if phase < 0.5 { phase * 2.0 } else { 2.0 - phase * 2.0 };
            let u = 100.0 + 5.0 * tri;
            let out = core.step(&snap(t, u));
            if t > 60.0 {
                steps += 1;
                if out.q_target.abs() > 0.0 {
                    positioned += 1;
                }
                if out.flip.is_some() {
                    flips += 1;
                }
            }
            t += 0.25;
        }
        let frac = positioned as f64 / steps as f64;
        assert!(frac > 0.95, "positioned fraction {frac}");
        // ~9 extrema in the scored window; wide tolerance, but it must
        // actually be flipping, not camping.
        assert!(flips >= 4 && flips <= 40, "flips={flips}");
    }

    /// The named failure: a collapse pauses, then resumes. If the engine
    /// flips long at the pause, the stop-flip must return it short
    /// quickly; by the end of the resumed collapse it must be short.
    #[test]
    fn stop_flip_recovers_false_bottom() {
        let mut core = SwingCore::new(Config::default());
        let mut t: f64 = 0.0;
        // Establish a rising then collapsing path.
        while t < 60.0 {
            core.step(&snap(t, 100.0 + t * 0.05));
            t += 0.25;
        }
        // Collapse leg.
        let mut u = 103.0;
        while t < 90.0 {
            u -= 0.08;
            core.step(&snap(t, u));
            t += 0.25;
        }
        // The pause (fast scale flat).
        let pause_end = t + 6.0;
        while t < pause_end {
            core.step(&snap(t, u));
            t += 0.25;
        }
        // Collapse resumes, deeper.
        let mut wrong_side_steps = 0usize;
        let mut out_side = 0i8;
        while t < 150.0 {
            u -= 0.10;
            let out = core.step(&snap(t, u));
            if out.side > 0 {
                wrong_side_steps += 1;
            }
            out_side = out.side;
            t += 0.25;
        }
        assert_eq!(out_side, -1, "must end short after resumed collapse");
        // Wrong-side exposure during the resumed leg must be brief:
        // under 10 seconds of 0.25 s steps.
        assert!(wrong_side_steps < 40, "wrong-side steps {wrong_side_steps}");
    }

    /// Qualities may never zero the target: with every optional lane
    /// silent and terrible friction, the probe floor still stands.
    #[test]
    fn quality_never_zeroes_target() {
        let mut core = SwingCore::new(Config::default());
        let mut t: f64 = 0.0;
        let mut last = None;
        while t < 120.0 {
            let u = 100.0 + (t / 30.0).sin();
            let mut s = snap(t, u);
            s.friction_points = 50.0; // absurd friction
            s.points_per_unit = 0.0; // zero gamma
            last = Some(core.step(&s));
            t += 0.25;
        }
        let out = last.unwrap();
        assert!(out.side != 0);
        assert!(
            out.q_target.abs() >= Config::default().s_min * 0.99,
            "q={} — probe floor must hold",
            out.q_target
        );
    }

    /// Signed boundary rows are the only zeroes.
    #[test]
    fn bounds_zero_and_only_bounds() {
        let mut core = SwingCore::new(Config::default());
        let mut t: f64 = 0.0;
        while t < 60.0 {
            core.step(&snap(t, 100.0 + t * 0.05));
            t += 0.25;
        }
        let mut s = snap(t, 103.0);
        s.bounds.tradable = false;
        let out = core.step(&s);
        assert_eq!(out.q_target, 0.0);
        let mut s2 = snap(t + 0.25, 103.0);
        s2.bounds.tradable = true;
        let out2 = core.step(&s2);
        assert!(out2.q_target.abs() > 0.0);
    }

    /// Bit-identical replay.
    #[test]
    fn deterministic_replay() {
        let run = || {
            let mut core = SwingCore::new(Config::default());
            let mut acc: Vec<u64> = Vec::new();
            let mut t: f64 = 0.0;
            while t < 200.0 {
                let u = 100.0 + 3.0 * (t / 45.0).sin() + 0.4 * (t / 7.0).sin();
                let out = core.step(&snap(t, u));
                acc.push(out.q_target.to_bits());
                acc.push(out.lambda.to_bits());
                t += 0.25;
            }
            acc
        };
        assert_eq!(run(), run());
    }
}
