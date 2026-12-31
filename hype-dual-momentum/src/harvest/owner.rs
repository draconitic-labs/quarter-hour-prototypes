//! One physical side owner: enter, hold, exit, failed-turn recovery, rollover.
//! Flip expression is serial close then open.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::domain::ContractSide;

use super::decisions::DecisionKind;
use super::detector::{ExcursionPhase, LegSign, SpanRace, TwoScaleState};

const CUSUM_K: f64 = 0.5;
const CUSUM_H: f64 = 4.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OwnerPhase {
    Flat,
    Entering,
    Holding,
    Exiting,
    Recovering,
    Rolling,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerSnapshot {
    pub phase: OwnerPhase,
    pub side: Option<ContractSide>,
    pub quantity: Decimal,
    pub desired_side: Option<ContractSide>,
    pub flip_close_first: bool,
    pub generation: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerCommand {
    pub kind: DecisionKind,
    pub side: Option<ContractSide>,
    pub target_quantity: Decimal,
    pub serial_close_then_open: bool,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PhysicalSideOwner {
    generation: String,
    phase: OwnerPhase,
    side: Option<ContractSide>,
    quantity: Decimal,
    desired_side: Option<ContractSide>,
    prior_side: Option<ContractSide>,
    flip_close_first: bool,
    cusum_g: f64,
    last_coord: Option<f64>,
    last_coord_ns: u64,
    /// R3.5 one-tick debounce: consecutive ResumedContinuation ticks with
    /// prior_side != side before failed-turn recovery fires.
    resumed_debounce: u32,
}

impl PhysicalSideOwner {
    pub fn new(generation: impl Into<String>) -> Self {
        Self {
            generation: generation.into(),
            phase: OwnerPhase::Flat,
            side: None,
            quantity: Decimal::ZERO,
            desired_side: None,
            prior_side: None,
            flip_close_first: false,
            cusum_g: 0.0,
            last_coord: None,
            last_coord_ns: 0,
            resumed_debounce: 0,
        }
    }

    pub fn snapshot(&self) -> OwnerSnapshot {
        OwnerSnapshot {
            phase: self.phase,
            side: self.side,
            quantity: self.quantity,
            desired_side: self.desired_side,
            flip_close_first: self.flip_close_first,
            generation: self.generation.clone(),
        }
    }

    /// Read-only stop-flip CUSUM accumulator (observability for R2.1 tests/UI).
    pub fn cusum_g(&self) -> f64 {
        self.cusum_g
    }

    /// R2.3: On clears ONLY the stop-flip CUSUM coordinates so a new live
    /// session does not inherit stale last_coord/cusum_g. Nothing else resets;
    /// the warm detector at On is documented doctrine.
    pub fn clear_stop_flip_state(&mut self) {
        self.cusum_g = 0.0;
        self.last_coord = None;
        self.last_coord_ns = 0;
    }

    pub fn reset_generation(&mut self, generation: impl Into<String>) {
        self.generation = generation.into();
        self.phase = OwnerPhase::Flat;
        self.side = None;
        self.quantity = Decimal::ZERO;
        self.desired_side = None;
        self.prior_side = None;
        self.flip_close_first = false;
        self.cusum_g = 0.0;
        self.last_coord = None;
        self.last_coord_ns = 0;
        self.resumed_debounce = 0;
    }

    pub fn note_fill(&mut self, side: ContractSide, signed_delta: Decimal) {
        if signed_delta.is_zero() {
            return;
        }
        // signed_delta is already +YES / -NO. Do not invert again by side.
        let net = match self.side {
            Some(ContractSide::Yes) => self.quantity,
            Some(ContractSide::No) => -self.quantity,
            None => Decimal::ZERO,
        } + signed_delta;
        if net > Decimal::ZERO {
            if self.side != Some(ContractSide::Yes) {
                self.cusum_g = 0.0;
                self.last_coord = None;
            }
            self.side = Some(ContractSide::Yes);
            self.quantity = net;
            self.phase = OwnerPhase::Holding;
            self.flip_close_first = false;
        } else if net < Decimal::ZERO {
            if self.side != Some(ContractSide::No) {
                self.cusum_g = 0.0;
                self.last_coord = None;
            }
            self.side = Some(ContractSide::No);
            self.quantity = -net;
            self.phase = OwnerPhase::Holding;
            self.flip_close_first = false;
        } else {
            self.side = None;
            self.quantity = Decimal::ZERO;
            if self.flip_close_first {
                self.phase = OwnerPhase::Entering;
            } else {
                self.phase = OwnerPhase::Flat;
            }
        }
        let _ = side;
    }

    pub fn apply_inventory(&mut self, yes: Decimal, no: Decimal) {
        if yes > Decimal::ZERO && no == Decimal::ZERO {
            if self.side != Some(ContractSide::Yes) {
                self.cusum_g = 0.0;
                self.last_coord = None;
            }
            self.side = Some(ContractSide::Yes);
            self.quantity = yes;
            self.phase = OwnerPhase::Holding;
        } else if no > Decimal::ZERO && yes == Decimal::ZERO {
            if self.side != Some(ContractSide::No) {
                self.cusum_g = 0.0;
                self.last_coord = None;
            }
            self.side = Some(ContractSide::No);
            self.quantity = no;
            self.phase = OwnerPhase::Holding;
        } else if yes == Decimal::ZERO && no == Decimal::ZERO {
            self.side = None;
            self.quantity = Decimal::ZERO;
            if !self.flip_close_first {
                self.phase = OwnerPhase::Flat;
            }
        } else if yes > Decimal::ZERO && no > Decimal::ZERO {
            // Two live legs are not representable by this owner. Refuse to
            // size either stale side until reconciliation removes the conflict.
            self.side = None;
            self.quantity = Decimal::ZERO;
            self.desired_side = None;
            self.prior_side = None;
            self.flip_close_first = false;
            self.cusum_g = 0.0;
            self.last_coord = None;
            self.phase = OwnerPhase::Flat;
        }
    }

    pub fn decide(
        &mut self,
        detector: Option<&TwoScaleState>,
        kill: bool,
        frozen: bool,
        capability_missing: Option<&str>,
        target_quantity: Decimal,
    ) -> OwnerCommand {
        if kill {
            return self.exit_or_flat("operator kill");
        }
        if let Some(reason) = capability_missing {
            return self.exit_or_flat(reason);
        }
        if frozen {
            return self.hold_or_flat("frozen: retain existing orders");
        }
        let Some(state) = detector else {
            return self.hold_or_flat("awaiting detector observation");
        };
        let qty = scale_quantity(target_quantity, state.span.size_scale);
        let wanted = match state.parent.sign {
            Some(LegSign::YesUp) => Some(ContractSide::Yes),
            Some(LegSign::YesDown) => Some(ContractSide::No),
            None => None,
        };
        // R3.1: the serial-flip open. Once the close has
        // filled to flat and a flip is pending, open the side the flip CHOSE
        // (desired_side) -- never re-derive it from the unchanged parent sign,
        // which would re-buy the side just sold. This runs before any phase
        // dispatch (and before a ReversalAttempt-while-flat could clobber the
        // pending desired_side). The latch clears here; it also clears on
        // kill/capability (exit_or_flat) and on an edge-gate refusal (R3.2).
        if self.flip_close_first && self.quantity.is_zero() {
            if let Some(desired) = self.desired_side {
                self.flip_close_first = false;
                self.phase = OwnerPhase::Entering;
                return OwnerCommand {
                    kind: DecisionKind::Enter,
                    side: Some(desired),
                    target_quantity: qty,
                    serial_close_then_open: false,
                    reason: format!("serial flip open after close: enter {desired:?}"),
                };
            }
        }
        if let Some(command) = self.stop_flip_if_armed(state, qty) {
            return command;
        }
        let reason_tail = evidence_tail(state);
        match state.phase {
            ExcursionPhase::Uninitialized => self.hold_or_flat("physical start; parent unsigned"),
            ExcursionPhase::Pause => {
                // Two-scale pause still holds inventory. Span-race Pause must
                // not invent Flat: if we are flat it may still enter.
                if self.quantity > Decimal::ZERO {
                    self.hold_or_flat(&format!("pause: hold current inventory{reason_tail}"))
                } else {
                    self.align(
                        wanted,
                        qty,
                        &format!("pause-span: do not veto entry{reason_tail}"),
                    )
                }
            }
            ExcursionPhase::Continuation | ExcursionPhase::ResumedContinuation => {
                // R3.5: one flip motor at a time. Failed-turn recovery
                // only fires after the ResumedContinuation-with-mismatch has held
                // for TWO consecutive decides, so it cannot alternate exits with
                // the CUSUM motor (which stays undamped). A single Resumed tick
                // between Continuations never recovers.
                let resumed_recover = state.phase == ExcursionPhase::ResumedContinuation
                    && self.prior_side.is_some()
                    && self.side != self.prior_side;
                if resumed_recover {
                    self.resumed_debounce = self.resumed_debounce.saturating_add(1);
                    if self.resumed_debounce >= 2 {
                        self.resumed_debounce = 0;
                        return self.recover(self.prior_side, qty);
                    }
                } else {
                    self.resumed_debounce = 0;
                }
                if self.quantity > Decimal::ZERO && state.span.race == SpanRace::GenuineTurn {
                    if let Some(current) = self.side {
                        self.prior_side = self.side;
                        return self.align(
                            Some(opposite(current)),
                            qty,
                            &format!("span-race turn: slow span decayed{reason_tail}"),
                        );
                    }
                }
                let why = match state.span.race {
                    SpanRace::Pause => format!(
                        "continuation pause-span size{}{reason_tail}",
                        state.span.size_scale
                    ),
                    _ => format!("continuation{reason_tail}"),
                };
                self.align(wanted, qty, &why)
            }
            ExcursionPhase::ReversalAttempt => {
                if self.side.is_some() {
                    self.hold_or_flat(&format!(
                        "reversal attempt: hold; do not open the opposing side yet{reason_tail}"
                    ))
                } else {
                    self.align(
                        wanted,
                        qty,
                        &format!("reversal attempt while flat{reason_tail}"),
                    )
                }
            }
            ExcursionPhase::ConfirmedTurn => {
                self.prior_side = self.side;
                self.align(wanted, qty, &format!("confirmed turn{reason_tail}"))
            }
        }
    }

    fn stop_flip_if_armed(&mut self, state: &TwoScaleState, qty: Decimal) -> Option<OwnerCommand> {
        let side = self.side?;
        if self.quantity <= Decimal::ZERO {
            self.last_coord = Some(state.fresh);
            self.last_coord_ns = state.last_source_ns;
            return None;
        }
        let last = match self.last_coord {
            Some(last) => last,
            None => {
                self.last_coord = Some(state.fresh);
                self.last_coord_ns = state.last_source_ns;
                return None;
            }
        };
        let dt = (state.last_source_ns.saturating_sub(self.last_coord_ns)) as f64 * 1e-9;
        self.last_coord = Some(state.fresh);
        self.last_coord_ns = state.last_source_ns;
        // Tiny fixture clocks (ns=10,20) must not explode CUSUM.
        if dt < 1e-3 {
            return None;
        }
        // R2.1: the yardstick is the EW increment sigma
        // (|dx|/sqrt(dt)) scaled by sqrt(dt) -- an increment scale, not the slow
        // jet's slope standard error (which is orders of magnitude below cent-grid
        // noise and made g explode past 100). The slope-SE branch is deleted, not
        // kept as a fallback. Cold increment_sigma => skip the update (silence, no
        // fake 0); the dt<1e-3 fuse and k=0.5/h=4.0 stay.
        let Some(se) = state
            .span
            .increment_sigma
            .map(|sigma| sigma * dt.sqrt())
            .filter(|se| se.is_finite() && *se > 0.0)
        else {
            return None;
        };
        let z = (state.fresh - last) / se.max(1e-12);
        let against = -(side_sign(side)) * z;
        self.cusum_g = (self.cusum_g + against - CUSUM_K).max(0.0);
        // Bounded urgency, applied only after the units are right.
        let h = CUSUM_H / state.span.flip_urgency.clamp(1.0, 2.0);
        if self.cusum_g <= h {
            return None;
        }
        let g = self.cusum_g;
        self.cusum_g = 0.0;
        self.prior_side = self.side;
        Some(self.align(
            Some(opposite(side)),
            qty,
            &format!("stop-flip CUSUM g={g:.3}>h={h:.3}{}", evidence_tail(state)),
        ))
    }

    pub fn begin_rollover(&mut self, next_generation: impl Into<String>) -> OwnerCommand {
        let next = next_generation.into();
        self.desired_side = None;
        self.flip_close_first = false;
        self.phase = OwnerPhase::Rolling;
        if self.quantity > Decimal::ZERO {
            OwnerCommand {
                kind: DecisionKind::Exit,
                side: self.side,
                target_quantity: Decimal::ZERO,
                serial_close_then_open: false,
                reason: format!("rollover close {} before opening {next}", self.generation),
            }
        } else {
            self.reset_generation(next);
            OwnerCommand {
                kind: DecisionKind::Flat,
                side: None,
                target_quantity: Decimal::ZERO,
                serial_close_then_open: false,
                reason: "rollover complete; generation scoped reset".into(),
            }
        }
    }

    fn recover(&mut self, prior: Option<ContractSide>, qty: Decimal) -> OwnerCommand {
        self.phase = OwnerPhase::Recovering;
        self.align(prior, qty, "failed-turn recovery / stop-flip")
    }

    fn align(&mut self, wanted: Option<ContractSide>, qty: Decimal, why: &str) -> OwnerCommand {
        let Some(wanted) = wanted else {
            return self.hold_or_flat(why);
        };
        self.desired_side = Some(wanted);
        match self.side {
            None => {
                self.phase = OwnerPhase::Entering;
                self.flip_close_first = false;
                OwnerCommand {
                    kind: DecisionKind::Enter,
                    side: Some(wanted),
                    target_quantity: qty,
                    serial_close_then_open: false,
                    reason: format!("{why}: enter {:?}", wanted),
                }
            }
            Some(current) if current == wanted => {
                self.phase = OwnerPhase::Holding;
                self.flip_close_first = false;
                OwnerCommand {
                    kind: DecisionKind::Hold,
                    side: Some(current),
                    target_quantity: qty.max(self.quantity),
                    serial_close_then_open: false,
                    reason: format!("{why}: hold {:?}", current),
                }
            }
            Some(current) => {
                self.phase = OwnerPhase::Exiting;
                self.flip_close_first = true;
                OwnerCommand {
                    kind: DecisionKind::Exit,
                    side: Some(current),
                    target_quantity: Decimal::ZERO,
                    serial_close_then_open: true,
                    reason: format!("{why}: serial close {:?} then open {:?}", current, wanted),
                }
            }
        }
    }

    fn exit_or_flat(&mut self, reason: &str) -> OwnerCommand {
        self.desired_side = None;
        self.flip_close_first = false;
        if self.quantity > Decimal::ZERO {
            self.phase = OwnerPhase::Exiting;
            OwnerCommand {
                kind: DecisionKind::Exit,
                side: self.side,
                target_quantity: Decimal::ZERO,
                serial_close_then_open: false,
                reason: reason.to_owned(),
            }
        } else {
            self.phase = OwnerPhase::Flat;
            OwnerCommand {
                kind: DecisionKind::Flat,
                side: None,
                target_quantity: Decimal::ZERO,
                serial_close_then_open: false,
                reason: reason.to_owned(),
            }
        }
    }

    fn hold_or_flat(&mut self, reason: &str) -> OwnerCommand {
        if self.quantity > Decimal::ZERO {
            self.phase = OwnerPhase::Holding;
            OwnerCommand {
                kind: DecisionKind::Hold,
                side: self.side,
                target_quantity: self.quantity,
                serial_close_then_open: false,
                reason: reason.to_owned(),
            }
        } else {
            self.phase = OwnerPhase::Flat;
            OwnerCommand {
                kind: DecisionKind::Flat,
                side: None,
                target_quantity: Decimal::ZERO,
                serial_close_then_open: false,
                reason: reason.to_owned(),
            }
        }
    }
}

fn opposite(side: ContractSide) -> ContractSide {
    match side {
        ContractSide::Yes => ContractSide::No,
        ContractSide::No => ContractSide::Yes,
    }
}

fn side_sign(side: ContractSide) -> f64 {
    match side {
        ContractSide::Yes => 1.0,
        ContractSide::No => -1.0,
    }
}

fn scale_quantity(qty: Decimal, scale: f64) -> Decimal {
    let clamped = scale.clamp(0.1, 1.0);
    let Some(factor) = Decimal::from_f64_retain(clamped) else {
        return qty;
    };
    let scaled = qty * factor;
    if scaled > Decimal::ZERO {
        scaled
    } else {
        qty
    }
}

fn evidence_tail(state: &TwoScaleState) -> String {
    let mut parts = Vec::new();
    if let Some(fade) = state.span.flow_fade {
        parts.push(format!("fade={fade:.3}"));
    }
    if let Some(dwell) = state.span.dwell_s {
        parts.push(format!("dwell={dwell:.2}s"));
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!(" {}", parts.join(" "))
    }
}
