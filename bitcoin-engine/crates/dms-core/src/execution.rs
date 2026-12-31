//! Durable order lifecycle, fixed-point market rules, fee arithmetic, and reconciliation.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use dms_domain::{CountMicros, MICROS_PER_DOLLAR, PPM_ONE, PriceMicros, Side, TimestampNs};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::recorder::{CriticalRecorder, JournalPayload, RecorderError};

const FEE_DENOMINATOR: i128 = 1_000_000_000_000_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderLifecycle {
    BootstrapUnknown,
    Draft,
    PendingNew,
    Open,
    PartiallyFilledOpen,
    PendingAmend,
    PendingDecrease,
    PendingCancel,
    Filled,
    Cancelled,
    Expired,
    Rejected,
    RecoveryRequired,
}

impl OrderLifecycle {
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Filled | Self::Cancelled | Self::Expired | Self::Rejected
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderVerb {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeInForce {
    ImmediateOrCancel,
    FillOrKill,
    GoodTillCancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderIntent {
    pub client_order_id: String,
    pub ticker: String,
    pub side: Side,
    pub verb: OrderVerb,
    pub quantity: CountMicros,
    pub limit_price: PriceMicros,
    pub time_in_force: TimeInForce,
    pub post_only: bool,
    pub reduce_only: bool,
    pub cancel_on_pause: bool,
    pub created_at: TimestampNs,
    pub thesis_id: String,
    pub information_impulse_ids: Vec<String>,
    pub valid_until: TimestampNs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceRange {
    pub minimum: PriceMicros,
    pub maximum: PriceMicros,
    pub tick_micros: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketRules {
    pub ticker: String,
    pub market_close_ns: i64,
    pub minimum_quantity: CountMicros,
    pub quantity_increment: CountMicros,
    pub price_ranges: Vec<PriceRange>,
    pub rules_manifest_id: String,
}

impl MarketRules {
    pub fn validate(&self, intent: &OrderIntent) -> Result<(), ExecutionError> {
        if self.ticker != intent.ticker {
            return Err(ExecutionError::InvalidOrder(
                "intent ticker does not match resolved market rules".to_owned(),
            ));
        }
        if intent.quantity < self.minimum_quantity
            || self.quantity_increment.is_zero()
            || intent.quantity.raw() % self.quantity_increment.raw() != 0
        {
            return Err(ExecutionError::InvalidOrder(
                "quantity is outside the current fractional-count grid".to_owned(),
            ));
        }
        let price = intent.limit_price.raw();
        let range = self
            .price_ranges
            .iter()
            .find(|range| price >= range.minimum.raw() && price <= range.maximum.raw())
            .ok_or_else(|| {
                ExecutionError::InvalidOrder(
                    "price is outside every current price_range".to_owned(),
                )
            })?;
        if range.tick_micros <= 0
            || (price - range.minimum.raw()).rem_euclid(range.tick_micros) != 0
        {
            return Err(ExecutionError::InvalidOrder(
                "price is not aligned to the current price_range tick".to_owned(),
            ));
        }
        if intent.client_order_id.trim().is_empty()
            || intent.thesis_id.trim().is_empty()
            || intent.information_impulse_ids.is_empty()
        {
            return Err(ExecutionError::InvalidOrder(
                "durable ownership and thesis identifiers are required".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeeSchedule {
    pub schedule_id: String,
    pub effective_at: TimestampNs,
    pub expires_at: Option<TimestampNs>,
    pub maker_rate_ppm: u32,
    pub taker_rate_ppm: u32,
    pub rounding_increment_micros: i64,
    pub maximum_rounding_reserve_micros: i64,
}

impl FeeSchedule {
    pub fn fee_for_fill(
        &self,
        quantity: CountMicros,
        price: PriceMicros,
        maker: bool,
        at: TimestampNs,
    ) -> Result<i64, ExecutionError> {
        if at < self.effective_at || self.expires_at.is_some_and(|expires| at >= expires) {
            return Err(ExecutionError::FeeUnresolved);
        }
        if self.rounding_increment_micros <= 0 || self.maximum_rounding_reserve_micros < 0 {
            return Err(ExecutionError::FeeUnresolved);
        }
        let rate = if maker {
            self.maker_rate_ppm
        } else {
            self.taker_rate_ppm
        };
        if rate > PPM_ONE {
            return Err(ExecutionError::FeeUnresolved);
        }
        let complement = MICROS_PER_DOLLAR
            .checked_sub(price.raw())
            .ok_or(ExecutionError::ArithmeticOverflow)?;
        let numerator = i128::from(rate)
            .checked_mul(i128::from(quantity.raw()))
            .and_then(|value| value.checked_mul(i128::from(price.raw())))
            .and_then(|value| value.checked_mul(i128::from(complement)))
            .ok_or(ExecutionError::ArithmeticOverflow)?;
        let raw_fee = ceil_div(numerator, FEE_DENOMINATOR)?;
        let rounded = round_up(raw_fee, i128::from(self.rounding_increment_micros))?;
        i64::try_from(rounded)
            .map_err(|_| ExecutionError::ArithmeticOverflow)?
            .checked_add(self.maximum_rounding_reserve_micros)
            .ok_or(ExecutionError::ArithmeticOverflow)
    }

    /// Pessimistic cash committed by a buy order at its limit price.
    ///
    /// Each exchange-quantity increment is treated as a separate fill so fee
    /// rounding and the configured per-fill reserve cannot be understated.
    pub fn maximum_fee_inclusive_order_cost(
        &self,
        quantity: CountMicros,
        price: PriceMicros,
        maker: bool,
        at: TimestampNs,
        smallest_fill: CountMicros,
    ) -> Result<i64, ExecutionError> {
        let fees = self.maximum_order_fee(quantity, price, maker, at, smallest_fill)?;
        let notional = ceil_div(
            i128::from(quantity.raw())
                .checked_mul(i128::from(price.raw()))
                .ok_or(ExecutionError::ArithmeticOverflow)?,
            i128::from(MICROS_PER_DOLLAR),
        )?;
        i64::try_from(
            notional
                .checked_add(i128::from(fees))
                .ok_or(ExecutionError::ArithmeticOverflow)?,
        )
        .map_err(|_| ExecutionError::ArithmeticOverflow)
    }

    /// Pessimistic fee charged when an order is fragmented into the smallest
    /// exchange-permitted fills. This is the fee-only counterpart of
    /// [`Self::maximum_fee_inclusive_order_cost`] and must also be used by
    /// proposal economics so the selector cannot approve edge that the final
    /// funding boundary already reserves away.
    pub fn maximum_order_fee(
        &self,
        quantity: CountMicros,
        price: PriceMicros,
        maker: bool,
        at: TimestampNs,
        smallest_fill: CountMicros,
    ) -> Result<i64, ExecutionError> {
        if smallest_fill.is_zero() || quantity.raw() % smallest_fill.raw() != 0 {
            return Err(ExecutionError::InvalidOrder(
                "funding bound requires quantity aligned to the smallest fill increment".to_owned(),
            ));
        }
        if quantity.is_zero() {
            return Ok(0);
        }
        let fill_count = i128::from(quantity.raw() / smallest_fill.raw());
        let fee_per_smallest_fill =
            i128::from(self.fee_for_fill(smallest_fill, price, maker, at)?);
        let fees = fee_per_smallest_fill
            .checked_mul(fill_count)
            .ok_or(ExecutionError::ArithmeticOverflow)?;
        i64::try_from(fees).map_err(|_| ExecutionError::ArithmeticOverflow)
    }

    /// Largest aligned quantity whose pessimistic fee-inclusive order cost is
    /// within the operator-selected funds limit.
    #[allow(clippy::too_many_arguments)]
    pub fn largest_quantity_within_funds(
        &self,
        maximum_funds_micros: i64,
        quantity_upper_bound: CountMicros,
        order_quantity_increment: CountMicros,
        smallest_fill: CountMicros,
        price: PriceMicros,
        maker: bool,
        at: TimestampNs,
    ) -> Result<CountMicros, ExecutionError> {
        if maximum_funds_micros <= 0
            || order_quantity_increment.is_zero()
            || smallest_fill.is_zero()
            || order_quantity_increment.raw() % smallest_fill.raw() != 0
        {
            return Err(ExecutionError::InvalidOrder(
                "fee-inclusive order funds and aligned order/smallest-fill increments must be positive"
                    .to_owned(),
            ));
        }
        let increment = order_quantity_increment.raw();
        let mut lower_units = 0_i64;
        let mut upper_units = quantity_upper_bound.raw() / increment;
        while lower_units < upper_units {
            let middle_units = lower_units + (upper_units - lower_units + 1) / 2;
            let quantity = CountMicros::new(
                middle_units
                    .checked_mul(increment)
                    .ok_or(ExecutionError::ArithmeticOverflow)?,
            )?;
            let cost =
                self.maximum_fee_inclusive_order_cost(quantity, price, maker, at, smallest_fill)?;
            if cost <= maximum_funds_micros {
                lower_units = middle_units;
            } else {
                upper_units = middle_units - 1;
            }
        }
        CountMicros::new(
            lower_units
                .checked_mul(increment)
                .ok_or(ExecutionError::ArithmeticOverflow)?,
        )
        .map_err(ExecutionError::from)
    }
}

fn ceil_div(value: i128, denominator: i128) -> Result<i128, ExecutionError> {
    if value < 0 || denominator <= 0 {
        return Err(ExecutionError::ArithmeticOverflow);
    }
    Ok(value
        .checked_add(denominator - 1)
        .ok_or(ExecutionError::ArithmeticOverflow)?
        / denominator)
}

fn round_up(value: i128, increment: i128) -> Result<i128, ExecutionError> {
    ceil_div(value, increment)?
        .checked_mul(increment)
        .ok_or(ExecutionError::ArithmeticOverflow)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OrderEventKind {
    IntentPersisted,
    SubmitStarted,
    Acknowledged {
        exchange_order_id: String,
        remaining: CountMicros,
    },
    Fill {
        fill_id: String,
        quantity: CountMicros,
        fee_micros: i64,
        /// Matching-engine time when available. Older journals fall back to
        /// the event's observed time.
        #[serde(default)]
        matched_at: Option<TimestampNs>,
    },
    AmendRequested {
        new_price: PriceMicros,
        new_quantity: CountMicros,
    },
    AmendAcknowledged {
        new_price: PriceMicros,
        new_total_quantity: CountMicros,
        remaining: CountMicros,
    },
    DecreaseRequested {
        new_quantity: CountMicros,
    },
    DecreaseAcknowledged {
        remaining: CountMicros,
    },
    CancelRequested,
    CancelAcknowledged,
    Expired,
    Rejected {
        reason: String,
    },
    TransportAmbiguous {
        operation: String,
    },
    Reconciled {
        exchange_order_id: Option<String>,
        status: ReconciledStatus,
        filled: CountMicros,
        remaining: CountMicros,
        /// Authoritative amended total when the exchange exposes it. This is
        /// what resolves a successful size amendment whose response was lost.
        #[serde(default)]
        total_quantity: Option<CountMicros>,
        /// Authoritative intent-side limit price when the exchange exposes it.
        /// This resolves successful price-only amendments after ambiguity.
        #[serde(default)]
        limit_price: Option<PriceMicros>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconciledStatus {
    Open,
    Cancelled,
    Filled,
    Expired,
    Rejected,
    ConfirmedAbsent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderEvent {
    pub event_id: String,
    pub client_order_id: String,
    pub observed_at: TimestampNs,
    pub kind: OrderEventKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableOrder {
    pub intent: OrderIntent,
    pub lifecycle: OrderLifecycle,
    pub exchange_order_id: Option<String>,
    pub filled_quantity: CountMicros,
    pub remaining_quantity: CountMicros,
    pub fee_micros: i64,
    pub last_transition_at: TimestampNs,
    /// A successful or transport-ambiguous exchange mutation establishes a
    /// matching-engine time floor. REST/private order snapshots older than
    /// this floor cannot undo the mutation or clear recovery state.
    #[serde(default)]
    pub authoritative_floor: Option<TimestampNs>,
    pub transition_sequence: u64,
    pub processed_event_ids: BTreeSet<String>,
    pub processed_fill_ids: BTreeSet<String>,
    /// Stable private fills keyed by exchange trade/fill id. Keeping their
    /// matching time lets cumulative REST snapshots and later WebSocket fills
    /// reconcile without manufacturing synthetic fill ids or double counting.
    #[serde(default)]
    pub private_fills: BTreeMap<String, RecordedPrivateFill>,
    #[serde(default)]
    pub cumulative_fill_snapshot: Option<CumulativeFillSnapshot>,
    pub pending_amend_price: Option<PriceMicros>,
    pub pending_amend_total: Option<CountMicros>,
    pub pending_decrease_remaining: Option<CountMicros>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedPrivateFill {
    pub matched_at: TimestampNs,
    pub quantity: CountMicros,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CumulativeFillSnapshot {
    pub observed_at: TimestampNs,
    pub filled: CountMicros,
    pub remaining: CountMicros,
    pub status: ReconciledStatus,
}

impl DurableOrder {
    #[must_use]
    pub fn bootstrap(intent: OrderIntent) -> Self {
        Self {
            remaining_quantity: intent.quantity,
            last_transition_at: intent.created_at,
            authoritative_floor: None,
            intent,
            lifecycle: OrderLifecycle::Draft,
            exchange_order_id: None,
            filled_quantity: CountMicros::ZERO,
            fee_micros: 0,
            transition_sequence: 0,
            processed_event_ids: BTreeSet::new(),
            processed_fill_ids: BTreeSet::new(),
            private_fills: BTreeMap::new(),
            cumulative_fill_snapshot: None,
            pending_amend_price: None,
            pending_amend_total: None,
            pending_decrease_remaining: None,
        }
    }

    pub fn apply(&mut self, event: &OrderEvent) -> Result<bool, ExecutionError> {
        let mut candidate = self.clone();
        let changed = candidate.apply_in_place(event)?;
        *self = candidate;
        Ok(changed)
    }

    #[allow(clippy::too_many_lines)]
    fn apply_in_place(&mut self, event: &OrderEvent) -> Result<bool, ExecutionError> {
        if event.client_order_id != self.intent.client_order_id {
            return Err(ExecutionError::OwnershipMismatch);
        }
        if self.processed_event_ids.contains(&event.event_id) {
            return Ok(false);
        }
        match &event.kind {
            OrderEventKind::IntentPersisted => {
                if self.lifecycle == OrderLifecycle::BootstrapUnknown {
                    self.lifecycle = OrderLifecycle::Draft;
                }
            }
            OrderEventKind::SubmitStarted => {
                if !self.lifecycle.is_terminal() {
                    self.lifecycle = OrderLifecycle::PendingNew;
                }
            }
            OrderEventKind::Acknowledged {
                exchange_order_id,
                remaining,
            } => {
                set_exchange_id(&mut self.exchange_order_id, exchange_order_id)?;
                self.remaining_quantity = *remaining;
                self.lifecycle = lifecycle_after_authoritative_quantities(
                    self.intent.quantity,
                    self.filled_quantity,
                    self.remaining_quantity,
                    self.lifecycle,
                );
            }
            OrderEventKind::Fill {
                fill_id,
                quantity,
                fee_micros,
                matched_at,
            } => {
                if !self.processed_fill_ids.insert(fill_id.clone()) {
                    self.processed_event_ids.insert(event.event_id.clone());
                    return Ok(false);
                }
                self.private_fills.insert(
                    fill_id.clone(),
                    RecordedPrivateFill {
                        matched_at: matched_at.unwrap_or(event.observed_at),
                        quantity: *quantity,
                    },
                );
                self.fee_micros = self
                    .fee_micros
                    .checked_add(*fee_micros)
                    .ok_or(ExecutionError::ArithmeticOverflow)?;
                self.recompute_authoritative_fill_state()?;
            }
            OrderEventKind::AmendRequested {
                new_price,
                new_quantity,
            } => {
                if !self.lifecycle.is_terminal() {
                    self.raise_authoritative_floor(event.observed_at);
                    self.pending_amend_price = Some(*new_price);
                    self.pending_amend_total = Some(*new_quantity);
                    self.lifecycle = OrderLifecycle::PendingAmend;
                }
            }
            OrderEventKind::AmendAcknowledged {
                new_price,
                new_total_quantity,
                remaining,
            } => {
                self.raise_authoritative_floor(event.observed_at);
                self.intent.limit_price = *new_price;
                self.intent.quantity = *new_total_quantity;
                self.pending_amend_price = None;
                self.pending_amend_total = None;
                self.remaining_quantity = *remaining;
                self.lifecycle = lifecycle_after_authoritative_quantities(
                    self.intent.quantity,
                    self.filled_quantity,
                    self.remaining_quantity,
                    self.lifecycle,
                );
            }
            OrderEventKind::DecreaseRequested { new_quantity } => {
                if !self.lifecycle.is_terminal() {
                    self.raise_authoritative_floor(event.observed_at);
                    self.pending_decrease_remaining = Some(*new_quantity);
                    self.lifecycle = OrderLifecycle::PendingDecrease;
                }
            }
            OrderEventKind::DecreaseAcknowledged { remaining } => {
                self.raise_authoritative_floor(event.observed_at);
                self.pending_decrease_remaining = None;
                self.remaining_quantity = *remaining;
                self.lifecycle = lifecycle_after_authoritative_quantities(
                    self.intent.quantity,
                    self.filled_quantity,
                    self.remaining_quantity,
                    self.lifecycle,
                );
            }
            OrderEventKind::CancelRequested => {
                if !self.lifecycle.is_terminal() {
                    self.raise_authoritative_floor(event.observed_at);
                    self.lifecycle = OrderLifecycle::PendingCancel;
                }
            }
            OrderEventKind::CancelAcknowledged => {
                self.raise_authoritative_floor(event.observed_at);
                self.clear_pending_mutations();
                self.lifecycle = if self.filled_quantity == self.intent.quantity {
                    OrderLifecycle::Filled
                } else {
                    self.remaining_quantity = CountMicros::ZERO;
                    OrderLifecycle::Cancelled
                };
            }
            OrderEventKind::Expired => {
                if self.lifecycle != OrderLifecycle::Filled {
                    self.clear_pending_mutations();
                    self.remaining_quantity = CountMicros::ZERO;
                    self.lifecycle = OrderLifecycle::Expired;
                }
            }
            OrderEventKind::Rejected { .. } => {
                if self.filled_quantity.is_zero() {
                    self.clear_pending_mutations();
                    self.remaining_quantity = CountMicros::ZERO;
                    self.lifecycle = OrderLifecycle::Rejected;
                } else {
                    self.lifecycle = OrderLifecycle::RecoveryRequired;
                }
            }
            OrderEventKind::TransportAmbiguous { .. } => {
                if !self.lifecycle.is_terminal() {
                    self.lifecycle = OrderLifecycle::RecoveryRequired;
                }
            }
            OrderEventKind::Reconciled {
                exchange_order_id,
                status,
                filled,
                remaining,
                total_quantity,
                limit_price,
            } => {
                if self
                    .authoritative_floor
                    .is_some_and(|floor| event.observed_at < floor)
                {
                    return Ok(false);
                }
                let metadata_is_current = self
                    .cumulative_fill_snapshot
                    .is_none_or(|previous| event.observed_at >= previous.observed_at);
                if metadata_is_current {
                    if let Some(total_quantity) = total_quantity {
                        if *total_quantity < *filled {
                            return Err(ExecutionError::Overfill);
                        }
                        self.intent.quantity = *total_quantity;
                    }
                    if let Some(limit_price) = limit_price {
                        self.intent.limit_price = *limit_price;
                    }
                }
                self.clear_pending_mutations();
                self.authoritative_floor = None;
                if let Some(exchange_order_id) = exchange_order_id {
                    set_exchange_id(&mut self.exchange_order_id, exchange_order_id)?;
                }
                let next = CumulativeFillSnapshot {
                    observed_at: event.observed_at,
                    filled: *filled,
                    remaining: *remaining,
                    status: *status,
                };
                self.cumulative_fill_snapshot = Some(match self.cumulative_fill_snapshot {
                    Some(previous) if previous.observed_at > next.observed_at => {
                        CumulativeFillSnapshot {
                            filled: previous.filled.max(next.filled),
                            ..previous
                        }
                    }
                    Some(previous) => CumulativeFillSnapshot {
                        filled: previous.filled.max(next.filled),
                        ..next
                    },
                    None => next,
                });
                self.recompute_authoritative_fill_state()?;
            }
        }
        self.processed_event_ids.insert(event.event_id.clone());
        self.transition_sequence = self.transition_sequence.saturating_add(1);
        self.last_transition_at = self.last_transition_at.max(event.observed_at);
        Ok(true)
    }

    #[must_use]
    pub fn pessimistic_pending_exposure(&self) -> CountMicros {
        if self.lifecycle.is_terminal() {
            CountMicros::ZERO
        } else if let Some(pending_total) = self.pending_amend_total {
            CountMicros::new(
                pending_total
                    .raw()
                    .saturating_sub(self.filled_quantity.raw())
                    .max(self.remaining_quantity.raw()),
            )
            .unwrap_or(self.remaining_quantity)
        } else {
            self.remaining_quantity
        }
    }

    fn clear_pending_mutations(&mut self) {
        self.pending_amend_price = None;
        self.pending_amend_total = None;
        self.pending_decrease_remaining = None;
    }

    fn raise_authoritative_floor(&mut self, at: TimestampNs) {
        self.authoritative_floor = Some(
            self.authoritative_floor
                .map_or(at, |current| current.max(at)),
        );
    }

    fn recompute_authoritative_fill_state(&mut self) -> Result<(), ExecutionError> {
        let effective_total = self.pending_amend_total.unwrap_or(self.intent.quantity);
        let private_total = self.private_fills.values().try_fold(0_i64, |total, fill| {
            total
                .checked_add(fill.quantity.raw())
                .ok_or(ExecutionError::ArithmeticOverflow)
        })?;

        let (filled_raw, remaining_raw, snapshot_status) =
            if let Some(snapshot) = self.cumulative_fill_snapshot {
                let pre_snapshot_private = self
                    .private_fills
                    .values()
                    .filter(|fill| fill.matched_at <= snapshot.observed_at)
                    .try_fold(0_i64, |total, fill| {
                        total
                            .checked_add(fill.quantity.raw())
                            .ok_or(ExecutionError::ArithmeticOverflow)
                    })?;
                let post_snapshot_private = private_total
                    .checked_sub(pre_snapshot_private)
                    .ok_or(ExecutionError::ArithmeticOverflow)?;
                let filled_raw = snapshot
                    .filled
                    .raw()
                    .max(pre_snapshot_private)
                    .checked_add(post_snapshot_private)
                    .ok_or(ExecutionError::ArithmeticOverflow)?;
                let fills_beyond_snapshot = filled_raw.saturating_sub(snapshot.filled.raw());
                let remaining_raw = snapshot
                    .remaining
                    .raw()
                    .saturating_sub(fills_beyond_snapshot);
                (filled_raw, remaining_raw, Some(snapshot.status))
            } else {
                (
                    private_total,
                    effective_total.raw().saturating_sub(private_total),
                    None,
                )
            };

        if filled_raw > effective_total.raw() || remaining_raw > effective_total.raw() {
            return Err(ExecutionError::Overfill);
        }
        self.filled_quantity = CountMicros::new(filled_raw)?;
        self.remaining_quantity = CountMicros::new(remaining_raw)?;
        self.lifecycle = match snapshot_status {
            Some(ReconciledStatus::Open) | None => lifecycle_after_authoritative_quantities(
                effective_total,
                self.filled_quantity,
                self.remaining_quantity,
                self.lifecycle,
            ),
            Some(ReconciledStatus::Cancelled) => {
                if self.filled_quantity == effective_total {
                    OrderLifecycle::Filled
                } else {
                    OrderLifecycle::Cancelled
                }
            }
            Some(ReconciledStatus::Filled) => OrderLifecycle::Filled,
            Some(ReconciledStatus::Expired) => {
                if self.filled_quantity == effective_total {
                    OrderLifecycle::Filled
                } else {
                    OrderLifecycle::Expired
                }
            }
            Some(ReconciledStatus::Rejected | ReconciledStatus::ConfirmedAbsent) => {
                if self.filled_quantity.is_zero() {
                    OrderLifecycle::Rejected
                } else {
                    OrderLifecycle::RecoveryRequired
                }
            }
        };
        Ok(())
    }
}

fn lifecycle_after_authoritative_quantities(
    requested: CountMicros,
    filled: CountMicros,
    remaining: CountMicros,
    current: OrderLifecycle,
) -> OrderLifecycle {
    if filled == requested || remaining.is_zero() && !filled.is_zero() {
        OrderLifecycle::Filled
    } else if !filled.is_zero() {
        OrderLifecycle::PartiallyFilledOpen
    } else if current == OrderLifecycle::PendingCancel {
        OrderLifecycle::PendingCancel
    } else {
        OrderLifecycle::Open
    }
}

fn set_exchange_id(target: &mut Option<String>, incoming: &str) -> Result<(), ExecutionError> {
    if let Some(existing) = target {
        if existing != incoming {
            return Err(ExecutionError::OwnershipMismatch);
        }
    } else {
        *target = Some(incoming.to_owned());
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GatewayCreateOutcome {
    Accepted {
        exchange_order_id: String,
        remaining: CountMicros,
        cumulative_fill: Option<GatewayCumulativeFill>,
        immediate_fill: Option<GatewayImmediateFill>,
    },
    Rejected {
        reason: String,
    },
    Ambiguous {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayImmediateFill {
    pub fill_id: String,
    pub quantity: CountMicros,
    pub fee_micros: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GatewayCumulativeFill {
    pub filled: CountMicros,
    pub observed_at: TimestampNs,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayAmendOutcome {
    /// Matching-engine timestamp at which the mutation was processed.
    pub mutation_at: TimestampNs,
    /// Actual resting quantity reported by the successful V2 mutation.
    pub remaining: CountMicros,
    /// Optional post-amend GET snapshot, admitted only when its exchange
    /// update time is at least the mutation timestamp.
    pub authoritative: Option<ReconciledOrder>,
    pub cumulative_fill: Option<GatewayCumulativeFill>,
    pub immediate_fill: Option<GatewayImmediateFill>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayDecreaseOutcome {
    /// Matching-engine timestamp at which the mutation was processed.
    pub mutation_at: TimestampNs,
    /// The successful mutation response's new resting quantity.
    pub remaining: CountMicros,
    /// Present only when a post-write readback is at least as new as the
    /// mutation. A lagging REST readback is never promoted to current truth.
    pub authoritative: Option<ReconciledOrder>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayCancelOutcome {
    /// Matching-engine timestamp at which the mutation was processed.
    pub mutation_at: TimestampNs,
    /// Present only when a post-write readback is at least as new as the
    /// mutation. The successful cancel response remains the immediate truth.
    pub authoritative: Option<ReconciledOrder>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AmendRequest {
    pub new_price: PriceMicros,
    pub new_total_quantity: CountMicros,
}

#[derive(Debug, Error)]
pub enum GatewayError {
    #[error("transport error: {0}")]
    Transport(String),
    #[error("exchange rejected request: {0}")]
    Rejected(String),
    #[error("response schema error: {0}")]
    Schema(String),
    #[error("authentication/signing error: {0}")]
    Authentication(String),
}

pub trait OrderGateway {
    fn create(&mut self, intent: &OrderIntent) -> Result<GatewayCreateOutcome, GatewayError>;
    fn get_by_client_order_id(
        &mut self,
        client_order_id: &str,
    ) -> Result<ClientOrderLookup, GatewayError>;
    fn get_by_exchange_order_id(
        &mut self,
        exchange_order_id: &str,
    ) -> Result<ReconciledOrder, GatewayError>;
    fn amend(
        &mut self,
        order: &DurableOrder,
        request: &AmendRequest,
    ) -> Result<GatewayAmendOutcome, GatewayError>;
    fn decrease(
        &mut self,
        exchange_order_id: &str,
        reduce_to: CountMicros,
    ) -> Result<GatewayDecreaseOutcome, GatewayError>;
    fn cancel(&mut self, exchange_order_id: &str) -> Result<GatewayCancelOutcome, GatewayError>;
}

pub trait FinalWriteGuard {
    fn check_immediately_before_write(&self) -> Result<(), ExecutionError>;

    fn check_immediately_before_risk_reduction(&self) -> Result<(), ExecutionError> {
        self.check_immediately_before_write()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciledOrder {
    pub exchange_order_id: Option<String>,
    pub status: ReconciledStatus,
    pub filled: CountMicros,
    pub remaining: CountMicros,
    /// Exchange-authoritative initial/total quantity, including a successful
    /// amendment that was not acknowledged locally.
    #[serde(default)]
    pub total_quantity: Option<CountMicros>,
    /// Exchange-authoritative YES-book price. The execution engine converts
    /// this back to the durable order's original intent-side price.
    #[serde(default)]
    pub yes_book_price: Option<PriceMicros>,
    /// Exchange state-update time covered by this cumulative snapshot.
    pub observed_at: TimestampNs,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientOrderLookup {
    Found(ReconciledOrder),
    ConfirmedAbsent,
    Indeterminate(String),
}

#[derive(Debug, Error)]
pub enum ExecutionError {
    #[error("invalid order: {0}")]
    InvalidOrder(String),
    #[error("fee schedule is not resolved for the fill")]
    FeeUnresolved,
    #[error("arithmetic overflow")]
    ArithmeticOverflow,
    #[error("order event does not match durable ownership")]
    OwnershipMismatch,
    #[error("authoritative fills exceed requested quantity")]
    Overfill,
    #[error("unknown durable order {0}")]
    UnknownOrder(String),
    #[error("duplicate durable order {0}")]
    DuplicateOrder(String),
    #[error("write budget is exhausted")]
    WriteBudgetExhausted,
    #[error("cancel reserve would be consumed by new risk")]
    CancelReserveProtected,
    #[error("external gateway failed: {0}")]
    Gateway(#[from] GatewayError),
    #[error("critical journal failed: {0}")]
    Recorder(#[from] RecorderError),
    #[error("domain validation failed: {0}")]
    Domain(#[from] dms_domain::DomainError),
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct OrderLedger {
    orders: BTreeMap<String, DurableOrder>,
}

impl OrderLedger {
    pub fn insert(&mut self, order: DurableOrder) -> Result<(), ExecutionError> {
        let client_id = order.intent.client_order_id.clone();
        if self.orders.insert(client_id.clone(), order).is_some() {
            return Err(ExecutionError::DuplicateOrder(client_id));
        }
        Ok(())
    }

    pub fn apply(&mut self, event: &OrderEvent) -> Result<bool, ExecutionError> {
        self.orders
            .get_mut(&event.client_order_id)
            .ok_or_else(|| ExecutionError::UnknownOrder(event.client_order_id.clone()))?
            .apply(event)
    }

    #[must_use]
    pub fn get(&self, client_order_id: &str) -> Option<&DurableOrder> {
        self.orders.get(client_order_id)
    }

    #[must_use]
    pub fn get_by_exchange_order_id(&self, exchange_order_id: &str) -> Option<&DurableOrder> {
        self.orders
            .values()
            .find(|order| order.exchange_order_id.as_deref() == Some(exchange_order_id))
    }

    pub fn iter(&self) -> impl Iterator<Item = &DurableOrder> {
        self.orders.values()
    }

    pub fn pessimistic_pending_exposure(&self) -> Result<CountMicros, ExecutionError> {
        self.orders
            .values()
            .try_fold(CountMicros::ZERO, |sum, order| {
                sum.checked_add(order.pessimistic_pending_exposure())
                    .map_err(ExecutionError::from)
            })
    }

    #[must_use]
    pub fn recovery_required(&self) -> bool {
        self.orders
            .values()
            .any(|order| order.lifecycle == OrderLifecycle::RecoveryRequired)
    }
}

#[derive(Debug, Clone)]
pub struct WriteBudget {
    available: u32,
    cancel_reserve: u32,
    refill_rate_per_second: u32,
    capacity: u32,
    last_refill: Instant,
}

impl WriteBudget {
    pub fn new(available: u32, cancel_reserve: u32) -> Result<Self, ExecutionError> {
        if cancel_reserve >= available {
            return Err(ExecutionError::CancelReserveProtected);
        }
        Ok(Self {
            available,
            cancel_reserve,
            refill_rate_per_second: 0,
            capacity: available,
            last_refill: Instant::now(),
        })
    }

    pub fn token_bucket(
        refill_rate_per_second: u32,
        capacity: u32,
        cancel_reserve: u32,
    ) -> Result<Self, ExecutionError> {
        if refill_rate_per_second == 0 || capacity == 0 || cancel_reserve >= capacity {
            return Err(ExecutionError::CancelReserveProtected);
        }
        Ok(Self {
            available: capacity,
            cancel_reserve,
            refill_rate_per_second,
            capacity,
            last_refill: Instant::now(),
        })
    }

    pub fn consume_new_risk(&mut self, cost: u32) -> Result<(), ExecutionError> {
        self.refill();
        if self.available < cost {
            return Err(ExecutionError::WriteBudgetExhausted);
        }
        if self.available - cost < self.cancel_reserve {
            return Err(ExecutionError::CancelReserveProtected);
        }
        self.available -= cost;
        Ok(())
    }

    pub fn consume_risk_reduction(&mut self, cost: u32) -> Result<(), ExecutionError> {
        self.refill();
        if self.available < cost {
            return Err(ExecutionError::WriteBudgetExhausted);
        }
        self.available -= cost;
        Ok(())
    }

    fn can_afford_risk_reduction(&mut self, cost: u32) -> bool {
        self.refill();
        self.available >= cost
    }

    fn refill(&mut self) {
        if self.refill_rate_per_second == 0 {
            return;
        }
        let elapsed = self.last_refill.elapsed();
        let whole_tokens = elapsed
            .as_nanos()
            .saturating_mul(u128::from(self.refill_rate_per_second))
            / 1_000_000_000;
        let tokens = u32::try_from(whole_tokens).unwrap_or(u32::MAX);
        if tokens == 0 {
            return;
        }
        self.available = self.available.saturating_add(tokens).min(self.capacity);
        let consumed_ns = u128::from(tokens).saturating_mul(1_000_000_000)
            / u128::from(self.refill_rate_per_second);
        let consumed_ns = u64::try_from(consumed_ns).unwrap_or(u64::MAX);
        self.last_refill += std::time::Duration::from_nanos(consumed_ns);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointCosts {
    pub create: u32,
    pub amend: u32,
    pub decrease: u32,
    pub cancel: u32,
}

pub struct ExecutionEngine<G, R, W> {
    gateway: G,
    recorder: R,
    write_guard: W,
    ledger: OrderLedger,
    budget: WriteBudget,
    endpoint_costs: EndpointCosts,
}

impl<G, R, W> ExecutionEngine<G, R, W>
where
    G: OrderGateway,
    R: CriticalRecorder,
    W: FinalWriteGuard,
{
    pub fn new(
        gateway: G,
        recorder: R,
        write_guard: W,
        budget: WriteBudget,
        endpoint_costs: EndpointCosts,
    ) -> Self {
        Self {
            gateway,
            recorder,
            write_guard,
            ledger: OrderLedger::default(),
            budget,
            endpoint_costs,
        }
    }

    #[allow(clippy::too_many_lines)]
    pub fn submit(
        &mut self,
        intent: OrderIntent,
        rules: &MarketRules,
    ) -> Result<&DurableOrder, ExecutionError> {
        rules.validate(&intent)?;
        if intent.reduce_only {
            self.budget
                .consume_risk_reduction(self.endpoint_costs.create)?;
        } else {
            self.budget.consume_new_risk(self.endpoint_costs.create)?;
        }
        let risk_reduction = intent.reduce_only;
        let client_id = intent.client_order_id.clone();
        let persisted = event(
            &client_id,
            "intent-persisted",
            intent.created_at,
            OrderEventKind::IntentPersisted,
        );
        self.record_event(&persisted)?;
        let mut order = DurableOrder::bootstrap(intent);
        order.apply(&persisted)?;
        self.ledger.insert(order)?;

        let submit = event(
            &client_id,
            "submit-started",
            self.ledger
                .get(&client_id)
                .expect("order was inserted")
                .intent
                .created_at,
            OrderEventKind::SubmitStarted,
        );
        self.record_and_apply(&submit)?;
        if risk_reduction {
            self.write_guard.check_immediately_before_risk_reduction()?;
        } else {
            self.write_guard.check_immediately_before_write()?;
        }
        let outcome = match self
            .gateway
            .create(&self.ledger.get(&client_id).expect("order exists").intent)
        {
            Ok(outcome) => outcome,
            Err(error) => {
                let created_at = self
                    .ledger
                    .get(&client_id)
                    .expect("order exists")
                    .intent
                    .created_at;
                self.record_mutation_ambiguity(&client_id, created_at, "create", &error)?;
                return Err(ExecutionError::Gateway(error));
            }
        };
        match outcome {
            GatewayCreateOutcome::Accepted {
                exchange_order_id,
                remaining,
                cumulative_fill,
                immediate_fill,
            } => {
                let acknowledged = event(
                    &client_id,
                    "create-ack",
                    self.ledger
                        .get(&client_id)
                        .expect("order exists")
                        .intent
                        .created_at,
                    OrderEventKind::Acknowledged {
                        exchange_order_id: exchange_order_id.clone(),
                        remaining,
                    },
                );
                self.record_and_apply(&acknowledged)?;
                if let Some(snapshot) = cumulative_fill {
                    let requested = self
                        .ledger
                        .get(&client_id)
                        .expect("order exists")
                        .intent
                        .quantity;
                    let status = if snapshot.filled >= requested {
                        ReconciledStatus::Filled
                    } else if remaining.is_zero() {
                        ReconciledStatus::Cancelled
                    } else {
                        ReconciledStatus::Open
                    };
                    let cumulative = event(
                        &client_id,
                        &format!("create-cumulative-{}", snapshot.observed_at.raw()),
                        snapshot.observed_at,
                        OrderEventKind::Reconciled {
                            exchange_order_id: Some(exchange_order_id.clone()),
                            status,
                            filled: snapshot.filled,
                            remaining,
                            total_quantity: None,
                            limit_price: None,
                        },
                    );
                    self.record_and_apply(&cumulative)?;
                }
                if let Some(fill) = immediate_fill {
                    let immediate = event(
                        &client_id,
                        &format!("immediate-fill-{}", fill.fill_id),
                        self.ledger
                            .get(&client_id)
                            .expect("order exists")
                            .intent
                            .created_at,
                        OrderEventKind::Fill {
                            fill_id: fill.fill_id,
                            quantity: fill.quantity,
                            fee_micros: fill.fee_micros,
                            matched_at: cumulative_fill.map(|snapshot| snapshot.observed_at),
                        },
                    );
                    self.record_and_apply(&immediate)?;
                }
            }
            GatewayCreateOutcome::Rejected { reason } => {
                let rejected = event(
                    &client_id,
                    "create-rejected",
                    self.ledger
                        .get(&client_id)
                        .expect("order exists")
                        .intent
                        .created_at,
                    OrderEventKind::Rejected { reason },
                );
                self.record_and_apply(&rejected)?;
            }
            GatewayCreateOutcome::Ambiguous { reason } => {
                let ambiguous = event(
                    &client_id,
                    "create-ambiguous",
                    self.ledger
                        .get(&client_id)
                        .expect("order exists")
                        .intent
                        .created_at,
                    OrderEventKind::TransportAmbiguous { operation: reason },
                );
                self.record_and_apply(&ambiguous)?;
                self.reconcile_unknown_create(&client_id)?;
            }
        }
        self.ledger
            .get(&client_id)
            .ok_or(ExecutionError::UnknownOrder(client_id))
    }

    pub fn apply_private_event(&mut self, event: &OrderEvent) -> Result<bool, ExecutionError> {
        self.record_event(event)?;
        self.ledger.apply(event)
    }

    pub fn bootstrap_reconciled_order(
        &mut self,
        intent: OrderIntent,
        authoritative: ReconciledOrder,
        at: TimestampNs,
    ) -> Result<(), ExecutionError> {
        let client_order_id = intent.client_order_id.clone();
        let mut order = DurableOrder::bootstrap(intent);
        order.lifecycle = OrderLifecycle::BootstrapUnknown;
        self.ledger.insert(order)?;
        let persisted = event(
            &client_order_id,
            &format!("restart-intent-{at:?}"),
            at,
            OrderEventKind::IntentPersisted,
        );
        self.record_and_apply(&persisted)?;
        self.apply_reconciliation(&client_order_id, at, "restart-authoritative", authoritative)
    }

    pub fn amend(
        &mut self,
        client_order_id: &str,
        request: AmendRequest,
        rules: &MarketRules,
        at: TimestampNs,
    ) -> Result<&DurableOrder, ExecutionError> {
        let current = self
            .ledger
            .get(client_order_id)
            .cloned()
            .ok_or_else(|| ExecutionError::UnknownOrder(client_order_id.to_owned()))?;
        if current.lifecycle.is_terminal()
            || current.lifecycle == OrderLifecycle::RecoveryRequired
            || request.new_total_quantity < current.filled_quantity
        {
            return Err(ExecutionError::InvalidOrder(
                "order is not eligible for an amend".to_owned(),
            ));
        }
        let mut candidate = current.intent.clone();
        candidate.limit_price = request.new_price;
        candidate.quantity = request.new_total_quantity;
        rules.validate(&candidate)?;
        if request.new_total_quantity > current.intent.quantity {
            self.budget.consume_new_risk(self.endpoint_costs.amend)?;
        } else {
            self.budget
                .consume_risk_reduction(self.endpoint_costs.amend)?;
        }
        let requested = event(
            client_order_id,
            &format!("amend-request-{}", at.raw()),
            at,
            OrderEventKind::AmendRequested {
                new_price: request.new_price,
                new_quantity: request.new_total_quantity,
            },
        );
        self.record_and_apply(&requested)?;
        if request.new_total_quantity > current.intent.quantity {
            self.write_guard.check_immediately_before_write()?;
        } else {
            self.write_guard.check_immediately_before_risk_reduction()?;
        }
        let outcome = match self.gateway.amend(&current, &request) {
            Ok(outcome) => outcome,
            Err(error) => {
                self.record_mutation_ambiguity(client_order_id, at, "amend", &error)?;
                self.reconcile_exchange(client_order_id, at)?;
                return self
                    .ledger
                    .get(client_order_id)
                    .ok_or_else(|| ExecutionError::UnknownOrder(client_order_id.to_owned()));
            }
        };
        let acknowledged = event(
            client_order_id,
            &format!("amend-ack-{}", outcome.mutation_at.raw()),
            outcome.mutation_at,
            OrderEventKind::AmendAcknowledged {
                new_price: request.new_price,
                new_total_quantity: request.new_total_quantity,
                remaining: outcome.remaining,
            },
        );
        self.record_and_apply(&acknowledged)?;
        if let Some(snapshot) = outcome.cumulative_fill {
            let status = if snapshot.filled >= request.new_total_quantity {
                ReconciledStatus::Filled
            } else if outcome.remaining.is_zero() {
                ReconciledStatus::Cancelled
            } else {
                ReconciledStatus::Open
            };
            let cumulative = event(
                client_order_id,
                &format!("amend-cumulative-{}", snapshot.observed_at.raw()),
                snapshot.observed_at,
                OrderEventKind::Reconciled {
                    exchange_order_id: current.exchange_order_id.clone(),
                    status,
                    filled: snapshot.filled,
                    remaining: outcome.remaining,
                    total_quantity: Some(request.new_total_quantity),
                    limit_price: Some(request.new_price),
                },
            );
            self.record_and_apply(&cumulative)?;
        }
        if let Some(authoritative) = outcome.authoritative {
            self.apply_reconciliation(
                client_order_id,
                at,
                "amend-authoritative-readback",
                authoritative,
            )?;
        }
        if let Some(fill) = outcome.immediate_fill {
            let immediate = event(
                client_order_id,
                &format!("amend-fill-{}", fill.fill_id),
                at,
                OrderEventKind::Fill {
                    fill_id: fill.fill_id,
                    quantity: fill.quantity,
                    fee_micros: fill.fee_micros,
                    matched_at: outcome.cumulative_fill.map(|snapshot| snapshot.observed_at),
                },
            );
            self.record_and_apply(&immediate)?;
        }
        self.ledger
            .get(client_order_id)
            .ok_or_else(|| ExecutionError::UnknownOrder(client_order_id.to_owned()))
    }

    pub fn decrease(
        &mut self,
        client_order_id: &str,
        reduce_to: CountMicros,
        at: TimestampNs,
    ) -> Result<&DurableOrder, ExecutionError> {
        let current = self
            .ledger
            .get(client_order_id)
            .cloned()
            .ok_or_else(|| ExecutionError::UnknownOrder(client_order_id.to_owned()))?;
        let exchange_order_id = current
            .exchange_order_id
            .as_deref()
            .ok_or_else(|| ExecutionError::InvalidOrder("exchange order ID is unknown".to_owned()))?
            .to_owned();
        if current.lifecycle.is_terminal() || reduce_to >= current.remaining_quantity {
            return Err(ExecutionError::InvalidOrder(
                "decrease must lower a nonterminal remaining quantity".to_owned(),
            ));
        }
        self.budget
            .consume_risk_reduction(self.endpoint_costs.decrease)?;
        let requested = event(
            client_order_id,
            &format!("decrease-request-{}", at.raw()),
            at,
            OrderEventKind::DecreaseRequested {
                new_quantity: reduce_to,
            },
        );
        self.record_and_apply(&requested)?;
        self.write_guard.check_immediately_before_risk_reduction()?;
        let outcome = match self.gateway.decrease(&exchange_order_id, reduce_to) {
            Ok(outcome) => outcome,
            Err(error) => {
                self.record_mutation_ambiguity(client_order_id, at, "decrease", &error)?;
                self.reconcile_exchange(client_order_id, at)?;
                return self
                    .ledger
                    .get(client_order_id)
                    .ok_or_else(|| ExecutionError::UnknownOrder(client_order_id.to_owned()));
            }
        };
        let acknowledged = event(
            client_order_id,
            &format!("decrease-ack-{}", outcome.mutation_at.raw()),
            outcome.mutation_at,
            OrderEventKind::DecreaseAcknowledged {
                remaining: outcome.remaining,
            },
        );
        self.record_and_apply(&acknowledged)?;
        if let Some(authoritative) = outcome.authoritative {
            self.apply_reconciliation(client_order_id, at, "decrease-readback", authoritative)?;
        }
        self.ledger
            .get(client_order_id)
            .ok_or_else(|| ExecutionError::UnknownOrder(client_order_id.to_owned()))
    }

    pub fn cancel(
        &mut self,
        client_order_id: &str,
        at: TimestampNs,
    ) -> Result<&DurableOrder, ExecutionError> {
        let current = self
            .ledger
            .get(client_order_id)
            .cloned()
            .ok_or_else(|| ExecutionError::UnknownOrder(client_order_id.to_owned()))?;
        let exchange_order_id = current
            .exchange_order_id
            .as_deref()
            .ok_or_else(|| ExecutionError::InvalidOrder("exchange order ID is unknown".to_owned()))?
            .to_owned();
        if current.lifecycle.is_terminal() {
            return Ok(self
                .ledger
                .get(client_order_id)
                .expect("terminal order exists"));
        }
        self.budget
            .consume_risk_reduction(self.endpoint_costs.cancel)?;
        let requested = event(
            client_order_id,
            &format!("cancel-request-{}", at.raw()),
            at,
            OrderEventKind::CancelRequested,
        );
        self.record_and_apply(&requested)?;
        self.write_guard.check_immediately_before_risk_reduction()?;
        let outcome = match self.gateway.cancel(&exchange_order_id) {
            Ok(outcome) => outcome,
            Err(error) => {
                self.record_mutation_ambiguity(client_order_id, at, "cancel", &error)?;
                self.reconcile_exchange(client_order_id, at)?;
                return self
                    .ledger
                    .get(client_order_id)
                    .ok_or_else(|| ExecutionError::UnknownOrder(client_order_id.to_owned()));
            }
        };
        let acknowledged = event(
            client_order_id,
            &format!("cancel-ack-{}", outcome.mutation_at.raw()),
            outcome.mutation_at,
            OrderEventKind::CancelAcknowledged,
        );
        self.record_and_apply(&acknowledged)?;
        if let Some(authoritative) = outcome.authoritative {
            self.apply_reconciliation(client_order_id, at, "cancel-readback", authoritative)?;
        }
        self.ledger
            .get(client_order_id)
            .ok_or_else(|| ExecutionError::UnknownOrder(client_order_id.to_owned()))
    }

    pub fn reconcile_unknown_create(
        &mut self,
        client_order_id: &str,
    ) -> Result<(), ExecutionError> {
        let authoritative = self.gateway.get_by_client_order_id(client_order_id)?;
        let created_at = self
            .ledger
            .get(client_order_id)
            .ok_or_else(|| ExecutionError::UnknownOrder(client_order_id.to_owned()))?
            .intent
            .created_at;
        let reconciled = match authoritative {
            ClientOrderLookup::Found(order) => order,
            ClientOrderLookup::ConfirmedAbsent => ReconciledOrder {
                exchange_order_id: None,
                status: ReconciledStatus::ConfirmedAbsent,
                filled: CountMicros::ZERO,
                remaining: CountMicros::ZERO,
                total_quantity: None,
                yes_book_price: None,
                observed_at: created_at,
            },
            ClientOrderLookup::Indeterminate(_) => return Ok(()),
        };
        let observed_at = reconciled.observed_at;
        let event = event(
            client_order_id,
            &format!("unknown-create-reconciled-{}", observed_at.raw()),
            observed_at,
            OrderEventKind::Reconciled {
                exchange_order_id: reconciled.exchange_order_id,
                status: reconciled.status,
                filled: reconciled.filled,
                remaining: reconciled.remaining,
                total_quantity: reconciled.total_quantity,
                limit_price: reconciled
                    .yes_book_price
                    .map(|price| {
                        intent_price_from_yes_book(
                            self.ledger
                                .get(client_order_id)
                                .expect("order exists")
                                .intent
                                .side,
                            price,
                        )
                    })
                    .transpose()?,
            },
        );
        self.record_and_apply(&event)?;
        Ok(())
    }

    pub fn reconcile_exchange(
        &mut self,
        client_order_id: &str,
        at: TimestampNs,
    ) -> Result<(), ExecutionError> {
        let exchange_order_id = self
            .ledger
            .get(client_order_id)
            .and_then(|order| order.exchange_order_id.as_deref())
            .ok_or_else(|| ExecutionError::InvalidOrder("exchange order ID is unknown".to_owned()))?
            .to_owned();
        let authoritative = self.gateway.get_by_exchange_order_id(&exchange_order_id)?;
        self.apply_reconciliation(client_order_id, at, "exchange-reconciled", authoritative)
    }

    pub fn reconcile_all(&mut self, at: TimestampNs) -> Result<(), ExecutionError> {
        let owned_orders = self
            .ledger
            .iter()
            .filter(|order| !order.lifecycle.is_terminal())
            .map(|order| {
                (
                    order.intent.client_order_id.clone(),
                    order.exchange_order_id.is_some(),
                )
            })
            .collect::<Vec<_>>();
        for (client_order_id, has_exchange_order_id) in owned_orders {
            if has_exchange_order_id {
                self.reconcile_exchange(&client_order_id, at)?;
            } else {
                self.reconcile_unknown_create(&client_order_id)?;
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn cancel_capacity_available(&mut self) -> bool {
        let open_orders = self
            .ledger
            .iter()
            .filter(|order| !order.lifecycle.is_terminal())
            .count();
        let required = u32::try_from(open_orders)
            .unwrap_or(u32::MAX)
            .saturating_mul(self.endpoint_costs.cancel);
        self.budget.can_afford_risk_reduction(required)
    }

    #[must_use]
    pub fn gateway(&self) -> &G {
        &self.gateway
    }

    #[must_use]
    pub fn ledger(&self) -> &OrderLedger {
        &self.ledger
    }

    fn record_event(&mut self, event: &OrderEvent) -> Result<(), ExecutionError> {
        self.recorder.append(
            event.observed_at,
            JournalPayload::Order(serde_json::to_value(event)?),
        )?;
        Ok(())
    }

    fn record_and_apply(&mut self, event: &OrderEvent) -> Result<(), ExecutionError> {
        self.record_event(event)?;
        self.ledger.apply(event)?;
        Ok(())
    }

    fn record_mutation_ambiguity(
        &mut self,
        client_order_id: &str,
        at: TimestampNs,
        operation: &str,
        error: &GatewayError,
    ) -> Result<(), ExecutionError> {
        let ambiguous = event(
            client_order_id,
            &format!("{operation}-ambiguous-{}", at.raw()),
            at,
            OrderEventKind::TransportAmbiguous {
                operation: format!("{operation}: {error}"),
            },
        );
        self.record_and_apply(&ambiguous)
    }

    fn apply_reconciliation(
        &mut self,
        client_order_id: &str,
        _at: TimestampNs,
        suffix: &str,
        authoritative: ReconciledOrder,
    ) -> Result<(), ExecutionError> {
        let reconciled = event(
            client_order_id,
            &format!("{suffix}-{}", authoritative.observed_at.raw()),
            authoritative.observed_at,
            OrderEventKind::Reconciled {
                exchange_order_id: authoritative.exchange_order_id,
                status: authoritative.status,
                filled: authoritative.filled,
                remaining: authoritative.remaining,
                total_quantity: authoritative.total_quantity,
                limit_price: authoritative
                    .yes_book_price
                    .map(|price| {
                        intent_price_from_yes_book(
                            self.ledger
                                .get(client_order_id)
                                .expect("order exists")
                                .intent
                                .side,
                            price,
                        )
                    })
                    .transpose()?,
            },
        );
        self.record_and_apply(&reconciled)
    }
}

fn event(
    client_order_id: &str,
    suffix: &str,
    observed_at: TimestampNs,
    kind: OrderEventKind,
) -> OrderEvent {
    OrderEvent {
        event_id: format!("{client_order_id}:{suffix}"),
        client_order_id: client_order_id.to_owned(),
        observed_at,
        kind,
    }
}

fn intent_price_from_yes_book(
    side: Side,
    yes_book_price: PriceMicros,
) -> Result<PriceMicros, ExecutionError> {
    if side == Side::Yes {
        Ok(yes_book_price)
    } else {
        yes_book_price
            .complement()
            .map_err(|error| ExecutionError::InvalidOrder(error.to_string()))
    }
}

impl From<serde_json::Error> for ExecutionError {
    fn from(value: serde_json::Error) -> Self {
        Self::Recorder(RecorderError::Json(value))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;
    use crate::recorder::{JournalEnvelope, RecorderError};

    fn count(value: i64) -> CountMicros {
        CountMicros::new(value).unwrap()
    }

    fn price(value: i64) -> PriceMicros {
        PriceMicros::new(value).unwrap()
    }

    fn now(value: i64) -> TimestampNs {
        TimestampNs::new(value).unwrap()
    }

    fn intent() -> OrderIntent {
        OrderIntent {
            client_order_id: "strategy-market-impulse-1".to_owned(),
            ticker: "TEST-TICKER".to_owned(),
            side: Side::Yes,
            verb: OrderVerb::Buy,
            quantity: count(2_000_000),
            limit_price: price(500_000),
            time_in_force: TimeInForce::ImmediateOrCancel,
            post_only: false,
            reduce_only: false,
            cancel_on_pause: true,
            created_at: now(10),
            thesis_id: "thesis-1".to_owned(),
            information_impulse_ids: vec!["impulse-1".to_owned()],
            valid_until: now(20),
        }
    }

    fn rules() -> MarketRules {
        MarketRules {
            ticker: "TEST-TICKER".to_owned(),
            market_close_ns: 1_000_000,
            minimum_quantity: count(100_000),
            quantity_increment: count(100_000),
            price_ranges: vec![PriceRange {
                minimum: price(10_000),
                maximum: price(990_000),
                tick_micros: 10_000,
            }],
            rules_manifest_id: "rules-1".to_owned(),
        }
    }

    #[test]
    fn fill_before_ack_and_cancel_after_fill_do_not_regress() {
        let mut order = DurableOrder::bootstrap(intent());
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "fill-a",
                now(12),
                OrderEventKind::Fill {
                    fill_id: "fill-a".to_owned(),
                    quantity: count(2_000_000),
                    fee_micros: 100,
                    matched_at: None,
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "late-ack",
                now(11),
                OrderEventKind::Acknowledged {
                    exchange_order_id: "exchange-1".to_owned(),
                    remaining: CountMicros::ZERO,
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "late-cancel",
                now(13),
                OrderEventKind::CancelAcknowledged,
            ))
            .unwrap();
        assert_eq!(order.lifecycle, OrderLifecycle::Filled);
        assert_eq!(order.filled_quantity, count(2_000_000));
    }

    #[test]
    fn duplicate_private_fill_is_idempotent() {
        let mut order = DurableOrder::bootstrap(intent());
        let fill = event(
            "strategy-market-impulse-1",
            "fill-event-a",
            now(11),
            OrderEventKind::Fill {
                fill_id: "fill-a".to_owned(),
                quantity: count(500_000),
                fee_micros: 20,
                matched_at: None,
            },
        );
        assert!(order.apply(&fill).unwrap());
        assert!(!order.apply(&fill).unwrap());
        assert_eq!(order.filled_quantity, count(500_000));
        assert_eq!(order.fee_micros, 20);
    }

    #[test]
    fn cumulative_snapshot_and_later_private_fill_share_one_quantity() {
        let mut order = DurableOrder::bootstrap(intent());
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "rest-snapshot",
                now(20),
                OrderEventKind::Reconciled {
                    exchange_order_id: Some("exchange-1".to_owned()),
                    status: ReconciledStatus::Cancelled,
                    filled: count(500_000),
                    remaining: CountMicros::ZERO,
                    total_quantity: None,
                    limit_price: None,
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "private-fill-a",
                now(21),
                OrderEventKind::Fill {
                    fill_id: "trade-a".to_owned(),
                    quantity: count(500_000),
                    fee_micros: 700,
                    matched_at: Some(now(19)),
                },
            ))
            .unwrap();

        assert_eq!(order.filled_quantity, count(500_000));
        assert_eq!(order.remaining_quantity, CountMicros::ZERO);
        assert_eq!(order.lifecycle, OrderLifecycle::Cancelled);
        assert_eq!(order.fee_micros, 700);
    }

    #[test]
    fn private_fill_after_cumulative_snapshot_advances_the_total() {
        let mut order = DurableOrder::bootstrap(intent());
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "rest-open",
                now(20),
                OrderEventKind::Reconciled {
                    exchange_order_id: Some("exchange-1".to_owned()),
                    status: ReconciledStatus::Open,
                    filled: count(500_000),
                    remaining: count(1_500_000),
                    total_quantity: None,
                    limit_price: None,
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "private-fill-after",
                now(22),
                OrderEventKind::Fill {
                    fill_id: "trade-after".to_owned(),
                    quantity: count(250_000),
                    fee_micros: 300,
                    matched_at: Some(now(21)),
                },
            ))
            .unwrap();

        assert_eq!(order.filled_quantity, count(750_000));
        assert_eq!(order.remaining_quantity, count(1_250_000));
        assert_eq!(order.lifecycle, OrderLifecycle::PartiallyFilledOpen);
    }

    #[test]
    fn immediate_fill_can_precede_amend_ack_without_using_the_old_total() {
        let mut order = DurableOrder::bootstrap(intent());
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "amend-request",
                now(11),
                OrderEventKind::AmendRequested {
                    new_price: price(510_000),
                    new_quantity: count(3_000_000),
                },
            ))
            .unwrap();
        assert_eq!(order.pessimistic_pending_exposure(), count(3_000_000));
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "amend-fill",
                now(12),
                OrderEventKind::Fill {
                    fill_id: "amend-fill".to_owned(),
                    quantity: count(2_500_000),
                    fee_micros: 100,
                    matched_at: None,
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "amend-ack",
                now(13),
                OrderEventKind::AmendAcknowledged {
                    new_price: price(510_000),
                    new_total_quantity: count(3_000_000),
                    remaining: count(500_000),
                },
            ))
            .unwrap();
        assert_eq!(order.lifecycle, OrderLifecycle::PartiallyFilledOpen);
        assert_eq!(order.intent.quantity, count(3_000_000));
        assert_eq!(order.remaining_quantity, count(500_000));
    }

    #[test]
    fn reconciliation_recovers_successful_ambiguous_size_and_price_amend() {
        let mut order = DurableOrder::bootstrap(intent());
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "amend-request",
                now(11),
                OrderEventKind::AmendRequested {
                    new_price: price(510_000),
                    new_quantity: count(3_000_000),
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "amend-ambiguous",
                now(12),
                OrderEventKind::TransportAmbiguous {
                    operation: "amend response lost".to_owned(),
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "amend-readback",
                now(13),
                OrderEventKind::Reconciled {
                    exchange_order_id: Some("exchange-1".to_owned()),
                    status: ReconciledStatus::Open,
                    filled: CountMicros::ZERO,
                    remaining: count(3_000_000),
                    total_quantity: Some(count(3_000_000)),
                    limit_price: Some(price(510_000)),
                },
            ))
            .unwrap();

        assert_eq!(order.intent.quantity, count(3_000_000));
        assert_eq!(order.intent.limit_price, price(510_000));
        assert_eq!(order.remaining_quantity, count(3_000_000));
        assert_eq!(order.lifecycle, OrderLifecycle::Open);
        assert_eq!(order.pending_amend_total, None);
        assert_eq!(order.pending_amend_price, None);
    }

    #[test]
    fn rejected_overfill_does_not_partially_mutate_durable_state() {
        let mut order = DurableOrder::bootstrap(intent());
        let before = order.clone();
        let error = order
            .apply(&event(
                "strategy-market-impulse-1",
                "overfill",
                now(11),
                OrderEventKind::Fill {
                    fill_id: "overfill".to_owned(),
                    quantity: count(3_000_000),
                    fee_micros: 100,
                    matched_at: None,
                },
            ))
            .unwrap_err();
        assert!(matches!(error, ExecutionError::Overfill));
        assert_eq!(order, before);
    }

    #[test]
    fn pending_cancel_keeps_pessimistic_exposure() {
        let mut order = DurableOrder::bootstrap(intent());
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "cancel-request",
                now(11),
                OrderEventKind::CancelRequested,
            ))
            .unwrap();
        assert_eq!(order.pessimistic_pending_exposure(), order.intent.quantity);
    }

    #[test]
    fn stale_readback_cannot_clear_ambiguous_cancel_watermark() {
        let mut order = DurableOrder::bootstrap(intent());
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "ack",
                now(11),
                OrderEventKind::Acknowledged {
                    exchange_order_id: "exchange-1".to_owned(),
                    remaining: count(2_000_000),
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "cancel-request",
                now(20),
                OrderEventKind::CancelRequested,
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "cancel-response-lost",
                now(21),
                OrderEventKind::TransportAmbiguous {
                    operation: "cancel response lost".to_owned(),
                },
            ))
            .unwrap();

        assert!(
            !order
                .apply(&event(
                    "strategy-market-impulse-1",
                    "stale-open-readback",
                    now(19),
                    OrderEventKind::Reconciled {
                        exchange_order_id: Some("exchange-1".to_owned()),
                        status: ReconciledStatus::Open,
                        filled: CountMicros::ZERO,
                        remaining: count(2_000_000),
                        total_quantity: Some(count(2_000_000)),
                        limit_price: Some(price(500_000)),
                    },
                ))
                .unwrap()
        );
        assert_eq!(order.lifecycle, OrderLifecycle::RecoveryRequired);
        assert_eq!(order.authoritative_floor, Some(now(20)));

        assert!(
            order
                .apply(&event(
                    "strategy-market-impulse-1",
                    "new-cancelled-readback",
                    now(22),
                    OrderEventKind::Reconciled {
                        exchange_order_id: Some("exchange-1".to_owned()),
                        status: ReconciledStatus::Cancelled,
                        filled: CountMicros::ZERO,
                        remaining: CountMicros::ZERO,
                        total_quantity: Some(count(2_000_000)),
                        limit_price: Some(price(500_000)),
                    },
                ))
                .unwrap()
        );
        assert_eq!(order.lifecycle, OrderLifecycle::Cancelled);
        assert_eq!(order.authoritative_floor, None);
    }

    #[test]
    fn amend_response_snapshot_wins_over_old_get_and_deduplicates_private_fill() {
        let mut order = DurableOrder::bootstrap(intent());
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "ack",
                now(11),
                OrderEventKind::Acknowledged {
                    exchange_order_id: "exchange-1".to_owned(),
                    remaining: count(2_000_000),
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "amend-request",
                now(20),
                OrderEventKind::AmendRequested {
                    new_price: price(510_000),
                    new_quantity: count(2_000_000),
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "amend-ack",
                now(21),
                OrderEventKind::AmendAcknowledged {
                    new_price: price(510_000),
                    new_total_quantity: count(2_000_000),
                    remaining: CountMicros::ZERO,
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "amend-response-fill",
                now(21),
                OrderEventKind::Reconciled {
                    exchange_order_id: Some("exchange-1".to_owned()),
                    status: ReconciledStatus::Filled,
                    filled: count(2_000_000),
                    remaining: CountMicros::ZERO,
                    total_quantity: Some(count(2_000_000)),
                    limit_price: Some(price(510_000)),
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "old-get",
                now(19),
                OrderEventKind::Reconciled {
                    exchange_order_id: Some("exchange-1".to_owned()),
                    status: ReconciledStatus::Open,
                    filled: CountMicros::ZERO,
                    remaining: count(2_000_000),
                    total_quantity: Some(count(2_000_000)),
                    limit_price: Some(price(500_000)),
                },
            ))
            .unwrap();
        order
            .apply(&event(
                "strategy-market-impulse-1",
                "later-private-fill",
                now(22),
                OrderEventKind::Fill {
                    fill_id: "trade-crossing-amend".to_owned(),
                    quantity: count(2_000_000),
                    fee_micros: 100,
                    matched_at: Some(now(21)),
                },
            ))
            .unwrap();

        assert_eq!(order.lifecycle, OrderLifecycle::Filled);
        assert_eq!(order.filled_quantity, count(2_000_000));
        assert_eq!(order.remaining_quantity, CountMicros::ZERO);
        assert_eq!(order.intent.limit_price, price(510_000));
        assert_eq!(order.fee_micros, 100);
    }

    #[test]
    fn fee_rounding_is_exact_and_schedule_bound() {
        let schedule = FeeSchedule {
            schedule_id: "fixture-schedule".to_owned(),
            effective_at: now(1),
            expires_at: Some(now(100)),
            maker_rate_ppm: 0,
            taker_rate_ppm: 70_000,
            rounding_increment_micros: 100,
            maximum_rounding_reserve_micros: 9_900,
        };
        assert_eq!(
            schedule
                .fee_for_fill(count(1_000_000), price(500_000), false, now(10))
                .unwrap(),
            27_400
        );
        assert!(
            schedule
                .fee_for_fill(count(1_000_000), price(500_000), false, now(100))
                .is_err()
        );
    }

    #[test]
    fn cancel_reserve_cannot_be_spent_on_new_risk() {
        let mut budget = WriteBudget::new(10, 4).unwrap();
        assert!(budget.consume_new_risk(6).is_ok());
        assert!(matches!(
            budget.consume_new_risk(1),
            Err(ExecutionError::CancelReserveProtected)
        ));
        assert!(budget.consume_risk_reduction(4).is_ok());
    }

    #[test]
    fn reduce_only_create_uses_reserved_budget_and_risk_reduction_guard() {
        let gateway = TestGateway {
            create_outcomes: VecDeque::from([GatewayCreateOutcome::Accepted {
                exchange_order_id: "exchange-reduce".to_owned(),
                remaining: CountMicros::ZERO,
                cumulative_fill: None,
                immediate_fill: Some(GatewayImmediateFill {
                    fill_id: "fill-reduce".to_owned(),
                    quantity: count(2_000_000),
                    fee_micros: 0,
                }),
            }]),
            reconciled: None,
            creates: 0,
        };
        let mut engine = ExecutionEngine::new(
            gateway,
            MemoryRecorder::default(),
            DenyNewRisk,
            WriteBudget::new(5, 4).unwrap(),
            EndpointCosts {
                create: 1,
                amend: 1,
                decrease: 1,
                cancel: 1,
            },
        );
        let mut reduce = intent();
        reduce.verb = OrderVerb::Sell;
        reduce.reduce_only = true;
        let result = engine.submit(reduce, &rules()).unwrap();
        assert_eq!(result.lifecycle, OrderLifecycle::Filled);
        assert_eq!(engine.gateway.creates, 1);
    }

    #[test]
    fn create_cumulative_fill_is_visible_before_submit_returns() {
        let gateway = TestGateway {
            create_outcomes: VecDeque::from([GatewayCreateOutcome::Accepted {
                exchange_order_id: "exchange-ioc".to_owned(),
                remaining: CountMicros::ZERO,
                cumulative_fill: Some(GatewayCumulativeFill {
                    filled: count(500_000),
                    observed_at: now(12),
                }),
                immediate_fill: None,
            }]),
            reconciled: None,
            creates: 0,
        };
        let mut engine = ExecutionEngine::new(
            gateway,
            MemoryRecorder::default(),
            AllowWrites,
            WriteBudget::new(10, 4).unwrap(),
            EndpointCosts {
                create: 1,
                amend: 1,
                decrease: 1,
                cancel: 1,
            },
        );

        let order = engine.submit(intent(), &rules()).unwrap();
        assert_eq!(order.filled_quantity, count(500_000));
        assert_eq!(order.remaining_quantity, CountMicros::ZERO);
        assert_eq!(order.lifecycle, OrderLifecycle::Cancelled);
    }

    #[test]
    fn ambiguous_create_reconciles_by_deterministic_client_id_without_resubmit() {
        let gateway = TestGateway {
            create_outcomes: VecDeque::from([GatewayCreateOutcome::Ambiguous {
                reason: "response lost".to_owned(),
            }]),
            reconciled: Some(ReconciledOrder {
                exchange_order_id: Some("exchange-1".to_owned()),
                status: ReconciledStatus::Open,
                filled: CountMicros::ZERO,
                remaining: count(2_000_000),
                total_quantity: Some(count(2_000_000)),
                yes_book_price: Some(price(500_000)),
                observed_at: now(12),
            }),
            creates: 0,
        };
        let mut engine = ExecutionEngine::new(
            gateway,
            MemoryRecorder::default(),
            AllowWrites,
            WriteBudget::new(10, 4).unwrap(),
            EndpointCosts {
                create: 1,
                amend: 1,
                decrease: 1,
                cancel: 1,
            },
        );
        let order = engine.submit(intent(), &rules()).unwrap();
        assert_eq!(order.lifecycle, OrderLifecycle::Open);
        assert_eq!(order.exchange_order_id.as_deref(), Some("exchange-1"));
        assert_eq!(engine.gateway.creates, 1);
    }

    #[test]
    fn ambiguous_create_readback_time_deduplicates_queued_private_fill() {
        let gateway = TestGateway {
            create_outcomes: VecDeque::from([GatewayCreateOutcome::Ambiguous {
                reason: "response lost after matching".to_owned(),
            }]),
            reconciled: Some(ReconciledOrder {
                exchange_order_id: Some("exchange-1".to_owned()),
                status: ReconciledStatus::Open,
                filled: count(500_000),
                remaining: count(1_500_000),
                total_quantity: Some(count(2_000_000)),
                yes_book_price: Some(price(500_000)),
                observed_at: now(20),
            }),
            creates: 0,
        };
        let mut engine = ExecutionEngine::new(
            gateway,
            MemoryRecorder::default(),
            AllowWrites,
            WriteBudget::new(10, 4).unwrap(),
            EndpointCosts {
                create: 1,
                amend: 1,
                decrease: 1,
                cancel: 1,
            },
        );
        let order = engine.submit(intent(), &rules()).unwrap();
        assert_eq!(order.filled_quantity, count(500_000));

        engine
            .apply_private_event(&event(
                "strategy-market-impulse-1",
                "queued-private-fill",
                now(21),
                OrderEventKind::Fill {
                    fill_id: "trade-covered-by-readback".to_owned(),
                    quantity: count(500_000),
                    fee_micros: 700,
                    matched_at: Some(now(19)),
                },
            ))
            .unwrap();
        let reconciled = engine.ledger().get("strategy-market-impulse-1").unwrap();
        assert_eq!(reconciled.filled_quantity, count(500_000));
        assert_eq!(reconciled.remaining_quantity, count(1_500_000));
        assert_eq!(reconciled.fee_micros, 700);
    }

    #[test]
    fn direct_create_error_marks_the_persisted_order_recovery_required() {
        let gateway = TestGateway {
            create_outcomes: VecDeque::new(),
            reconciled: None,
            creates: 0,
        };
        let mut engine = ExecutionEngine::new(
            gateway,
            MemoryRecorder::default(),
            AllowWrites,
            WriteBudget::new(10, 4).unwrap(),
            EndpointCosts {
                create: 1,
                amend: 1,
                decrease: 1,
                cancel: 1,
            },
        );
        assert!(matches!(
            engine.submit(intent(), &rules()),
            Err(ExecutionError::Gateway(_))
        ));
        assert!(engine.ledger().recovery_required());
        assert_eq!(
            engine
                .ledger()
                .get("strategy-market-impulse-1")
                .expect("persisted order")
                .lifecycle,
            OrderLifecycle::RecoveryRequired
        );
    }

    struct TestGateway {
        create_outcomes: VecDeque<GatewayCreateOutcome>,
        reconciled: Option<ReconciledOrder>,
        creates: usize,
    }

    struct MutationSuccessGateway;

    impl OrderGateway for MutationSuccessGateway {
        fn create(&mut self, intent: &OrderIntent) -> Result<GatewayCreateOutcome, GatewayError> {
            Ok(GatewayCreateOutcome::Accepted {
                exchange_order_id: "exchange-mutation".to_owned(),
                remaining: intent.quantity,
                cumulative_fill: None,
                immediate_fill: None,
            })
        }

        fn get_by_client_order_id(
            &mut self,
            _client_order_id: &str,
        ) -> Result<ClientOrderLookup, GatewayError> {
            Ok(ClientOrderLookup::ConfirmedAbsent)
        }

        fn get_by_exchange_order_id(
            &mut self,
            _exchange_order_id: &str,
        ) -> Result<ReconciledOrder, GatewayError> {
            Err(GatewayError::Schema(
                "simulated lagging readback".to_owned(),
            ))
        }

        fn amend(
            &mut self,
            order: &DurableOrder,
            request: &AmendRequest,
        ) -> Result<GatewayAmendOutcome, GatewayError> {
            Ok(GatewayAmendOutcome {
                mutation_at: now(21),
                remaining: CountMicros::new(
                    request.new_total_quantity.raw() - order.filled_quantity.raw(),
                )
                .unwrap(),
                authoritative: None,
                cumulative_fill: None,
                immediate_fill: None,
            })
        }

        fn decrease(
            &mut self,
            _exchange_order_id: &str,
            reduce_to: CountMicros,
        ) -> Result<GatewayDecreaseOutcome, GatewayError> {
            Ok(GatewayDecreaseOutcome {
                mutation_at: now(31),
                remaining: reduce_to,
                authoritative: None,
            })
        }

        fn cancel(
            &mut self,
            _exchange_order_id: &str,
        ) -> Result<GatewayCancelOutcome, GatewayError> {
            Ok(GatewayCancelOutcome {
                mutation_at: now(41),
                authoritative: None,
            })
        }
    }

    #[test]
    fn successful_mutations_keep_local_truth_when_rest_readback_lags() {
        let mut engine = ExecutionEngine::new(
            MutationSuccessGateway,
            MemoryRecorder::default(),
            AllowWrites,
            WriteBudget::new(20, 4).unwrap(),
            EndpointCosts {
                create: 1,
                amend: 1,
                decrease: 1,
                cancel: 1,
            },
        );
        let client_order_id = intent().client_order_id;
        engine.submit(intent(), &rules()).unwrap();

        let amended = engine
            .amend(
                &client_order_id,
                AmendRequest {
                    new_price: price(510_000),
                    new_total_quantity: count(3_000_000),
                },
                &rules(),
                now(20),
            )
            .unwrap();
        assert_eq!(amended.intent.limit_price, price(510_000));
        assert_eq!(amended.intent.quantity, count(3_000_000));
        assert_eq!(amended.remaining_quantity, count(3_000_000));
        assert_eq!(amended.lifecycle, OrderLifecycle::Open);

        let decreased = engine
            .decrease(&client_order_id, count(1_000_000), now(30))
            .unwrap();
        assert_eq!(decreased.remaining_quantity, count(1_000_000));
        assert_eq!(decreased.lifecycle, OrderLifecycle::Open);

        let cancelled = engine.cancel(&client_order_id, now(40)).unwrap();
        assert_eq!(cancelled.remaining_quantity, CountMicros::ZERO);
        assert_eq!(cancelled.lifecycle, OrderLifecycle::Cancelled);
    }

    impl OrderGateway for TestGateway {
        fn create(&mut self, _intent: &OrderIntent) -> Result<GatewayCreateOutcome, GatewayError> {
            self.creates += 1;
            self.create_outcomes
                .pop_front()
                .ok_or_else(|| GatewayError::Transport("no fixture outcome".to_owned()))
        }

        fn get_by_client_order_id(
            &mut self,
            _client_order_id: &str,
        ) -> Result<ClientOrderLookup, GatewayError> {
            Ok(self
                .reconciled
                .clone()
                .map_or(ClientOrderLookup::ConfirmedAbsent, ClientOrderLookup::Found))
        }

        fn get_by_exchange_order_id(
            &mut self,
            _exchange_order_id: &str,
        ) -> Result<ReconciledOrder, GatewayError> {
            self.reconciled
                .clone()
                .ok_or_else(|| GatewayError::Schema("no reconciled order".to_owned()))
        }

        fn amend(
            &mut self,
            _order: &DurableOrder,
            _request: &AmendRequest,
        ) -> Result<GatewayAmendOutcome, GatewayError> {
            Err(GatewayError::Transport(
                "amend is outside this fixture".to_owned(),
            ))
        }

        fn decrease(
            &mut self,
            _exchange_order_id: &str,
            _reduce_to: CountMicros,
        ) -> Result<GatewayDecreaseOutcome, GatewayError> {
            Err(GatewayError::Transport(
                "decrease is outside this fixture".to_owned(),
            ))
        }

        fn cancel(
            &mut self,
            _exchange_order_id: &str,
        ) -> Result<GatewayCancelOutcome, GatewayError> {
            Err(GatewayError::Transport(
                "cancel is outside this fixture".to_owned(),
            ))
        }
    }

    #[derive(Default)]
    struct MemoryRecorder {
        sequence: u64,
    }

    impl CriticalRecorder for MemoryRecorder {
        fn append(
            &mut self,
            recorded_at: TimestampNs,
            payload: JournalPayload,
        ) -> Result<JournalEnvelope, RecorderError> {
            let envelope = JournalEnvelope {
                journal_sequence: self.sequence,
                recorded_at,
                previous_hash: "memory".to_owned(),
                payload_hash: "memory".to_owned(),
                payload,
            };
            self.sequence += 1;
            Ok(envelope)
        }
    }

    struct AllowWrites;

    impl FinalWriteGuard for AllowWrites {
        fn check_immediately_before_write(&self) -> Result<(), ExecutionError> {
            Ok(())
        }
    }

    struct DenyNewRisk;

    impl FinalWriteGuard for DenyNewRisk {
        fn check_immediately_before_write(&self) -> Result<(), ExecutionError> {
            Err(ExecutionError::InvalidOrder(
                "new risk is disabled".to_owned(),
            ))
        }

        fn check_immediately_before_risk_reduction(&self) -> Result<(), ExecutionError> {
            Ok(())
        }
    }
}
