use std::collections::{BTreeMap, VecDeque};

use dms_core::coordinator::DecisionSink;
use dms_core::coordinator::{ExecutableQuotes, PositionSnapshot};
use dms_core::execution::{
    EndpointCosts, ExecutionEngine, ExecutionError, FeeSchedule, FinalWriteGuard, GatewayError,
    MarketRules, OrderEvent, OrderEventKind, OrderGateway, OrderIntent, OrderLifecycle, OrderVerb,
    ReconciledStatus, TimeInForce,
};
use dms_core::kalshi::{LiveKalshiGateway, MillisClock};
use dms_core::kalshi_stream::{KalshiMarketPosition, KalshiPrivateFill, KalshiUserOrder};
use dms_core::recorder::CriticalRecorder;
use dms_domain::{ActionKind, CountMicros, DecisionRecord, Side, TimestampNs};
use serde::Serialize;
use sha2::{Digest, Sha256};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum LiveSinkError {
    #[error("execution engine rejected the action: {0}")]
    Execution(#[from] ExecutionError),
    #[error("domain value rejected: {0}")]
    Domain(#[from] dms_domain::DomainError),
    #[error("selected live action is missing a side, quantity, or limit price")]
    IncompleteAction,
    #[error("private event timestamp overflow")]
    TimestampOverflow,
    #[error("private event references an order not owned by this strategy: {0}")]
    UnknownExchangeOrder(String),
    #[error("an executable bid is unavailable for emergency risk reduction")]
    MissingExitQuote,
    #[error("gateway reconciliation failed: {0}")]
    Gateway(#[from] GatewayError),
    #[error("order reconciliation left an unknown order disposition")]
    ReconciliationIncomplete,
    #[error(
        "new-risk {side:?} quantity {requested} exceeds remaining configured side capacity {remaining}"
    )]
    SidePositionLimit {
        side: Side,
        requested: i64,
        remaining: i64,
    },
    #[error(
        "new-risk quantity {requested} exceeds remaining configured aggregate capacity {remaining}"
    )]
    AggregatePositionLimit { requested: i64, remaining: i64 },
    #[error(
        "private fill fee {actual_micros} is outside the reviewed schedule upper bound {maximum_micros}"
    )]
    FillFeeMismatch {
        actual_micros: i64,
        maximum_micros: i64,
    },
    #[error(
        "operator-selected fee-inclusive per-order funds limit {maximum_funds_micros} cannot fund the minimum valid new-risk quantity {minimum_quantity_micros} (pessimistic fee-inclusive bound {minimum_required_micros})"
    )]
    OrderFundsLimitNoQuantity {
        maximum_funds_micros: i64,
        minimum_quantity_micros: i64,
        minimum_required_micros: i64,
    },
    #[error(
        "final new-risk order cost {required_micros} exceeds the operator-selected fee-inclusive per-order funds limit {maximum_funds_micros}"
    )]
    OrderFundsLimitExceeded {
        maximum_funds_micros: i64,
        required_micros: i64,
    },
    #[error(
        "operator capital allocation {capital_allocation_micros} has no room for a minimum valid new-risk order: current pessimistic commitment {committed_micros}, minimum additional bound {minimum_required_micros}"
    )]
    CapitalAllocationNoQuantity {
        capital_allocation_micros: i64,
        committed_micros: i64,
        minimum_required_micros: i64,
    },
    #[error(
        "final new-risk commitment {committed_with_order_micros} exceeds the operator capital allocation {capital_allocation_micros}"
    )]
    CapitalAllocationExceeded {
        capital_allocation_micros: i64,
        committed_with_order_micros: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LiveOpenOrderSnapshot {
    pub client_order_id: String,
    pub side: String,
    pub action: String,
    pub quantity_micros: i64,
    pub limit_price_micros: i64,
    pub state: String,
    pub last_transition_at_ns: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LiveFillSnapshot {
    pub trade_id: String,
    pub client_order_id: String,
    pub side: String,
    pub action: String,
    pub quantity_micros: i64,
    pub price_micros: i64,
    pub fee_micros: Option<i64>,
    pub matched_at_ns: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LiveOperationalSnapshot {
    pub yes_count_micros: i64,
    pub no_count_micros: i64,
    pub pending_yes_count_micros: i64,
    pub pending_no_count_micros: i64,
    pub capital_allocation_micros: i64,
    pub pessimistic_capital_committed_micros: i64,
    pub remaining_capital_micros: i64,
    pub preferred_full_scale_funds_micros: i64,
    pub conservative_pnl_micros: i64,
    pub risk_stop_required: bool,
    pub orders_reconciled: bool,
    pub open_orders: Vec<LiveOpenOrderSnapshot>,
    pub recent_fills: Vec<LiveFillSnapshot>,
}

pub struct LiveDecisionSink<G, R, W> {
    engine: ExecutionEngine<G, R, W>,
    rules: MarketRules,
    fee_schedule: FeeSchedule,
    maximum_aggregate: CountMicros,
    maximum_yes: CountMicros,
    maximum_no: CountMicros,
    minimum_order_size: CountMicros,
    maximum_order_size: CountMicros,
    order_quantity_increment: CountMicros,
    preferred_full_scale_funds_micros: i64,
    capital_allocation_micros: i64,
    maximum_rest_ns: i64,
    maximum_holding_ns: i64,
    cancel_before_valid_until_ns: i64,
    cancel_on_impulse_change: bool,
    inventory_since: Option<TimestampNs>,
    maximum_loss_micros: i64,
    maximum_drawdown_micros: i64,
    writes_enabled: bool,
    risk_reduction_enabled: bool,
    base_yes: CountMicros,
    base_no: CountMicros,
    /// Fills already represented by the authoritative held-position base.
    /// This is intentionally separate from cash/PnL accounting baselines.
    position_fill_baseline_by_client: BTreeMap<String, CountMicros>,
    fill_baseline_by_client: BTreeMap<String, CountMicros>,
    fee_baseline_by_client: BTreeMap<String, i64>,
    last_market_position_at: Option<TimestampNs>,
    latest_fill_post_position_at: Option<TimestampNs>,
    realized_pnl_micros: i64,
    realized_pnl_baseline_micros: i64,
    position_cost_micros: i64,
    position_fee_cost_micros: i64,
    executable_quotes: Option<ExecutableQuotes>,
    peak_conservative_pnl_micros: i64,
    /// Order-channel messages carry cumulative fill counts but no trade ids.
    /// Defer those snapshots until the fill channel has supplied the matching
    /// deltas, so one execution can never be counted as both an aggregate and
    /// a private fill.
    deferred_order_snapshots: BTreeMap<String, (KalshiUserOrder, TimestampNs)>,
    recent_fills: VecDeque<LiveFillSnapshot>,
}

impl<G, R, W> LiveDecisionSink<G, R, W>
where
    G: OrderGateway,
    R: CriticalRecorder,
    W: FinalWriteGuard,
{
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        gateway: G,
        recorder: R,
        write_guard: W,
        budget: dms_core::execution::WriteBudget,
        endpoint_costs: EndpointCosts,
        rules: MarketRules,
        fee_schedule: FeeSchedule,
        maximum_aggregate: CountMicros,
        maximum_yes: CountMicros,
        maximum_no: CountMicros,
        minimum_order_size: CountMicros,
        maximum_order_size: CountMicros,
        order_quantity_increment: CountMicros,
        preferred_full_scale_funds_micros: i64,
        capital_allocation_micros: i64,
        maximum_rest_ns: i64,
        maximum_holding_ns: i64,
        cancel_before_valid_until_ns: i64,
        cancel_on_impulse_change: bool,
        inventory_baseline_at: TimestampNs,
        maximum_loss_micros: i64,
        maximum_drawdown_micros: i64,
        signed_position_micros: i64,
        position_cost_micros: i64,
        position_fee_cost_micros: i64,
        realized_pnl_baseline_micros: i64,
    ) -> Result<Self, LiveSinkError> {
        let (base_yes, base_no) = split_signed_position(signed_position_micros)?;
        Ok(Self {
            engine: ExecutionEngine::new(gateway, recorder, write_guard, budget, endpoint_costs),
            rules,
            fee_schedule,
            maximum_aggregate,
            maximum_yes,
            maximum_no,
            minimum_order_size,
            maximum_order_size,
            order_quantity_increment,
            preferred_full_scale_funds_micros,
            capital_allocation_micros,
            maximum_rest_ns,
            maximum_holding_ns,
            cancel_before_valid_until_ns,
            cancel_on_impulse_change,
            inventory_since: (!base_yes.is_zero() || !base_no.is_zero())
                .then_some(inventory_baseline_at),
            maximum_loss_micros,
            maximum_drawdown_micros,
            writes_enabled: false,
            risk_reduction_enabled: false,
            base_yes,
            base_no,
            position_fill_baseline_by_client: BTreeMap::new(),
            fill_baseline_by_client: BTreeMap::new(),
            fee_baseline_by_client: BTreeMap::new(),
            last_market_position_at: Some(inventory_baseline_at),
            latest_fill_post_position_at: None,
            realized_pnl_micros: 0,
            realized_pnl_baseline_micros,
            position_cost_micros,
            position_fee_cost_micros,
            executable_quotes: None,
            peak_conservative_pnl_micros: 0,
            deferred_order_snapshots: BTreeMap::new(),
            recent_fills: VecDeque::new(),
        })
    }

    pub fn enable_writes(&mut self) {
        self.writes_enabled = true;
        self.risk_reduction_enabled = true;
    }

    pub fn disable_new_writes(&mut self) {
        self.writes_enabled = false;
    }

    pub fn set_write_entitlements(&mut self, new_risk: bool, risk_reduction: bool) {
        self.writes_enabled = new_risk;
        self.risk_reduction_enabled = risk_reduction;
    }

    #[must_use]
    pub const fn risk_reduction_entitled(&self) -> bool {
        self.risk_reduction_enabled
    }

    pub fn update_market_position(
        &mut self,
        position: &KalshiMarketPosition,
        observed_at: TimestampNs,
    ) -> Result<(), LiveSinkError> {
        let was_flat = self.held_position_is_flat();
        let (yes, no) = split_signed_position(position.signed_position_micros)?;
        self.base_yes = yes;
        self.base_no = no;
        for order in self.engine.ledger().iter() {
            self.position_fill_baseline_by_client
                .insert(order.intent.client_order_id.clone(), order.filled_quantity);
            self.fill_baseline_by_client
                .insert(order.intent.client_order_id.clone(), order.filled_quantity);
            self.fee_baseline_by_client
                .insert(order.intent.client_order_id.clone(), order.fee_micros);
        }
        self.realized_pnl_micros = position
            .realized_pnl_micros
            .saturating_sub(self.realized_pnl_baseline_micros);
        self.position_cost_micros = position.position_cost_micros;
        self.position_fee_cost_micros = position.position_fee_cost_micros;
        self.last_market_position_at = Some(observed_at);
        self.observe_inventory_transition(was_flat, observed_at);
        self.refresh_peak_pnl();
        Ok(())
    }

    pub fn update_executable_quotes(&mut self, quotes: Option<&ExecutableQuotes>) {
        self.executable_quotes = quotes.cloned();
        self.refresh_peak_pnl();
    }

    #[must_use]
    pub fn risk_stop_required(&self) -> bool {
        self.risk_stop_required_at(self.conservative_pnl_micros())
    }

    fn risk_stop_required_at(&self, pnl: i64) -> bool {
        pnl <= self.maximum_loss_micros.saturating_neg()
            || self.peak_conservative_pnl_micros.saturating_sub(pnl) >= self.maximum_drawdown_micros
    }

    #[must_use]
    pub fn conservative_pnl_micros(&self) -> i64 {
        let position = self.position();
        let mut ledger_cash_flow_micros = 0_i64;
        let mut ledger_fee_micros = 0_i64;
        for order in self.engine.ledger().iter() {
            let baseline_fill = self
                .fill_baseline_by_client
                .get(&order.intent.client_order_id)
                .copied()
                .unwrap_or(CountMicros::ZERO);
            let delta_fill = CountMicros::new(
                order
                    .filled_quantity
                    .raw()
                    .saturating_sub(baseline_fill.raw()),
            )
            .unwrap_or(CountMicros::ZERO);
            let notional = mark_value_micros(delta_fill, order.intent.limit_price);
            ledger_cash_flow_micros = match order.intent.verb {
                OrderVerb::Buy => ledger_cash_flow_micros.saturating_sub(notional),
                OrderVerb::Sell => ledger_cash_flow_micros.saturating_add(notional),
            };
            let baseline_fee = self
                .fee_baseline_by_client
                .get(&order.intent.client_order_id)
                .copied()
                .unwrap_or(0);
            ledger_fee_micros = ledger_fee_micros
                .saturating_add(order.fee_micros.saturating_sub(baseline_fee).max(0));
        }
        let marked_value = self.executable_quotes.as_ref().map_or(0, |quotes| {
            mark_value_micros(position.yes, quotes.yes_bid)
                .saturating_add(mark_value_micros(position.no, quotes.no_bid))
        });
        let conservative_open_and_fill_pnl = ledger_cash_flow_micros
            .saturating_add(marked_value)
            .saturating_sub(self.position_cost_micros.saturating_abs());
        self.realized_pnl_micros
            .saturating_add(conservative_open_and_fill_pnl.min(0))
            .saturating_sub(self.position_fee_cost_micros.saturating_abs())
            .saturating_sub(ledger_fee_micros)
    }

    fn refresh_peak_pnl(&mut self) {
        self.peak_conservative_pnl_micros = self
            .peak_conservative_pnl_micros
            .max(self.conservative_pnl_micros());
    }

    pub fn cancel_all(&mut self, at: TimestampNs) -> Result<(), LiveSinkError> {
        let client_ids = self
            .engine
            .ledger()
            .iter()
            .filter(|order| !order.lifecycle.is_terminal())
            .map(|order| order.intent.client_order_id.clone())
            .collect::<Vec<_>>();
        if !client_ids.is_empty() && !self.risk_reduction_enabled {
            return Err(LiveSinkError::Execution(ExecutionError::InvalidOrder(
                "cancel is not entitled before ARM".to_owned(),
            )));
        }
        let mut first_error = None;
        for client_order_id in client_ids {
            if let Err(error) = self.engine.cancel(&client_order_id, at)
                && first_error.is_none()
            {
                first_error = Some(LiveSinkError::Execution(error));
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    pub fn cancel_due_maker_quotes(&mut self, at: TimestampNs) -> Result<bool, LiveSinkError> {
        let due = self
            .engine
            .ledger()
            .iter()
            .filter(|order| {
                order.intent.post_only
                    && !order.lifecycle.is_terminal()
                    && at.raw()
                        >= order
                            .intent
                            .valid_until
                            .raw()
                            .saturating_sub(self.cancel_before_valid_until_ns)
            })
            .map(|order| order.intent.client_order_id.clone())
            .collect::<Vec<_>>();
        if !due.is_empty() && !self.risk_reduction_enabled {
            return Ok(false);
        }
        let had_due = !due.is_empty();
        self.cancel_client_ids(due, at)?;
        Ok(had_due)
    }

    #[must_use]
    pub fn holding_limit_reached(&self, at: TimestampNs) -> bool {
        self.inventory_since
            .is_some_and(|since| at.raw().saturating_sub(since.raw()) >= self.maximum_holding_ns)
    }

    fn cancel_client_ids(
        &mut self,
        client_ids: Vec<String>,
        at: TimestampNs,
    ) -> Result<(), LiveSinkError> {
        if !client_ids.is_empty() && !self.risk_reduction_enabled {
            return Ok(());
        }
        let mut first_error = None;
        for client_order_id in client_ids {
            if let Err(error) = self.engine.cancel(&client_order_id, at)
                && first_error.is_none()
            {
                first_error = Some(LiveSinkError::Execution(error));
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    pub fn reconcile_all(&mut self, at: TimestampNs) -> Result<(), LiveSinkError> {
        let was_flat = self.held_position_is_flat();
        self.engine.reconcile_all(at)?;
        self.apply_deferred_order_snapshots(at)?;
        self.observe_inventory_transition(was_flat, at);
        if self.engine.ledger().recovery_required() {
            return Err(LiveSinkError::ReconciliationIncomplete);
        }
        Ok(())
    }

    #[must_use]
    pub fn orders_reconciled(&self) -> bool {
        !self.engine.ledger().recovery_required()
    }

    #[must_use]
    pub fn operational_snapshot(&self) -> LiveOperationalSnapshot {
        let position = self.position();
        let pessimistic_capital_committed_micros = self
            .pessimistic_capital_committed()
            .unwrap_or(self.capital_allocation_micros);
        let conservative_pnl_micros = self.conservative_pnl_micros();
        let open_orders = self
            .engine
            .ledger()
            .iter()
            .filter(|order| !order.lifecycle.is_terminal())
            .map(|order| LiveOpenOrderSnapshot {
                client_order_id: order.intent.client_order_id.clone(),
                side: format!("{:?}", order.intent.side).to_ascii_uppercase(),
                action: format!("{:?}", order.intent.verb).to_ascii_uppercase(),
                quantity_micros: order.intent.quantity.raw(),
                limit_price_micros: order.intent.limit_price.raw(),
                state: format!("{:?}", order.lifecycle).to_ascii_uppercase(),
                last_transition_at_ns: order.last_transition_at.raw(),
            })
            .collect();
        LiveOperationalSnapshot {
            yes_count_micros: position.yes.raw(),
            no_count_micros: position.no.raw(),
            pending_yes_count_micros: position.pending_yes.raw(),
            pending_no_count_micros: position.pending_no.raw(),
            capital_allocation_micros: self.capital_allocation_micros,
            pessimistic_capital_committed_micros,
            remaining_capital_micros: self
                .capital_allocation_micros
                .saturating_sub(pessimistic_capital_committed_micros)
                .max(0),
            preferred_full_scale_funds_micros: self.preferred_full_scale_funds_micros,
            conservative_pnl_micros,
            risk_stop_required: self.risk_stop_required_at(conservative_pnl_micros),
            orders_reconciled: self.orders_reconciled(),
            open_orders,
            recent_fills: self.recent_fills.iter().rev().cloned().collect(),
        }
    }

    #[must_use]
    pub fn cancel_capacity_available(&mut self) -> bool {
        self.engine.cancel_capacity_available()
    }

    pub fn flatten_once(&mut self, at: TimestampNs) -> Result<(), LiveSinkError> {
        let was_flat = self.held_position_is_flat();
        let mut first_error = self.reconcile_all(at).err();
        if !self.risk_reduction_enabled {
            return first_error.map_or_else(
                || {
                    Err(LiveSinkError::Execution(ExecutionError::InvalidOrder(
                        "risk reduction is not entitled before ARM".to_owned(),
                    )))
                },
                Err,
            );
        }
        if let Err(error) = self.cancel_all(at)
            && first_error.is_none()
        {
            first_error = Some(error);
        }
        let position = self.position();
        for (side, held) in [(Side::Yes, position.yes), (Side::No, position.no)] {
            let mut remaining = held.raw();
            let price = match (side, self.executable_quotes.as_ref()) {
                (Side::Yes, Some(quotes)) => quotes.yes_bid,
                (Side::No, Some(quotes)) => quotes.no_bid,
                (_, None) if remaining == 0 => continue,
                (_, None) => {
                    first_error.get_or_insert(LiveSinkError::MissingExitQuote);
                    continue;
                }
            };
            let mut chunk = 0_u32;
            while remaining > 0 {
                let quantity = match CountMicros::new(remaining.min(self.maximum_order_size.raw()))
                {
                    Ok(quantity) => quantity,
                    Err(error) => {
                        first_error.get_or_insert(LiveSinkError::Domain(error));
                        break;
                    }
                };
                let client_order_id = deterministic_uuid(
                    &format!("emergency-flat-{}-{side:?}", at.raw()),
                    &chunk.to_string(),
                );
                let Some(valid_until_raw) = at.raw().checked_add(self.maximum_rest_ns) else {
                    first_error.get_or_insert(LiveSinkError::TimestampOverflow);
                    break;
                };
                let valid_until = match TimestampNs::new(valid_until_raw) {
                    Ok(valid_until) => valid_until,
                    Err(error) => {
                        first_error.get_or_insert(LiveSinkError::Domain(error));
                        break;
                    }
                };
                let intent = OrderIntent {
                    client_order_id,
                    ticker: self.rules.ticker.clone(),
                    side,
                    verb: OrderVerb::Sell,
                    quantity,
                    limit_price: price,
                    time_in_force: TimeInForce::ImmediateOrCancel,
                    post_only: false,
                    reduce_only: true,
                    cancel_on_pause: true,
                    created_at: at,
                    thesis_id: "emergency-risk-reduction".to_owned(),
                    information_impulse_ids: vec!["operator-or-risk-stop".to_owned()],
                    valid_until,
                };
                if let Err(error) = self.engine.submit(intent, &self.rules) {
                    first_error.get_or_insert(LiveSinkError::Execution(error));
                    break;
                }
                remaining = remaining.saturating_sub(quantity.raw());
                chunk = chunk.saturating_add(1);
            }
        }
        self.observe_inventory_transition(was_flat, at);
        first_error.map_or(Ok(()), Err)
    }

    #[must_use]
    pub fn is_flat(&self) -> bool {
        let position = self.position();
        position.yes.is_zero()
            && position.no.is_zero()
            && position.pending_yes.is_zero()
            && position.pending_no.is_zero()
    }

    pub fn apply_fill(
        &mut self,
        fill: &KalshiPrivateFill,
        observed_at: TimestampNs,
    ) -> Result<bool, LiveSinkError> {
        let was_flat = self.held_position_is_flat();
        let held_before_snapshot = self.position();
        let held_before = held_before_snapshot
            .yes
            .raw()
            .saturating_sub(held_before_snapshot.no.raw());
        let (client_order_id, maker, intent_side, intent_verb, filled_before, fee_before) = self
            .engine
            .ledger()
            .get_by_exchange_order_id(&fill.exchange_order_id)
            .map(|order| {
                (
                    order.intent.client_order_id.clone(),
                    order.intent.post_only,
                    order.intent.side,
                    order.intent.verb,
                    order.filled_quantity,
                    order.fee_micros,
                )
            })
            .ok_or_else(|| LiveSinkError::UnknownExchangeOrder(fill.exchange_order_id.clone()))?;
        let matching_engine_at = TimestampNs::new(
            fill.matching_engine_ts_ms
                .checked_mul(1_000_000)
                .ok_or(LiveSinkError::TimestampOverflow)?,
        )?;
        let maximum_fee_micros =
            self.fee_schedule
                .fee_for_fill(fill.quantity, fill.price, maker, matching_engine_at)?;
        if fill.fee_reported && (fill.fee_micros < 0 || fill.fee_micros > maximum_fee_micros) {
            return Err(LiveSinkError::FillFeeMismatch {
                actual_micros: fill.fee_micros,
                maximum_micros: maximum_fee_micros,
            });
        }
        let event = OrderEvent {
            event_id: format!("private-fill:{}", fill.trade_id),
            client_order_id: client_order_id.clone(),
            observed_at,
            kind: OrderEventKind::Fill {
                fill_id: fill.trade_id.clone(),
                quantity: fill.quantity,
                fee_micros: fill.fee_micros,
                matched_at: Some(matching_engine_at),
            },
        };
        let changed = self.engine.apply_private_event(&event)?;
        if changed {
            self.recent_fills.push_back(LiveFillSnapshot {
                trade_id: fill.trade_id.clone(),
                client_order_id: client_order_id.clone(),
                side: format!("{intent_side:?}").to_ascii_uppercase(),
                action: format!("{intent_verb:?}").to_ascii_uppercase(),
                quantity_micros: fill.quantity.raw(),
                price_micros: intent_price_from_yes_book(intent_side, fill.price)?.raw(),
                fee_micros: fill.fee_reported.then_some(fill.fee_micros),
                matched_at_ns: matching_engine_at.raw(),
            });
            while self.recent_fills.len() > 64 {
                self.recent_fills.pop_front();
            }
        }
        let snapshot_changed = self.apply_deferred_order_snapshot(&client_order_id, observed_at)?;
        if changed && let Some(post_position_micros) = fill.post_position_micros {
            let signed_fill_delta = match (intent_side, intent_verb) {
                (Side::Yes, OrderVerb::Buy) | (Side::No, OrderVerb::Sell) => fill.quantity.raw(),
                (Side::Yes, OrderVerb::Sell) | (Side::No, OrderVerb::Buy) => {
                    fill.quantity.raw().saturating_neg()
                }
            };
            let post_position_is_successor =
                held_before.saturating_add(signed_fill_delta) == post_position_micros;
            let post_position_is_already_reflected = held_before == post_position_micros;
            let older_than_applied_fill = self
                .latest_fill_post_position_at
                .is_some_and(|latest| matching_engine_at < latest);

            // `last_market_position_at` is a local receive timestamp while
            // `matching_engine_at` is an exchange timestamp; comparing them
            // can discard a fill that matched after an in-flight position
            // frame. A fill post-position advances inventory only when its
            // signed quantity is the exact successor of current inventory.
            // Equality means a later position frame already reflected it.
            let authoritative_position = if !older_than_applied_fill
                && post_position_is_successor
                && !post_position_is_already_reflected
            {
                post_position_micros
            } else {
                held_before
            };
            let (yes, no) = split_signed_position(authoritative_position)?;
            self.base_yes = yes;
            self.base_no = no;
            for order in self.engine.ledger().iter() {
                self.position_fill_baseline_by_client
                    .insert(order.intent.client_order_id.clone(), order.filled_quantity);
            }
            self.latest_fill_post_position_at = Some(
                self.latest_fill_post_position_at
                    .map_or(matching_engine_at, |latest| latest.max(matching_engine_at)),
            );

            // A position snapshot that already equals this fill's post-trade
            // position also already includes its cash and fee effects. Advance
            // only the accounting baseline for this newly received fill.
            if self.last_market_position_at.is_some() && held_before == post_position_micros {
                let order = self.engine.ledger().get(&client_order_id).ok_or_else(|| {
                    LiveSinkError::UnknownExchangeOrder(fill.exchange_order_id.clone())
                })?;
                if order.filled_quantity > filled_before || order.fee_micros > fee_before {
                    self.fill_baseline_by_client
                        .insert(client_order_id.clone(), order.filled_quantity);
                    self.fee_baseline_by_client
                        .insert(client_order_id.clone(), order.fee_micros);
                }
            }
        }
        if changed || snapshot_changed {
            self.observe_inventory_transition(was_flat, observed_at);
            self.refresh_peak_pnl();
        }
        Ok(changed || snapshot_changed)
    }

    pub fn apply_user_order(
        &mut self,
        order: &KalshiUserOrder,
        observed_at: TimestampNs,
    ) -> Result<bool, LiveSinkError> {
        let was_flat = self.held_position_is_flat();
        let (known_filled, intent_side, intent_verb, has_mutation_floor) = self
            .engine
            .ledger()
            .get(&order.client_order_id)
            .map(|current| {
                (
                    current.filled_quantity,
                    current.intent.side,
                    current.intent.verb,
                    current.authoritative_floor.is_some(),
                )
            })
            .ok_or_else(|| LiveSinkError::UnknownExchangeOrder(order.exchange_order_id.clone()))?;
        if order.leg_side.is_some_and(|side| side != intent_side) {
            return Err(LiveSinkError::Execution(ExecutionError::InvalidOrder(
                "private user_order leg side disagrees with the owned order intent".to_owned(),
            )));
        }
        let expected_direction = match (intent_side, intent_verb) {
            (Side::Yes, OrderVerb::Buy) | (Side::No, OrderVerb::Sell) => Side::Yes,
            (Side::No, OrderVerb::Buy) | (Side::Yes, OrderVerb::Sell) => Side::No,
        };
        if order
            .canonical_direction
            .is_some_and(|direction| direction != expected_direction)
        {
            return Err(LiveSinkError::Execution(ExecutionError::InvalidOrder(
                "private user_order canonical direction disagrees with the owned order intent"
                    .to_owned(),
            )));
        }
        // A receive-time fallback is not exchange authority. While a write
        // watermark is active, an order frame without `updated_ts_ms` cannot
        // clear the watermark or undo the acknowledged mutation.
        if order.updated_ts_ms.is_none() && has_mutation_floor {
            return Ok(false);
        }
        let authoritative_at = user_order_authority_at(order, observed_at)?;
        if order.filled > known_filled {
            let replace = self
                .deferred_order_snapshots
                .get(&order.client_order_id)
                .is_none_or(|(_, previous_at)| authoritative_at >= *previous_at);
            if replace {
                self.deferred_order_snapshots.insert(
                    order.client_order_id.clone(),
                    (order.clone(), authoritative_at),
                );
            }
            return Ok(false);
        }
        if let Some((_, deferred_at)) = self.deferred_order_snapshots.get(&order.client_order_id) {
            if *deferred_at > authoritative_at {
                // A newer snapshot is waiting for its fill(s). Applying this
                // older frame in the meantime can revive or terminate the
                // order and make the planner issue a duplicate residual.
                return Ok(false);
            }
            self.deferred_order_snapshots.remove(&order.client_order_id);
        }
        let status = parse_status(&order.status, order.filled, order.remaining)?;
        let event = OrderEvent {
            event_id: format!(
                "private-order:{}:{}:{}:{}:{}",
                order.exchange_order_id,
                order.status,
                order.filled.raw(),
                order.remaining.raw(),
                authoritative_at.raw()
            ),
            client_order_id: order.client_order_id.clone(),
            observed_at: authoritative_at,
            kind: OrderEventKind::Reconciled {
                exchange_order_id: Some(order.exchange_order_id.clone()),
                status,
                filled: order.filled,
                remaining: order.remaining,
                total_quantity: Some(order.initial),
                limit_price: Some(intent_price_from_yes_book(intent_side, order.price)?),
            },
        };
        let changed = self.engine.apply_private_event(&event)?;
        if changed {
            self.observe_inventory_transition(was_flat, observed_at);
        }
        Ok(changed)
    }

    fn apply_deferred_order_snapshot(
        &mut self,
        client_order_id: &str,
        _at: TimestampNs,
    ) -> Result<bool, LiveSinkError> {
        let Some((snapshot, originally_observed_at)) =
            self.deferred_order_snapshots.get(client_order_id).cloned()
        else {
            return Ok(false);
        };
        let known_filled = self
            .engine
            .ledger()
            .get(client_order_id)
            .ok_or_else(|| LiveSinkError::UnknownExchangeOrder(snapshot.exchange_order_id.clone()))?
            .filled_quantity;
        if known_filled < snapshot.filled {
            return Ok(false);
        }
        self.deferred_order_snapshots.remove(client_order_id);
        let status = parse_status(&snapshot.status, snapshot.filled, snapshot.remaining)?;
        let intent_side = self
            .engine
            .ledger()
            .get(client_order_id)
            .ok_or_else(|| LiveSinkError::UnknownExchangeOrder(snapshot.exchange_order_id.clone()))?
            .intent
            .side;
        let event = OrderEvent {
            event_id: format!(
                "private-order:{}:{}:{}:{}:{}",
                snapshot.exchange_order_id,
                snapshot.status,
                snapshot.filled.raw(),
                snapshot.remaining.raw(),
                originally_observed_at.raw()
            ),
            client_order_id: snapshot.client_order_id,
            observed_at: originally_observed_at,
            kind: OrderEventKind::Reconciled {
                exchange_order_id: Some(snapshot.exchange_order_id),
                status,
                filled: snapshot.filled,
                remaining: snapshot.remaining,
                total_quantity: Some(snapshot.initial),
                limit_price: Some(intent_price_from_yes_book(intent_side, snapshot.price)?),
            },
        };
        self.engine.apply_private_event(&event).map_err(Into::into)
    }

    fn apply_deferred_order_snapshots(&mut self, at: TimestampNs) -> Result<(), LiveSinkError> {
        let client_order_ids = self
            .deferred_order_snapshots
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        for client_order_id in client_order_ids {
            self.apply_deferred_order_snapshot(&client_order_id, at)?;
        }
        Ok(())
    }

    fn submit_selected(&mut self, decision: &DecisionRecord) -> Result<(), LiveSinkError> {
        let action = decision.selected.action;
        match action {
            ActionKind::NoAction | ActionKind::Hold => Ok(()),
            ActionKind::BuyYesTaker
            | ActionKind::BuyNoTaker
            | ActionKind::PostYesMaker
            | ActionKind::PostNoMaker
            | ActionKind::ReduceYes
            | ActionKind::ReduceNo
            | ActionKind::ExitYes
            | ActionKind::ExitNo => {
                let (side, verb, maker, reduce_only) = action_leg(action)?;
                self.submit_leg(decision, "primary", side, verb, maker, reduce_only, None)?;
                Ok(())
            }
            ActionKind::FlipYesToNo | ActionKind::FlipNoToYes => {
                let (exit_side, entry_side) = match action {
                    ActionKind::FlipYesToNo => (Side::Yes, Side::No),
                    ActionKind::FlipNoToYes => (Side::No, Side::Yes),
                    _ => unreachable!(),
                };
                let exit_id = self.submit_leg(
                    decision,
                    "flip-exit",
                    exit_side,
                    OrderVerb::Sell,
                    false,
                    true,
                    decision
                        .selected
                        .limit_price
                        .map(dms_domain::PriceMicros::complement)
                        .transpose()?,
                )?;
                let exit_filled = self
                    .engine
                    .ledger()
                    .get(&exit_id)
                    .is_some_and(|order| order.lifecycle == OrderLifecycle::Filled);
                if exit_filled {
                    self.submit_leg(
                        decision,
                        "flip-entry",
                        entry_side,
                        OrderVerb::Buy,
                        false,
                        false,
                        None,
                    )?;
                }
                Ok(())
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn submit_leg(
        &mut self,
        decision: &DecisionRecord,
        leg: &str,
        side: Side,
        verb: OrderVerb,
        maker: bool,
        reduce_only: bool,
        price_override: Option<dms_domain::PriceMicros>,
    ) -> Result<String, LiveSinkError> {
        let price = price_override
            .or(decision.selected.limit_price)
            .ok_or(LiveSinkError::IncompleteAction)?;
        let mut quantity = CountMicros::new(
            decision
                .selected
                .quantity
                .raw()
                .min(self.maximum_order_size.raw()),
        )?;
        if quantity.is_zero() {
            return Err(LiveSinkError::IncompleteAction);
        }
        if verb == OrderVerb::Buy && !reduce_only {
            quantity = self.bound_new_risk_quantity(quantity, price, maker, decision.decided_at)?;
            self.ensure_new_risk_capacity(side, quantity)?;
        }
        let maximum_rest_deadline = TimestampNs::new(
            decision
                .decided_at
                .raw()
                .checked_add(self.maximum_rest_ns)
                .ok_or(LiveSinkError::TimestampOverflow)?,
        )?;
        let valid_until = decision
            .evidence
            .iter()
            .filter(|signal| {
                decision
                    .selected
                    .impulse_ids
                    .contains(&signal.information_impulse_id)
            })
            .map(|signal| signal.valid_until)
            .min()
            .map_or(maximum_rest_deadline, |deadline| {
                deadline.min(maximum_rest_deadline)
            });
        let client_order_id = deterministic_uuid(&decision.decision_id, leg);
        let intent = OrderIntent {
            client_order_id: client_order_id.clone(),
            ticker: self.rules.ticker.clone(),
            side,
            verb,
            quantity,
            limit_price: price,
            time_in_force: if maker {
                TimeInForce::GoodTillCancelled
            } else {
                TimeInForce::ImmediateOrCancel
            },
            post_only: maker,
            reduce_only,
            cancel_on_pause: true,
            created_at: decision.decided_at,
            thesis_id: decision.decision_id.clone(),
            information_impulse_ids: decision.selected.impulse_ids.clone(),
            valid_until,
        };
        let was_flat = self.held_position_is_flat();
        if verb == OrderVerb::Buy && !reduce_only {
            self.enforce_order_funds_at_final_sink(&intent)?;
        }
        self.engine.submit(intent, &self.rules)?;
        self.observe_inventory_transition(was_flat, decision.decided_at);
        Ok(client_order_id)
    }

    fn bound_new_risk_quantity(
        &self,
        upper_bound: CountMicros,
        price: dms_domain::PriceMicros,
        maker: bool,
        at: TimestampNs,
    ) -> Result<CountMicros, LiveSinkError> {
        let committed_micros = self.pessimistic_capital_committed()?;
        let remaining_capital_micros = self
            .capital_allocation_micros
            .saturating_sub(committed_micros)
            .max(0);
        // The operator field is Q_op, a reference cash scale used upstream to
        // form the strategic target. It is deliberately not a sink rejection
        // ceiling. The final sink applies only actual available allocation and
        // exchange rules.
        let maximum_funds_micros = remaining_capital_micros;
        let minimum_quantity = self.minimum_grid_aligned_order_quantity()?;
        let minimum_required_micros = self.fee_schedule.maximum_fee_inclusive_order_cost(
            minimum_quantity,
            price,
            maker,
            at,
            self.rules.quantity_increment,
        )?;
        if remaining_capital_micros < minimum_required_micros {
            return Err(LiveSinkError::CapitalAllocationNoQuantity {
                capital_allocation_micros: self.capital_allocation_micros,
                committed_micros,
                minimum_required_micros,
            });
        }
        let quantity = self.fee_schedule.largest_quantity_within_funds(
            maximum_funds_micros,
            upper_bound,
            self.order_quantity_increment,
            self.rules.quantity_increment,
            price,
            maker,
            at,
        )?;
        if quantity >= minimum_quantity {
            return Ok(quantity);
        }
        Err(LiveSinkError::CapitalAllocationNoQuantity {
            capital_allocation_micros: self.capital_allocation_micros,
            committed_micros,
            minimum_required_micros,
        })
    }

    fn enforce_order_funds_at_final_sink(&self, intent: &OrderIntent) -> Result<(), LiveSinkError> {
        let required_micros = self.fee_schedule.maximum_fee_inclusive_order_cost(
            intent.quantity,
            intent.limit_price,
            intent.post_only,
            intent.created_at,
            self.rules.quantity_increment,
        )?;
        let committed_with_order_micros = self
            .pessimistic_capital_committed()?
            .saturating_add(required_micros);
        if committed_with_order_micros > self.capital_allocation_micros {
            return Err(LiveSinkError::CapitalAllocationExceeded {
                capital_allocation_micros: self.capital_allocation_micros,
                committed_with_order_micros,
            });
        }
        Ok(())
    }

    fn minimum_grid_aligned_order_quantity(&self) -> Result<CountMicros, LiveSinkError> {
        let minimum = self
            .minimum_order_size
            .raw()
            .max(self.rules.minimum_quantity.raw());
        let increment = self.order_quantity_increment.raw();
        let units = minimum
            .checked_add(increment.saturating_sub(1))
            .ok_or(ExecutionError::ArithmeticOverflow)?
            / increment;
        CountMicros::new(
            units
                .checked_mul(increment)
                .ok_or(ExecutionError::ArithmeticOverflow)?,
        )
        .map_err(LiveSinkError::from)
    }

    fn pessimistic_capital_committed(&self) -> Result<i64, LiveSinkError> {
        let mut committed = self
            .position_cost_micros
            .saturating_abs()
            .saturating_add(self.position_fee_cost_micros.saturating_abs());
        for order in self.engine.ledger().iter() {
            let baseline_fill = self
                .fill_baseline_by_client
                .get(&order.intent.client_order_id)
                .copied()
                .unwrap_or(CountMicros::ZERO);
            let delta_fill = CountMicros::new(
                order
                    .filled_quantity
                    .raw()
                    .saturating_sub(baseline_fill.raw()),
            )?;
            let pending = order.pessimistic_pending_exposure();
            match order.intent.verb {
                OrderVerb::Buy if !order.intent.reduce_only => {
                    for quantity in [delta_fill, pending] {
                        if !quantity.is_zero() {
                            committed = committed.saturating_add(
                                self.fee_schedule.maximum_fee_inclusive_order_cost(
                                    quantity,
                                    order.intent.limit_price,
                                    order.intent.post_only,
                                    order.intent.created_at,
                                    self.rules.quantity_increment,
                                )?,
                            );
                        }
                    }
                }
                OrderVerb::Sell => {
                    committed = committed
                        .saturating_sub(mark_value_micros(delta_fill, order.intent.limit_price))
                        .max(0);
                    let baseline_fee = self
                        .fee_baseline_by_client
                        .get(&order.intent.client_order_id)
                        .copied()
                        .unwrap_or(0);
                    committed = committed
                        .saturating_add(order.fee_micros.saturating_sub(baseline_fee).max(0));
                }
                OrderVerb::Buy => {}
            }
        }
        Ok(committed.max(0))
    }

    fn position(&self) -> PositionSnapshot {
        let mut yes = self.base_yes.raw();
        let mut no = self.base_no.raw();
        let mut pending_yes = 0_i64;
        let mut pending_no = 0_i64;
        let mut pending_yes_reduction = 0_i64;
        let mut pending_no_reduction = 0_i64;
        for order in self.engine.ledger().iter() {
            let baseline = self
                .position_fill_baseline_by_client
                .get(&order.intent.client_order_id)
                .copied()
                .unwrap_or(CountMicros::ZERO);
            let delta = order.filled_quantity.raw().saturating_sub(baseline.raw());
            let position = match order.intent.side {
                Side::Yes => &mut yes,
                Side::No => &mut no,
            };
            match order.intent.verb {
                OrderVerb::Buy => *position = position.saturating_add(delta),
                OrderVerb::Sell => *position = position.saturating_sub(delta).max(0),
            }
            if !order.intent.reduce_only && order.intent.verb == OrderVerb::Buy {
                let pending = order.pessimistic_pending_exposure().raw();
                match order.intent.side {
                    Side::Yes => pending_yes = pending_yes.saturating_add(pending),
                    Side::No => pending_no = pending_no.saturating_add(pending),
                }
            } else if order.intent.verb == OrderVerb::Sell {
                let pending = order.pessimistic_pending_exposure().raw();
                match order.intent.side {
                    Side::Yes => {
                        pending_yes_reduction = pending_yes_reduction.saturating_add(pending);
                    }
                    Side::No => {
                        pending_no_reduction = pending_no_reduction.saturating_add(pending);
                    }
                }
            }
        }
        PositionSnapshot {
            yes: CountMicros::new(yes.max(0)).unwrap_or(CountMicros::ZERO),
            no: CountMicros::new(no.max(0)).unwrap_or(CountMicros::ZERO),
            pending_yes: CountMicros::new(pending_yes).unwrap_or(CountMicros::ZERO),
            pending_no: CountMicros::new(pending_no).unwrap_or(CountMicros::ZERO),
            pending_yes_reduction: CountMicros::new(pending_yes_reduction)
                .unwrap_or(CountMicros::ZERO),
            pending_no_reduction: CountMicros::new(pending_no_reduction)
                .unwrap_or(CountMicros::ZERO),
            maximum_yes: self.maximum_yes,
            maximum_no: self.maximum_no,
            maximum_aggregate: self.maximum_aggregate,
            remaining_capital_micros: self.pessimistic_capital_committed().map_or(0, |committed| {
                self.capital_allocation_micros
                    .saturating_sub(committed)
                    .max(0)
            }),
        }
    }

    fn ensure_new_risk_capacity(
        &self,
        side: Side,
        quantity: CountMicros,
    ) -> Result<(), LiveSinkError> {
        let position = self.position();
        let side_remaining = position.remaining_side_capacity(side);
        if quantity > side_remaining {
            return Err(LiveSinkError::SidePositionLimit {
                side,
                requested: quantity.raw(),
                remaining: side_remaining.raw(),
            });
        }
        let aggregate_remaining = position.remaining_capacity();
        if quantity > aggregate_remaining {
            return Err(LiveSinkError::AggregatePositionLimit {
                requested: quantity.raw(),
                remaining: aggregate_remaining.raw(),
            });
        }
        Ok(())
    }

    fn held_position_is_flat(&self) -> bool {
        let position = self.position();
        position.yes.is_zero() && position.no.is_zero()
    }

    fn observe_inventory_transition(&mut self, was_flat: bool, at: TimestampNs) {
        let is_flat = self.held_position_is_flat();
        if is_flat {
            self.inventory_since = None;
        } else if was_flat {
            self.inventory_since = Some(at);
        }
    }
}

impl<C, R, W> LiveDecisionSink<LiveKalshiGateway<C>, R, W>
where
    C: MillisClock,
    R: CriticalRecorder,
    W: FinalWriteGuard,
{
    pub fn reconcile_exchange_truth_from_rest(
        &mut self,
        market_ticker: &str,
        at: TimestampNs,
    ) -> Result<(), LiveSinkError> {
        self.reconcile_all(at)?;
        let fills = self.engine.gateway().current_fills(market_ticker)?;
        for fill in fills {
            if self
                .engine
                .ledger()
                .get_by_exchange_order_id(&fill.exchange_order_id)
                .is_none()
            {
                continue;
            }
            self.apply_fill(
                &KalshiPrivateFill {
                    trade_id: fill.trade_id,
                    exchange_order_id: fill.exchange_order_id,
                    market_ticker: fill.market_ticker,
                    side: fill.side,
                    action: fill.action,
                    price: fill.yes_price,
                    quantity: fill.quantity,
                    fee_micros: fill.fee_micros,
                    fee_reported: fill.fee_reported,
                    matching_engine_ts_ms: fill.matched_at_ms,
                    post_position_micros: None,
                    subaccount: fill.subaccount,
                },
                at,
            )?;
        }
        self.reconcile_position_from_rest(market_ticker, at)
    }

    pub fn reconcile_position_from_rest(
        &mut self,
        market_ticker: &str,
        at: TimestampNs,
    ) -> Result<(), LiveSinkError> {
        let was_flat = self.held_position_is_flat();
        let position = self.engine.gateway().current_position(market_ticker)?;
        let (yes, no) = split_signed_position(position.signed_position_micros)?;
        self.base_yes = yes;
        self.base_no = no;
        for order in self.engine.ledger().iter() {
            self.position_fill_baseline_by_client
                .insert(order.intent.client_order_id.clone(), order.filled_quantity);
            self.fill_baseline_by_client
                .insert(order.intent.client_order_id.clone(), order.filled_quantity);
            self.fee_baseline_by_client
                .insert(order.intent.client_order_id.clone(), order.fee_micros);
        }
        self.realized_pnl_micros = position
            .realized_pnl_micros
            .saturating_sub(self.realized_pnl_baseline_micros);
        self.position_cost_micros = position.position_cost_micros;
        self.position_fee_cost_micros = position.fees_paid_micros;
        self.last_market_position_at = Some(at);
        self.observe_inventory_transition(was_flat, at);
        self.refresh_peak_pnl();
        Ok(())
    }
}

impl<G, R, W> DecisionSink for LiveDecisionSink<G, R, W>
where
    G: OrderGateway,
    R: CriticalRecorder,
    W: FinalWriteGuard,
{
    type Error = LiveSinkError;

    fn accept(&mut self, decision: &DecisionRecord) -> Result<(), Self::Error> {
        if let Some(target) = decision.strategic_target.as_ref() {
            // A target sign change owns cancellation semantics. Do not leave a
            // maker or stale close leg working merely because the optional
            // quote-refresh setting is disabled.
            let opposed = self
                .engine
                .ledger()
                .iter()
                .filter(|order| {
                    if order.lifecycle.is_terminal() {
                        return false;
                    }
                    matches!(
                        (target.side, order.intent.side, order.intent.verb),
                        (Side::Yes, Side::No, OrderVerb::Buy)
                            | (Side::Yes, Side::Yes, OrderVerb::Sell)
                            | (Side::No, Side::Yes, OrderVerb::Buy)
                            | (Side::No, Side::No, OrderVerb::Sell)
                    )
                })
                .map(|order| order.intent.client_order_id.clone())
                .collect::<Vec<_>>();
            self.cancel_client_ids(opposed, decision.decided_at)?;
        }
        if self.cancel_on_impulse_change {
            let current_impulses = &decision.selected.impulse_ids;
            let stale_makers = self
                .engine
                .ledger()
                .iter()
                .filter(|order| {
                    order.intent.post_only
                        && !order.lifecycle.is_terminal()
                        && &order.intent.information_impulse_ids != current_impulses
                })
                .map(|order| order.intent.client_order_id.clone())
                .collect::<Vec<_>>();
            self.cancel_client_ids(stale_makers, decision.decided_at)?;
        }
        if self.writes_enabled
            || (self.risk_reduction_enabled && is_risk_reduction(decision.selected.action))
        {
            self.submit_selected(decision)?;
        }
        Ok(())
    }

    fn authoritative_position(&self) -> Option<PositionSnapshot> {
        Some(self.position())
    }
}

fn is_risk_reduction(action: ActionKind) -> bool {
    matches!(
        action,
        ActionKind::ReduceYes | ActionKind::ReduceNo | ActionKind::ExitYes | ActionKind::ExitNo
    )
}

fn action_leg(action: ActionKind) -> Result<(Side, OrderVerb, bool, bool), LiveSinkError> {
    match action {
        ActionKind::BuyYesTaker => Ok((Side::Yes, OrderVerb::Buy, false, false)),
        ActionKind::BuyNoTaker => Ok((Side::No, OrderVerb::Buy, false, false)),
        ActionKind::PostYesMaker => Ok((Side::Yes, OrderVerb::Buy, true, false)),
        ActionKind::PostNoMaker => Ok((Side::No, OrderVerb::Buy, true, false)),
        ActionKind::ReduceYes | ActionKind::ExitYes => {
            Ok((Side::Yes, OrderVerb::Sell, false, true))
        }
        ActionKind::ReduceNo | ActionKind::ExitNo => Ok((Side::No, OrderVerb::Sell, false, true)),
        _ => Err(LiveSinkError::IncompleteAction),
    }
}

fn parse_status(
    status: &str,
    filled: CountMicros,
    remaining: CountMicros,
) -> Result<ReconciledStatus, LiveSinkError> {
    match status {
        "resting" | "open" | "pending" if !remaining.is_zero() => Ok(ReconciledStatus::Open),
        "executed" | "filled" => Ok(ReconciledStatus::Filled),
        "canceled" | "cancelled" => Ok(ReconciledStatus::Cancelled),
        "expired" => Ok(ReconciledStatus::Expired),
        "rejected" => Ok(ReconciledStatus::Rejected),
        _ if remaining.is_zero() && !filled.is_zero() => Ok(ReconciledStatus::Filled),
        _ => Err(LiveSinkError::Execution(ExecutionError::InvalidOrder(
            format!("unknown private order status {status}"),
        ))),
    }
}

fn user_order_authority_at(
    order: &KalshiUserOrder,
    fallback: TimestampNs,
) -> Result<TimestampNs, LiveSinkError> {
    let Some(updated_ts_ms) = order.updated_ts_ms else {
        return Ok(fallback);
    };
    let nanos = updated_ts_ms
        .checked_mul(1_000_000)
        .ok_or(LiveSinkError::TimestampOverflow)?;
    TimestampNs::new(nanos).map_err(Into::into)
}

fn intent_price_from_yes_book(
    side: Side,
    yes_book_price: dms_domain::PriceMicros,
) -> Result<dms_domain::PriceMicros, LiveSinkError> {
    match side {
        Side::Yes => Ok(yes_book_price),
        Side::No => yes_book_price.complement().map_err(Into::into),
    }
}

fn split_signed_position(position: i64) -> Result<(CountMicros, CountMicros), LiveSinkError> {
    if position >= 0 {
        Ok((CountMicros::new(position)?, CountMicros::ZERO))
    } else {
        Ok((
            CountMicros::ZERO,
            CountMicros::new(position.saturating_neg())?,
        ))
    }
}

fn mark_value_micros(quantity: CountMicros, price: dms_domain::PriceMicros) -> i64 {
    let value = i128::from(quantity.raw()) * i128::from(price.raw()) / 1_000_000;
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn deterministic_uuid(decision_id: &str, leg: &str) -> String {
    let mut bytes: [u8; 16] = Sha256::digest(format!("{decision_id}\n{leg}")).as_slice()[..16]
        .try_into()
        .expect("SHA-256 always contains sixteen bytes");
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    )
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use dms_core::execution::{
        AmendRequest, ClientOrderLookup, DurableOrder, GatewayAmendOutcome, GatewayCancelOutcome,
        GatewayCreateOutcome, GatewayDecreaseOutcome, GatewayError, GatewayImmediateFill,
        PriceRange, ReconciledOrder, WriteBudget,
    };
    use dms_core::recorder::{JournalEnvelope, JournalPayload, RecorderError};
    use dms_domain::{ActionProposal, EngineMode, PriceMicros};

    use super::*;

    #[derive(Default)]
    struct GatewayState {
        intents: Vec<OrderIntent>,
        cancel_calls: usize,
        cancel_succeeds: bool,
    }

    struct FixtureGateway {
        state: Arc<Mutex<GatewayState>>,
        fill_immediately: bool,
    }

    impl OrderGateway for FixtureGateway {
        fn create(&mut self, intent: &OrderIntent) -> Result<GatewayCreateOutcome, GatewayError> {
            self.state.lock().unwrap().intents.push(intent.clone());
            let immediate_fill = self.fill_immediately.then(|| GatewayImmediateFill {
                fill_id: format!("fill-{}", intent.client_order_id),
                quantity: intent.quantity,
                fee_micros: 0,
            });
            Ok(GatewayCreateOutcome::Accepted {
                exchange_order_id: format!("exchange-{}", intent.client_order_id),
                remaining: if self.fill_immediately {
                    CountMicros::ZERO
                } else {
                    intent.quantity
                },
                cumulative_fill: None,
                immediate_fill,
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
            Err(GatewayError::Schema("not used by fixture".to_owned()))
        }

        fn amend(
            &mut self,
            _order: &DurableOrder,
            _request: &AmendRequest,
        ) -> Result<GatewayAmendOutcome, GatewayError> {
            Err(GatewayError::Schema("not used by fixture".to_owned()))
        }

        fn decrease(
            &mut self,
            _exchange_order_id: &str,
            _reduce_to: CountMicros,
        ) -> Result<GatewayDecreaseOutcome, GatewayError> {
            Err(GatewayError::Schema("not used by fixture".to_owned()))
        }

        fn cancel(
            &mut self,
            _exchange_order_id: &str,
        ) -> Result<GatewayCancelOutcome, GatewayError> {
            let mut state = self.state.lock().unwrap();
            state.cancel_calls += 1;
            if state.cancel_succeeds {
                Ok(GatewayCancelOutcome {
                    mutation_at: TimestampNs::new(2_000_000_000).unwrap(),
                    authoritative: None,
                })
            } else {
                Err(GatewayError::Schema("not used by fixture".to_owned()))
            }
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
                previous_hash: "fixture".to_owned(),
                payload_hash: "fixture".to_owned(),
                payload,
            };
            self.sequence = self.sequence.saturating_add(1);
            Ok(envelope)
        }
    }

    struct AllowWrites;

    impl FinalWriteGuard for AllowWrites {
        fn check_immediately_before_write(&self) -> Result<(), ExecutionError> {
            Ok(())
        }
    }

    fn sink(
        state: Arc<Mutex<GatewayState>>,
        fill_immediately: bool,
    ) -> LiveDecisionSink<FixtureGateway, MemoryRecorder, AllowWrites> {
        LiveDecisionSink::new(
            FixtureGateway {
                state,
                fill_immediately,
            },
            MemoryRecorder::default(),
            AllowWrites,
            WriteBudget::new(20, 4).unwrap(),
            EndpointCosts {
                create: 1,
                amend: 1,
                decrease: 1,
                cancel: 1,
            },
            MarketRules {
                ticker: "BTC-MARKET".to_owned(),
                market_close_ns: 10_000_000_000,
                minimum_quantity: CountMicros::new(1_000_000).unwrap(),
                quantity_increment: CountMicros::new(250_000).unwrap(),
                price_ranges: vec![PriceRange {
                    minimum: PriceMicros::new(10_000).unwrap(),
                    maximum: PriceMicros::new(990_000).unwrap(),
                    tick_micros: 10_000,
                }],
                rules_manifest_id: "fixture-rules".to_owned(),
            },
            FeeSchedule {
                schedule_id: "fixture-fees".to_owned(),
                effective_at: TimestampNs::new(1).unwrap(),
                expires_at: None,
                maker_rate_ppm: 0,
                taker_rate_ppm: 70_000,
                rounding_increment_micros: 100,
                maximum_rounding_reserve_micros: 9_900,
            },
            CountMicros::new(5_000_000).unwrap(),
            CountMicros::new(2_000_000).unwrap(),
            CountMicros::new(2_000_000).unwrap(),
            CountMicros::new(1_000_000).unwrap(),
            CountMicros::new(2_000_000).unwrap(),
            CountMicros::new(250_000).unwrap(),
            5_000_000,
            5_000_000,
            1_000_000_000,
            10_000,
            100,
            true,
            TimestampNs::new(1).unwrap(),
            100_000,
            100_000,
            1_000_000,
            500_000,
            0,
            0,
        )
        .unwrap()
    }

    fn decision(action: ActionKind, price: i64) -> DecisionRecord {
        let selected = ActionProposal {
            action,
            side: None,
            quantity: CountMicros::new(1_000_000).unwrap(),
            limit_price: Some(PriceMicros::new(price).unwrap()),
            expected_net_value_micros: 10_000,
            expected_shortfall_micros: 1_000,
            impulse_ids: vec!["impulse-1".to_owned()],
            reason_codes: vec!["fixture".to_owned()],
        };
        DecisionRecord {
            decision_id: "decision-1".to_owned(),
            strategy_id: "strategy".to_owned(),
            mode: EngineMode::Live,
            decided_at: TimestampNs::new(1_000).unwrap(),
            input_sequence: 1,
            config_fingerprint: "config".to_owned(),
            source_manifest_id: "sources".to_owned(),
            model_version: "model".to_owned(),
            lane_health: Vec::new(),
            evidence: Vec::new(),
            strategic_target: None,
            proposals: vec![selected.clone()],
            selected,
            declines: Vec::new(),
        }
    }

    fn private_order(
        client_order_id: String,
        exchange_order_id: String,
        status: &str,
        filled: i64,
        remaining: i64,
    ) -> KalshiUserOrder {
        KalshiUserOrder {
            exchange_order_id,
            client_order_id,
            market_ticker: "BTC-MARKET".to_owned(),
            status: status.to_owned(),
            side: Side::Yes,
            leg_side: Some(Side::Yes),
            canonical_direction: Some(Side::Yes),
            price: PriceMicros::new(500_000).unwrap(),
            initial: CountMicros::new(1_000_000).unwrap(),
            filled: CountMicros::new(filled).unwrap(),
            remaining: CountMicros::new(remaining).unwrap(),
            updated_ts_ms: Some(2),
            subaccount: None,
        }
    }

    fn private_fill(exchange_order_id: String, trade_id: &str, quantity: i64) -> KalshiPrivateFill {
        KalshiPrivateFill {
            trade_id: trade_id.to_owned(),
            exchange_order_id,
            market_ticker: "BTC-MARKET".to_owned(),
            side: Side::Yes,
            action: "buy".to_owned(),
            price: PriceMicros::new(500_000).unwrap(),
            quantity: CountMicros::new(quantity).unwrap(),
            fee_micros: 0,
            fee_reported: false,
            matching_engine_ts_ms: 2,
            post_position_micros: Some(quantity),
            subaccount: None,
        }
    }

    #[test]
    fn writes_remain_disabled_until_explicit_enable() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.accept(&decision(ActionKind::BuyYesTaker, 630_000))
            .unwrap();
        assert!(state.lock().unwrap().intents.is_empty());

        sink.enable_writes();
        sink.accept(&decision(ActionKind::BuyYesTaker, 630_000))
            .unwrap();
        let guard = state.lock().unwrap();
        assert_eq!(guard.intents.len(), 1);
        assert_eq!(guard.intents[0].client_order_id.len(), 36);
        assert_eq!(guard.intents[0].limit_price.raw(), 630_000);
    }

    #[test]
    fn final_sink_does_not_reinterpret_q_op_as_an_order_cap() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.base_yes = CountMicros::ZERO;
        sink.base_no = CountMicros::ZERO;
        sink.position_cost_micros = 0;
        sink.position_fee_cost_micros = 0;
        sink.minimum_order_size = CountMicros::new(100_000).unwrap();
        sink.order_quantity_increment = CountMicros::new(100_000).unwrap();
        sink.rules.minimum_quantity = CountMicros::new(100_000).unwrap();
        sink.rules.quantity_increment = CountMicros::new(100_000).unwrap();
        sink.preferred_full_scale_funds_micros = 100_000;
        sink.fee_schedule.taker_rate_ppm = 0;
        sink.fee_schedule.maximum_rounding_reserve_micros = 0;
        sink.enable_writes();

        sink.accept(&decision(ActionKind::BuyYesTaker, 500_000))
            .unwrap();

        let guard = state.lock().unwrap();
        assert_eq!(guard.intents.len(), 1);
        assert_eq!(guard.intents[0].quantity.raw(), 1_000_000);
        let bounded_cost = sink
            .fee_schedule
            .maximum_fee_inclusive_order_cost(
                guard.intents[0].quantity,
                guard.intents[0].limit_price,
                false,
                guard.intents[0].created_at,
                sink.rules.quantity_increment,
            )
            .unwrap();
        assert_eq!(bounded_cost, 500_000);
    }

    #[test]
    fn cumulative_order_snapshot_and_private_fill_are_counted_once() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.base_yes = CountMicros::ZERO;
        sink.base_no = CountMicros::ZERO;
        sink.enable_writes();
        sink.accept(&decision(ActionKind::BuyYesTaker, 500_000))
            .unwrap();
        let intent = state.lock().unwrap().intents[0].clone();
        let exchange_order_id = format!("exchange-{}", intent.client_order_id);
        let order = private_order(
            intent.client_order_id.clone(),
            exchange_order_id.clone(),
            "filled",
            1_000_000,
            0,
        );
        assert!(
            !sink
                .apply_user_order(&order, TimestampNs::new(2_000_000).unwrap())
                .unwrap()
        );
        assert_eq!(sink.position().pending_yes.raw(), 1_000_000);

        let fill = private_fill(exchange_order_id, "trade-actual", 1_000_000);
        assert!(
            sink.apply_fill(&fill, TimestampNs::new(2_100_000).unwrap())
                .unwrap()
        );
        let position = sink.position();
        assert_eq!(position.yes.raw(), 1_000_000);
        assert_eq!(position.pending_yes.raw(), 0);
        let order = sink.engine.ledger().get(&intent.client_order_id).unwrap();
        assert_eq!(order.filled_quantity.raw(), 1_000_000);
        assert_eq!(order.lifecycle, OrderLifecycle::Filled);
        let snapshot = sink.operational_snapshot();
        assert_eq!(snapshot.recent_fills.len(), 1);
        assert_eq!(snapshot.recent_fills[0].trade_id, "trade-actual");
        assert_eq!(snapshot.recent_fills[0].quantity_micros, 1_000_000);
        assert_eq!(snapshot.recent_fills[0].fee_micros, None);
        assert!(
            !sink
                .apply_fill(&fill, TimestampNs::new(2_200_000).unwrap())
                .unwrap()
        );
        assert_eq!(sink.position().yes.raw(), 1_000_000);
    }

    #[test]
    fn recent_no_fill_uses_the_owned_no_price_not_the_yes_book_price() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.base_yes = CountMicros::ZERO;
        sink.base_no = CountMicros::ZERO;
        sink.enable_writes();
        sink.accept(&decision(ActionKind::BuyNoTaker, 650_000))
            .unwrap();
        let intent = state.lock().unwrap().intents[0].clone();
        let exchange_order_id = format!("exchange-{}", intent.client_order_id);
        let mut fill = private_fill(exchange_order_id, "trade-no", 1_000_000);
        fill.price = PriceMicros::new(350_000).unwrap();
        fill.post_position_micros = Some(-1_000_000);

        assert!(
            sink.apply_fill(&fill, TimestampNs::new(2_100_000).unwrap())
                .unwrap()
        );
        let snapshot = sink.operational_snapshot();
        assert_eq!(snapshot.recent_fills[0].side, "NO");
        assert_eq!(snapshot.recent_fills[0].price_micros, 650_000);
    }

    #[test]
    fn timestampless_user_order_cannot_undo_an_active_mutation_floor() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.enable_writes();
        sink.accept(&decision(ActionKind::BuyYesTaker, 500_000))
            .unwrap();
        let intent = state.lock().unwrap().intents[0].clone();
        let exchange_order_id = format!("exchange-{}", intent.client_order_id);
        sink.engine
            .apply_private_event(&OrderEvent {
                event_id: "fixture-cancel-request".to_owned(),
                client_order_id: intent.client_order_id.clone(),
                observed_at: TimestampNs::new(3_000_000).unwrap(),
                kind: OrderEventKind::CancelRequested,
            })
            .unwrap();

        let mut stale_order = private_order(
            intent.client_order_id.clone(),
            exchange_order_id,
            "open",
            0,
            1_000_000,
        );
        stale_order.updated_ts_ms = None;
        assert!(
            !sink
                .apply_user_order(&stale_order, TimestampNs::new(4_000_000).unwrap())
                .unwrap()
        );

        let order = sink.engine.ledger().get(&intent.client_order_id).unwrap();
        assert_eq!(order.lifecycle, OrderLifecycle::PendingCancel);
        assert_eq!(
            order.authoritative_floor,
            Some(TimestampNs::new(3_000_000).unwrap())
        );
    }

    #[test]
    fn market_position_and_fill_ordering_produce_identical_single_position() {
        fn exercised_sink(
            market_position_first: bool,
        ) -> LiveDecisionSink<FixtureGateway, MemoryRecorder, AllowWrites> {
            let state = Arc::new(Mutex::new(GatewayState::default()));
            let mut sink = sink(Arc::clone(&state), false);
            sink.base_yes = CountMicros::ZERO;
            sink.base_no = CountMicros::ZERO;
            sink.position_cost_micros = 0;
            sink.position_fee_cost_micros = 0;
            sink.enable_writes();
            sink.accept(&decision(ActionKind::BuyYesTaker, 500_000))
                .unwrap();
            let intent = state.lock().unwrap().intents[0].clone();
            let exchange_order_id = format!("exchange-{}", intent.client_order_id);
            let position = KalshiMarketPosition {
                market_ticker: "BTC-MARKET".to_owned(),
                signed_position_micros: 1_000_000,
                position_cost_micros: 500_000,
                realized_pnl_micros: 0,
                fees_paid_micros: 0,
                position_fee_cost_micros: 0,
                subaccount: None,
            };
            let fill = private_fill(exchange_order_id, "position-race", 1_000_000);

            if market_position_first {
                sink.update_market_position(&position, TimestampNs::new(2_000_000).unwrap())
                    .unwrap();
                sink.apply_fill(&fill, TimestampNs::new(2_100_000).unwrap())
                    .unwrap();
            } else {
                sink.apply_fill(&fill, TimestampNs::new(2_000_000).unwrap())
                    .unwrap();
                sink.update_market_position(&position, TimestampNs::new(2_100_000).unwrap())
                    .unwrap();
            }
            sink
        }

        let market_first = exercised_sink(true);
        let fill_first = exercised_sink(false);
        for sink in [&market_first, &fill_first] {
            let position = sink.position();
            assert_eq!(position.yes.raw(), 1_000_000);
            assert_eq!(position.no.raw(), 0);
            assert_eq!(position.pending_yes.raw(), 0);
            assert_eq!(
                sink.engine
                    .ledger()
                    .iter()
                    .next()
                    .unwrap()
                    .filled_quantity
                    .raw(),
                1_000_000
            );
        }
        assert_eq!(market_first.position(), fill_first.position());
        assert_eq!(
            market_first.pessimistic_capital_committed().unwrap(),
            fill_first.pessimistic_capital_committed().unwrap()
        );
        assert_eq!(
            market_first.conservative_pnl_micros(),
            fill_first.conservative_pnl_micros()
        );
    }

    #[test]
    fn in_flight_prior_position_cannot_erase_a_newer_fill_post_position() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.base_yes = CountMicros::ZERO;
        sink.base_no = CountMicros::ZERO;
        sink.enable_writes();

        let mut buy = decision(ActionKind::BuyYesTaker, 500_000);
        buy.selected.quantity = CountMicros::new(2_000_000).unwrap();
        buy.proposals[0] = buy.selected.clone();
        sink.accept(&buy).unwrap();
        let intent = state.lock().unwrap().intents[0].clone();
        let exchange_order_id = format!("exchange-{}", intent.client_order_id);

        let prior_position = KalshiMarketPosition {
            market_ticker: "BTC-MARKET".to_owned(),
            signed_position_micros: 1_000_000,
            position_cost_micros: 500_000,
            realized_pnl_micros: 0,
            fees_paid_micros: 0,
            position_fee_cost_micros: 0,
            subaccount: None,
        };
        sink.update_market_position(&prior_position, TimestampNs::new(2_000_000).unwrap())
            .unwrap();

        let mut newer_fill = private_fill(exchange_order_id, "newer-than-position", 1_000_000);
        newer_fill.matching_engine_ts_ms = 1;
        newer_fill.post_position_micros = Some(2_000_000);
        assert!(
            sink.apply_fill(&newer_fill, TimestampNs::new(3_000_000).unwrap())
                .unwrap()
        );

        assert_eq!(sink.position().yes.raw(), 2_000_000);
        assert_eq!(sink.position().no.raw(), 0);
        assert_eq!(sink.position().pending_yes.raw(), 1_000_000);
    }

    #[test]
    fn duplicate_and_older_fill_post_positions_cannot_roll_back_newer_inventory() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.base_yes = CountMicros::ZERO;
        sink.base_no = CountMicros::ZERO;
        sink.enable_writes();
        let mut buy = decision(ActionKind::BuyYesTaker, 500_000);
        buy.selected.quantity = CountMicros::new(2_000_000).unwrap();
        buy.proposals[0] = buy.selected.clone();
        sink.accept(&buy).unwrap();
        let intent = state.lock().unwrap().intents[0].clone();
        let exchange_order_id = format!("exchange-{}", intent.client_order_id);

        let mut newer = private_fill(exchange_order_id.clone(), "newer", 1_000_000);
        newer.matching_engine_ts_ms = 2;
        newer.post_position_micros = Some(2_000_000);
        assert!(
            sink.apply_fill(&newer, TimestampNs::new(2_000_000).unwrap())
                .unwrap()
        );
        let aggregate = KalshiMarketPosition {
            market_ticker: "BTC-MARKET".to_owned(),
            signed_position_micros: 2_000_000,
            position_cost_micros: 1_000_000,
            realized_pnl_micros: 0,
            fees_paid_micros: 0,
            position_fee_cost_micros: 0,
            subaccount: None,
        };
        sink.update_market_position(&aggregate, TimestampNs::new(3_000_000).unwrap())
            .unwrap();

        assert!(
            !sink
                .apply_fill(&newer, TimestampNs::new(4_000_000).unwrap())
                .unwrap()
        );
        assert_eq!(sink.position().yes.raw(), 2_000_000);

        let mut older = private_fill(exchange_order_id, "older", 1_000_000);
        older.matching_engine_ts_ms = 1;
        older.post_position_micros = Some(1_000_000);
        assert!(
            sink.apply_fill(&older, TimestampNs::new(5_000_000).unwrap())
                .unwrap()
        );
        assert_eq!(sink.position().yes.raw(), 2_000_000);
        assert_eq!(sink.position().pending_yes.raw(), 0);
    }

    #[test]
    fn user_order_yes_book_price_reconciles_to_the_owned_no_leg_price() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.base_yes = CountMicros::ZERO;
        sink.base_no = CountMicros::ZERO;
        sink.enable_writes();
        sink.accept(&decision(ActionKind::BuyNoTaker, 600_000))
            .unwrap();
        let intent = state.lock().unwrap().intents[0].clone();
        let exchange_order_id = format!("exchange-{}", intent.client_order_id);
        let mut update = private_order(
            intent.client_order_id.clone(),
            exchange_order_id,
            "resting",
            0,
            1_000_000,
        );
        update.side = Side::No;
        update.leg_side = None;
        update.canonical_direction = Some(Side::No);
        update.price = PriceMicros::new(350_000).unwrap();
        update.updated_ts_ms = Some(3);
        assert!(
            sink.apply_user_order(&update, TimestampNs::new(3_000_000).unwrap())
                .unwrap()
        );
        let reconciled = sink.engine.ledger().get(&intent.client_order_id).unwrap();
        assert_eq!(reconciled.intent.side, Side::No);
        assert_eq!(reconciled.intent.limit_price.raw(), 650_000);
    }

    #[test]
    fn sell_user_order_keeps_leg_side_distinct_from_resulting_direction() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.enable_writes();
        sink.accept(&decision(ActionKind::FlipYesToNo, 630_000))
            .unwrap();
        let intent = state.lock().unwrap().intents[0].clone();
        assert_eq!(intent.side, Side::Yes);
        assert_eq!(intent.verb, OrderVerb::Sell);

        let mut update = private_order(
            intent.client_order_id.clone(),
            format!("exchange-{}", intent.client_order_id),
            "resting",
            0,
            1_000_000,
        );
        update.leg_side = Some(Side::Yes);
        update.canonical_direction = Some(Side::No);

        assert!(
            sink.apply_user_order(&update, TimestampNs::new(3_000_000).unwrap())
                .unwrap()
        );
        let reconciled = sink.engine.ledger().get(&intent.client_order_id).unwrap();
        assert_eq!(reconciled.intent.side, Side::Yes);
        assert_eq!(reconciled.intent.verb, OrderVerb::Sell);
    }

    #[test]
    fn partial_ioc_snapshot_waits_for_fill_then_closes_remainder() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.base_yes = CountMicros::ZERO;
        sink.base_no = CountMicros::ZERO;
        sink.enable_writes();
        sink.accept(&decision(ActionKind::BuyYesTaker, 500_000))
            .unwrap();
        let intent = state.lock().unwrap().intents[0].clone();
        let exchange_order_id = format!("exchange-{}", intent.client_order_id);
        let order = private_order(
            intent.client_order_id.clone(),
            exchange_order_id.clone(),
            "canceled",
            500_000,
            0,
        );
        assert!(
            !sink
                .apply_user_order(&order, TimestampNs::new(2_000_000).unwrap())
                .unwrap()
        );
        assert!(
            sink.apply_fill(
                &private_fill(exchange_order_id, "trade-partial", 500_000),
                TimestampNs::new(2_100_000).unwrap(),
            )
            .unwrap()
        );
        let order = sink.engine.ledger().get(&intent.client_order_id).unwrap();
        assert_eq!(order.filled_quantity.raw(), 500_000);
        assert_eq!(order.remaining_quantity.raw(), 0);
        assert_eq!(order.lifecycle, OrderLifecycle::Cancelled);
        assert_eq!(sink.position().yes.raw(), 500_000);
        assert_eq!(sink.position().pending_yes.raw(), 0);
    }

    #[test]
    fn newer_deferred_terminal_snapshot_suppresses_an_older_terminal_frame() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.base_yes = CountMicros::ZERO;
        sink.base_no = CountMicros::ZERO;
        sink.enable_writes();
        sink.accept(&decision(ActionKind::BuyYesTaker, 500_000))
            .unwrap();
        let intent = state.lock().unwrap().intents[0].clone();
        let exchange_order_id = format!("exchange-{}", intent.client_order_id);

        let mut newer = private_order(
            intent.client_order_id.clone(),
            exchange_order_id.clone(),
            "canceled",
            500_000,
            0,
        );
        newer.updated_ts_ms = Some(20);
        assert!(
            !sink
                .apply_user_order(&newer, TimestampNs::new(20_000_000).unwrap())
                .unwrap()
        );

        let mut older = private_order(
            intent.client_order_id.clone(),
            exchange_order_id.clone(),
            "canceled",
            0,
            0,
        );
        older.updated_ts_ms = Some(10);
        assert!(
            !sink
                .apply_user_order(&older, TimestampNs::new(30_000_000).unwrap())
                .unwrap()
        );
        assert_eq!(
            sink.engine
                .ledger()
                .get(&intent.client_order_id)
                .unwrap()
                .lifecycle,
            OrderLifecycle::Open
        );

        let mut fill = private_fill(exchange_order_id, "trade-after-newer-snapshot", 500_000);
        fill.matching_engine_ts_ms = 20;
        fill.post_position_micros = Some(500_000);
        assert!(
            sink.apply_fill(&fill, TimestampNs::new(31_000_000).unwrap())
                .unwrap()
        );
        let reconciled = sink.engine.ledger().get(&intent.client_order_id).unwrap();
        assert_eq!(reconciled.filled_quantity.raw(), 500_000);
        assert_eq!(reconciled.remaining_quantity.raw(), 0);
        assert_eq!(reconciled.lifecycle, OrderLifecycle::Cancelled);
    }

    #[test]
    fn missing_update_timestamp_uses_receive_time_for_fill_then_cancel_ordering() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.base_yes = CountMicros::ZERO;
        sink.base_no = CountMicros::ZERO;
        sink.enable_writes();
        sink.accept(&decision(ActionKind::BuyYesTaker, 500_000))
            .unwrap();
        let intent = state.lock().unwrap().intents[0].clone();
        let exchange_order_id = format!("exchange-{}", intent.client_order_id);
        let mut snapshot = private_order(
            intent.client_order_id.clone(),
            exchange_order_id.clone(),
            "canceled",
            500_000,
            0,
        );
        snapshot.updated_ts_ms = None;
        assert!(
            !sink
                .apply_user_order(&snapshot, TimestampNs::new(20_000_000).unwrap())
                .unwrap()
        );

        let mut fill = private_fill(exchange_order_id, "trade-no-update-time", 500_000);
        fill.matching_engine_ts_ms = 20;
        fill.post_position_micros = Some(500_000);
        assert!(
            sink.apply_fill(&fill, TimestampNs::new(21_000_000).unwrap())
                .unwrap()
        );
        let reconciled = sink.engine.ledger().get(&intent.client_order_id).unwrap();
        assert_eq!(reconciled.filled_quantity.raw(), 500_000);
        assert_eq!(reconciled.lifecycle, OrderLifecycle::Cancelled);
        assert_eq!(sink.position().yes.raw(), 500_000);
    }

    #[test]
    fn target_sign_change_cancels_opposed_order_even_when_optional_refresh_is_off() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.cancel_on_impulse_change = false;
        sink.enable_writes();
        sink.accept(&decision(ActionKind::PostNoMaker, 500_000))
            .unwrap();

        let mut changed = decision(ActionKind::Hold, 500_000);
        changed.decision_id = "target-sign-change".to_owned();
        changed.strategic_target = Some(dms_domain::StrategicTarget {
            signed_scale: 1.0,
            side: Side::Yes,
            desired_signed_count_micros: 1_000_000,
            actual_signed_count_micros: 0,
            residual_signed_count_micros: 1_000_000,
            turn_probability: 0.8,
            uncertainty: 0.2,
            expression: dms_domain::ExecutionPreference::Taker,
            contract_clock: None,
            active_source_count: 1,
            source_voices: Vec::new(),
        });
        assert!(sink.accept(&changed).is_err());
        assert_eq!(state.lock().unwrap().cancel_calls, 1);
    }

    #[test]
    fn final_sink_preserves_operator_grid_while_reserving_each_exchange_fill() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.base_yes = CountMicros::ZERO;
        sink.base_no = CountMicros::ZERO;
        sink.minimum_order_size = CountMicros::new(100_000).unwrap();
        sink.order_quantity_increment = CountMicros::new(100_000).unwrap();
        sink.rules.minimum_quantity = CountMicros::new(10_000).unwrap();
        sink.rules.quantity_increment = CountMicros::new(10_000).unwrap();
        sink.preferred_full_scale_funds_micros = 490_000;
        sink.fee_schedule.taker_rate_ppm = 0;
        sink.fee_schedule.maximum_rounding_reserve_micros = 100;
        sink.enable_writes();

        sink.accept(&decision(ActionKind::BuyYesTaker, 500_000))
            .unwrap();

        let guard = state.lock().unwrap();
        assert_eq!(guard.intents.len(), 1);
        assert_eq!(guard.intents[0].quantity.raw(), 1_000_000);
        assert_eq!(
            sink.fee_schedule
                .maximum_fee_inclusive_order_cost(
                    guard.intents[0].quantity,
                    guard.intents[0].limit_price,
                    false,
                    guard.intents[0].created_at,
                    sink.rules.quantity_increment,
                )
                .unwrap(),
            510_000
        );
    }

    #[test]
    fn small_q_op_never_becomes_a_final_sink_denial_gate() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.base_yes = CountMicros::ZERO;
        sink.base_no = CountMicros::ZERO;
        sink.preferred_full_scale_funds_micros = 100_000;
        sink.fee_schedule.taker_rate_ppm = 0;
        sink.fee_schedule.maximum_rounding_reserve_micros = 0;
        sink.enable_writes();

        sink.accept(&decision(ActionKind::BuyYesTaker, 500_000))
            .unwrap();
        assert_eq!(state.lock().unwrap().intents[0].quantity.raw(), 1_000_000);
    }

    #[test]
    fn q_op_is_applied_upstream_and_never_resizes_again_at_the_sink() {
        let low_state = Arc::new(Mutex::new(GatewayState::default()));
        let mut low = sink(Arc::clone(&low_state), false);
        low.base_yes = CountMicros::ZERO;
        low.base_no = CountMicros::ZERO;
        low.minimum_order_size = CountMicros::new(100_000).unwrap();
        low.order_quantity_increment = CountMicros::new(100_000).unwrap();
        low.rules.minimum_quantity = CountMicros::new(100_000).unwrap();
        low.rules.quantity_increment = CountMicros::new(100_000).unwrap();
        low.preferred_full_scale_funds_micros = 100_000;
        low.fee_schedule.taker_rate_ppm = 0;
        low.fee_schedule.maximum_rounding_reserve_micros = 0;
        low.enable_writes();
        low.accept(&decision(ActionKind::BuyYesTaker, 500_000))
            .unwrap();

        let high_state = Arc::new(Mutex::new(GatewayState::default()));
        let mut high = sink(Arc::clone(&high_state), false);
        high.base_yes = CountMicros::ZERO;
        high.base_no = CountMicros::ZERO;
        high.minimum_order_size = CountMicros::new(100_000).unwrap();
        high.order_quantity_increment = CountMicros::new(100_000).unwrap();
        high.rules.minimum_quantity = CountMicros::new(100_000).unwrap();
        high.rules.quantity_increment = CountMicros::new(100_000).unwrap();
        high.preferred_full_scale_funds_micros = 1_000_000;
        high.fee_schedule.taker_rate_ppm = 0;
        high.fee_schedule.maximum_rounding_reserve_micros = 0;
        high.enable_writes();
        high.accept(&decision(ActionKind::BuyYesTaker, 500_000))
            .unwrap();

        assert_eq!(
            low_state.lock().unwrap().intents[0].quantity.raw(),
            1_000_000
        );
        assert_eq!(
            high_state.lock().unwrap().intents[0].quantity.raw(),
            1_000_000
        );
    }

    #[test]
    fn held_and_pending_commitment_cannot_exceed_total_capital_allocation() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.base_yes = CountMicros::ZERO;
        sink.base_no = CountMicros::ZERO;
        sink.position_cost_micros = 0;
        sink.position_fee_cost_micros = 0;
        sink.minimum_order_size = CountMicros::new(100_000).unwrap();
        sink.order_quantity_increment = CountMicros::new(100_000).unwrap();
        sink.rules.minimum_quantity = CountMicros::new(100_000).unwrap();
        sink.rules.quantity_increment = CountMicros::new(100_000).unwrap();
        sink.preferred_full_scale_funds_micros = 500_000;
        sink.capital_allocation_micros = 600_000;
        sink.fee_schedule.taker_rate_ppm = 0;
        sink.fee_schedule.maximum_rounding_reserve_micros = 0;
        sink.enable_writes();

        let mut first = decision(ActionKind::BuyYesTaker, 500_000);
        first.decision_id = "capital-1".to_owned();
        sink.accept(&first).unwrap();

        let mut second = decision(ActionKind::BuyYesTaker, 500_000);
        second.decision_id = "capital-2".to_owned();
        sink.accept(&second).unwrap();

        let guard = state.lock().unwrap();
        assert_eq!(guard.intents.len(), 2);
        assert_eq!(guard.intents[0].quantity.raw(), 1_000_000);
        assert_eq!(guard.intents[1].quantity.raw(), 200_000);
        drop(guard);
        assert_eq!(sink.position().remaining_capital_micros, 0);

        let mut third = decision(ActionKind::BuyYesTaker, 500_000);
        third.decision_id = "capital-3".to_owned();
        let error = sink.accept(&third).unwrap_err();
        assert!(matches!(
            error,
            LiveSinkError::CapitalAllocationNoQuantity {
                capital_allocation_micros: 600_000,
                committed_micros: 600_000,
                ..
            }
        ));
        assert_eq!(state.lock().unwrap().intents.len(), 2);
    }

    #[test]
    fn operational_snapshot_comes_from_the_authoritative_live_ledger() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.enable_writes();
        sink.accept(&decision(ActionKind::PostYesMaker, 490_000))
            .unwrap();

        let snapshot = sink.operational_snapshot();
        assert_eq!(snapshot.yes_count_micros, 1_000_000);
        assert_eq!(snapshot.pending_yes_count_micros, 1_000_000);
        assert_eq!(snapshot.open_orders.len(), 1);
        assert_eq!(snapshot.open_orders[0].side, "YES");
        assert_eq!(snapshot.open_orders[0].action, "BUY");
        assert_eq!(snapshot.open_orders[0].limit_price_micros, 490_000);
        assert_eq!(snapshot.capital_allocation_micros, 5_000_000);
        assert_eq!(snapshot.preferred_full_scale_funds_micros, 5_000_000);
        assert!(snapshot.pessimistic_capital_committed_micros > 500_000);
        assert_eq!(
            snapshot.remaining_capital_micros,
            snapshot
                .capital_allocation_micros
                .saturating_sub(snapshot.pessimistic_capital_committed_micros)
        );
        assert!(snapshot.orders_reconciled);
    }

    #[test]
    fn dormant_sink_cannot_reduce_inventory_or_cancel_orders() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.accept(&decision(ActionKind::ExitYes, 370_000))
            .unwrap();
        assert!(state.lock().unwrap().intents.is_empty());

        sink.enable_writes();
        sink.accept(&decision(ActionKind::PostYesMaker, 490_000))
            .unwrap();
        sink.set_write_entitlements(false, false);
        sink.cancel_due_maker_quotes(TimestampNs::new(1_000_000_900).unwrap())
            .unwrap();

        let state = state.lock().unwrap();
        assert_eq!(state.intents.len(), 1);
        assert_eq!(state.cancel_calls, 0);
    }

    #[test]
    fn flip_exits_at_complement_before_entering_opposite_side() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), true);
        sink.enable_writes();
        sink.accept(&decision(ActionKind::FlipYesToNo, 630_000))
            .unwrap();

        let guard = state.lock().unwrap();
        assert_eq!(guard.intents.len(), 2);
        assert_eq!(guard.intents[0].side, Side::Yes);
        assert_eq!(guard.intents[0].verb, OrderVerb::Sell);
        assert!(guard.intents[0].reduce_only);
        assert_eq!(guard.intents[0].limit_price.raw(), 370_000);
        assert_eq!(guard.intents[1].side, Side::No);
        assert_eq!(guard.intents[1].verb, OrderVerb::Buy);
        assert_eq!(guard.intents[1].limit_price.raw(), 630_000);
    }

    #[test]
    fn flip_never_enters_when_exit_does_not_fully_fill() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.enable_writes();
        sink.accept(&decision(ActionKind::FlipYesToNo, 630_000))
            .unwrap();
        assert_eq!(state.lock().unwrap().intents.len(), 1);
    }

    #[test]
    fn conservative_loss_stop_marks_inventory_at_executable_bid() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(state, false);
        assert!(sink.risk_stop_required());
        sink.update_executable_quotes(Some(&ExecutableQuotes {
            yes_bid: PriceMicros::new(300_000).unwrap(),
            yes_ask: PriceMicros::new(310_000).unwrap(),
            no_bid: PriceMicros::new(690_000).unwrap(),
            no_ask: PriceMicros::new(700_000).unwrap(),
        }));
        assert_eq!(sink.conservative_pnl_micros(), -200_000);
        assert!(sink.risk_stop_required());
    }

    #[test]
    fn missing_executable_quote_marks_open_inventory_at_zero_recovery() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let sink = sink(state, false);
        assert_eq!(sink.conservative_pnl_micros(), -500_000);
        assert!(sink.risk_stop_required());
    }

    #[test]
    fn maximum_holding_duration_is_measured_from_the_inventory_baseline() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let sink = sink(state, false);
        assert!(!sink.holding_limit_reached(TimestampNs::new(10_000).unwrap()));
        assert!(sink.holding_limit_reached(TimestampNs::new(10_001).unwrap()));
    }

    #[test]
    fn delayed_entry_keeps_its_fill_time_after_authoritative_position_refresh() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(state, true);
        sink.base_yes = CountMicros::ZERO;
        sink.inventory_since = None;
        sink.enable_writes();
        sink.accept(&decision(ActionKind::BuyYesTaker, 630_000))
            .unwrap();
        assert!(!sink.holding_limit_reached(TimestampNs::new(10_999).unwrap()));

        sink.update_market_position(
            &KalshiMarketPosition {
                market_ticker: "BTC-MARKET".to_owned(),
                signed_position_micros: 1_000_000,
                position_cost_micros: 630_000,
                realized_pnl_micros: 0,
                fees_paid_micros: 0,
                position_fee_cost_micros: 0,
                subaccount: None,
            },
            TimestampNs::new(2_000).unwrap(),
        )
        .unwrap();

        assert!(!sink.holding_limit_reached(TimestampNs::new(10_999).unwrap()));
        assert!(sink.holding_limit_reached(TimestampNs::new(11_000).unwrap()));
    }

    #[test]
    fn due_maker_quotes_are_sent_to_the_cancel_path() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.enable_writes();
        sink.accept(&decision(ActionKind::PostYesMaker, 490_000))
            .unwrap();
        assert!(
            sink.cancel_due_maker_quotes(TimestampNs::new(1_000_000_900).unwrap())
                .is_err()
        );
        assert_eq!(state.lock().unwrap().cancel_calls, 1);
    }

    #[test]
    fn successful_due_maker_cancel_reports_an_execution_update() {
        let state = Arc::new(Mutex::new(GatewayState {
            cancel_succeeds: true,
            ..GatewayState::default()
        }));
        let mut sink = sink(Arc::clone(&state), false);
        sink.enable_writes();
        sink.accept(&decision(ActionKind::PostYesMaker, 490_000))
            .unwrap();

        assert!(
            sink.cancel_due_maker_quotes(TimestampNs::new(1_000_000_900).unwrap())
                .unwrap()
        );
        assert_eq!(state.lock().unwrap().cancel_calls, 1);
        assert!(
            sink.engine
                .ledger()
                .iter()
                .all(|order| order.lifecycle.is_terminal())
        );
    }

    #[test]
    fn sink_rejects_new_risk_beyond_the_configured_side_limit() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.enable_writes();
        let mut oversized = decision(ActionKind::BuyYesTaker, 630_000);
        oversized.selected.quantity = CountMicros::new(2_000_000).unwrap();
        let error = sink.accept(&oversized).unwrap_err();
        assert!(matches!(error, LiveSinkError::SidePositionLimit { .. }));
        assert!(state.lock().unwrap().intents.is_empty());
    }

    #[test]
    fn emergency_flatten_uses_executable_bid_and_clears_owned_position() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), true);
        sink.set_write_entitlements(false, true);
        sink.update_executable_quotes(Some(&ExecutableQuotes {
            yes_bid: PriceMicros::new(370_000).unwrap(),
            yes_ask: PriceMicros::new(380_000).unwrap(),
            no_bid: PriceMicros::new(620_000).unwrap(),
            no_ask: PriceMicros::new(630_000).unwrap(),
        }));
        sink.flatten_once(TimestampNs::new(2_000).unwrap()).unwrap();
        assert!(sink.is_flat());
        assert_eq!(sink.conservative_pnl_micros(), -130_000);
        let guard = state.lock().unwrap();
        assert_eq!(guard.intents.len(), 1);
        assert!(guard.intents[0].reduce_only);
        assert_eq!(guard.intents[0].limit_price.raw(), 370_000);
    }

    #[test]
    fn failed_cancel_does_not_suppress_emergency_position_exit() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.enable_writes();
        sink.accept(&decision(ActionKind::BuyNoTaker, 630_000))
            .unwrap();
        sink.update_executable_quotes(Some(&ExecutableQuotes {
            yes_bid: PriceMicros::new(370_000).unwrap(),
            yes_ask: PriceMicros::new(380_000).unwrap(),
            no_bid: PriceMicros::new(620_000).unwrap(),
            no_ask: PriceMicros::new(630_000).unwrap(),
        }));

        assert!(sink.flatten_once(TimestampNs::new(2_000).unwrap()).is_err());
        let guard = state.lock().unwrap();
        assert_eq!(guard.intents.len(), 2);
        assert_eq!(guard.intents[1].verb, OrderVerb::Sell);
        assert!(guard.intents[1].reduce_only);
        assert_eq!(guard.intents[1].limit_price.raw(), 370_000);
    }

    #[test]
    fn unreducible_yes_residual_does_not_suppress_a_valid_no_exit() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), true);
        sink.enable_writes();
        let mut buy_no = decision(ActionKind::BuyNoTaker, 630_000);
        buy_no.selected.quantity = CountMicros::new(2_000_000).unwrap();
        sink.accept(&buy_no).unwrap();
        sink.rules.minimum_quantity = CountMicros::new(2_000_000).unwrap();
        sink.rules.quantity_increment = CountMicros::new(1_000_000).unwrap();
        sink.update_executable_quotes(Some(&ExecutableQuotes {
            yes_bid: PriceMicros::new(370_000).unwrap(),
            yes_ask: PriceMicros::new(380_000).unwrap(),
            no_bid: PriceMicros::new(620_000).unwrap(),
            no_ask: PriceMicros::new(630_000).unwrap(),
        }));

        assert!(sink.flatten_once(TimestampNs::new(2_000).unwrap()).is_err());
        let guard = state.lock().unwrap();
        assert_eq!(guard.intents.len(), 2);
        assert_eq!(guard.intents[1].side, Side::No);
        assert_eq!(guard.intents[1].verb, OrderVerb::Sell);
        assert!(guard.intents[1].reduce_only);
    }

    #[test]
    fn private_fill_fee_above_reviewed_schedule_fails_closed() {
        let state = Arc::new(Mutex::new(GatewayState::default()));
        let mut sink = sink(Arc::clone(&state), false);
        sink.enable_writes();
        sink.accept(&decision(ActionKind::BuyYesTaker, 500_000))
            .unwrap();
        let exchange_order_id = {
            let guard = state.lock().unwrap();
            format!("exchange-{}", guard.intents[0].client_order_id)
        };
        let fill = KalshiPrivateFill {
            trade_id: "fee-mismatch".to_owned(),
            exchange_order_id,
            market_ticker: "BTC-MARKET".to_owned(),
            side: Side::Yes,
            action: "buy".to_owned(),
            price: PriceMicros::new(500_000).unwrap(),
            quantity: CountMicros::new(1_000_000).unwrap(),
            fee_micros: 27_401,
            fee_reported: true,
            matching_engine_ts_ms: 1,
            post_position_micros: Some(2_000_000),
            subaccount: None,
        };
        let error = sink
            .apply_fill(&fill, TimestampNs::new(2_000_000).unwrap())
            .unwrap_err();
        assert!(matches!(error, LiveSinkError::FillFeeMismatch { .. }));
    }
}
