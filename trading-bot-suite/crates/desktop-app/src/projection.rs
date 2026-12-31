use bot_domain::{CausalMarketState, RuntimeState, TargetSide, UiSnapshot};
use execution_owner::size_for_calibration;

use crate::supervisor::Session;

pub fn snapshot(session: &Session) -> UiSnapshot {
    let mut projected = session.ui.clone();
    let state: &CausalMarketState = &session.market;
    let runtime = match session.owner.state.runtime {
        RuntimeState::Booting => "Booting",
        RuntimeState::Connecting => "Connecting",
        RuntimeState::ReadyOff => "ReadyOff",
        RuntimeState::TradingOn => "TradingOn",
        RuntimeState::Stopping => "Stopping",
        RuntimeState::StoppedWithPosition => "StoppedWithPosition",
        RuntimeState::Faulted => "Faulted",
    };
    runtime.clone_into(&mut projected.runtime);
    projected.active_ticker.clone_from(&state.active_ticker);
    projected.contract_generation = session.contract_generation;
    projected.market_clock_ms = state.wall_time_ms;
    projected.causal_cut_ns = state.now_ns;
    projected.time_to_close_ms = state
        .close_time_ms
        .map(|close| close.saturating_sub(Session::now_ms()));
    projected.strike = state.strike;
    projected.settlement_decimals = state.settlement_decimals;
    projected.equality_resolves_yes = state.equality_resolves_yes;
    projected.enabled = session.owner.state.enabled;
    projected.allocation_mode = session.allocation.mode;
    projected.preferred_funds = session.allocation.fixed_amount;
    projected.preferred_percent = session.allocation.percent;
    projected.quantity_rounding = session.allocation.rounding;
    projected.effective_allocation = session
        .allocation
        .effective_allocation(session.owner.available_balance);
    projected.quantity_step = state.quantity_step;
    projected.fractional_trading_enabled = state.fractional_trading_enabled;
    projected.available_balance = session.owner.available_balance;
    projected.portfolio_value = state.account.portfolio_value;
    projected.yes_position = session.owner.state.position.yes;
    projected.no_position = session.owner.state.position.no;
    let owned_lifecycle = session.owner.state.owned_lifecycle.as_ref();
    projected.owned_lifecycle_kind = owned_lifecycle.map(|lifecycle| lifecycle.kind);
    projected.owned_lifecycle_exit_basis = owned_lifecycle.map(|lifecycle| lifecycle.exit_basis);
    projected.owned_lifecycle_candidate_id =
        owned_lifecycle.map(|lifecycle| lifecycle.candidate_id.clone());
    projected.owned_lifecycle_deadline_ms = owned_lifecycle
        .filter(|lifecycle| lifecycle.deadline_ms > 0)
        .map(|lifecycle| session.projected_wall_deadline_ms(lifecycle.deadline_ms));
    projected.owned_lifecycle_side = owned_lifecycle.map(|lifecycle| lifecycle.side);
    projected.owned_lifecycle_quantity = owned_lifecycle.map(|lifecycle| lifecycle.quantity);
    projected
        .last_fill
        .clone_from(&session.owner.state.last_fill);
    projected
        .owned_orders
        .clone_from(&session.owner.state.owned_orders);
    projected.desired_side = session.decision.side;
    projected.strength = session.decision.strength;
    projected.gross_edge = session.decision.gross_edge;
    projected.expected_net = session.decision.expected_net;
    projected.lifecycle_kind = session
        .decision
        .lifecycle
        .as_ref()
        .map(|candidate| candidate.kind);
    projected.lifecycle_exit_basis = session
        .decision
        .lifecycle
        .as_ref()
        .map(|candidate| candidate.exit_basis);
    projected.lifecycle_candidate_id = session
        .decision
        .lifecycle
        .as_ref()
        .map(|candidate| candidate.candidate_id.clone());
    projected.lifecycle_deadline_ms = session
        .decision
        .lifecycle
        .as_ref()
        .filter(|candidate| candidate.deadline_ms > 0)
        .map(|candidate| session.projected_wall_deadline_ms(candidate.deadline_ms));
    projected.lifecycle_entry_average_price = session
        .decision
        .lifecycle
        .as_ref()
        .map(|candidate| candidate.entry_average_price);
    projected.predicted_exit_average_price = session
        .decision
        .lifecycle
        .as_ref()
        .filter(|candidate| candidate.predicted_exit_average_price.raw() > 0)
        .map(|candidate| candidate.predicted_exit_average_price);
    if projected.predicted_exit_average_price.is_none() {
        projected.predicted_exit_average_price = session
            .owner
            .state
            .owned_lifecycle
            .as_ref()
            .filter(|owned| owned.predicted_exit_average_price.raw() > 0)
            .map(|owned| owned.predicted_exit_average_price);
    }
    projected.lifecycle_entry_fee = session
        .decision
        .lifecycle
        .as_ref()
        .map(|candidate| candidate.entry_fee);
    projected.lifecycle_entry_balance_rounding_cost = session
        .decision
        .lifecycle
        .as_ref()
        .map(|candidate| candidate.entry_balance_rounding_cost);
    projected.lifecycle_exit_fee = session
        .decision
        .lifecycle
        .as_ref()
        .map(|candidate| candidate.exit_fee);
    projected.lifecycle_exit_balance_rounding_cost = session
        .decision
        .lifecycle
        .as_ref()
        .map(|candidate| candidate.exit_balance_rounding_cost);
    projected.lifecycle_uncertainty_cost = session
        .decision
        .lifecycle
        .as_ref()
        .map(|candidate| candidate.uncertainty_cost);
    projected.lifecycle_economic_margin_cost = session
        .decision
        .lifecycle
        .as_ref()
        .map(|candidate| candidate.economic_margin_cost);
    projected.preferred_price = session.decision.preferred_price;
    projected.minimum_executable_debit = None;
    projected.computed_quantity = session.decision.requested_quantity;
    projected.computed_notional = session
        .decision
        .lifecycle
        .as_ref()
        .map(|candidate| candidate.entry_notional);
    projected.computed_fee = session
        .decision
        .lifecycle
        .as_ref()
        .map(|candidate| candidate.entry_fee);
    projected.computed_debit = session.decision.lifecycle.as_ref().map(|candidate| {
        candidate.entry_notional + candidate.entry_fee + candidate.entry_balance_rounding_cost
    });
    projected.allocation_overage = projected.computed_notional.map(|notional| {
        bot_domain::MoneyMicros::from_raw(
            notional
                .raw()
                .saturating_sub(projected.effective_allocation.raw())
                .max(0),
        )
    });
    projected.venue_minimum_promoted = false;
    projected.sizing_balance_constrained = false;
    projected.sizing_capacity_constrained = false;
    projected.decision_version = session.decision.version;
    projected.decision_horizon_ms = session.decision.horizon_ms;
    projected
        .strategy_reason
        .clone_from(&session.decision.reason);
    projected.last_decision_age_ms =
        Some(session.market.now_ns.saturating_sub(session.decision_at_ns) / 1_000_000);
    if session.decision.side != TargetSide::Flat
        && let Some(price) = session.decision.preferred_price
    {
        let sizing = size_for_calibration(
            projected.effective_allocation,
            session.owner.available_balance,
            price,
            session.owner.quantity_step,
            session
                .decision
                .requested_quantity
                .unwrap_or(session.owner.max_quantity)
                .min(session.owner.max_quantity),
            session.owner.fees,
            session.allocation.rounding,
        );
        projected.minimum_executable_debit = sizing.minimum_executable_debit;
        projected.computed_quantity = Some(sizing.quantity);
        projected.computed_notional = Some(sizing.estimated_notional);
        projected.computed_fee = Some(sizing.estimated_fee);
        projected.computed_debit = Some(sizing.estimated_debit);
        projected.allocation_overage = Some(sizing.allocation_overage);
        projected.venue_minimum_promoted = sizing.promoted_to_venue_minimum;
        projected.sizing_balance_constrained = sizing.constrained_by_available_balance;
        projected.sizing_capacity_constrained = sizing.constrained_by_capacity;
    }
    projected.state_version = state.version;
    projected.reference_price = state.reference_value;
    projected.reference_official = state.reference_official;
    projected.reference_window_average = state.reference_window_average;
    projected.reference_window_count = state.reference_window_count;
    projected.market_book_version = state.kalshi_book.version;
    projected.market_yes_bid = state.kalshi_book.best_bid().map(|level| level.price);
    projected.market_yes_ask = state.kalshi_book.best_ask().map(|level| level.price);
    projected.market_yes_bid_quantity = state.kalshi_book.best_bid().map(|level| level.quantity);
    projected.market_yes_ask_quantity = state.kalshi_book.best_ask().map(|level| level.quantity);
    projected.source_ready = session.ui.source_ready;
    projected.private_stream_ready = session.private_stream_ready;
    projected.continuity_degraded = session.owner.state.continuity_degraded;
    projected
        .continuity_detail
        .clone_from(&session.owner.state.continuity_detail);
    projected.evaluator_p99_us = session.evaluator_p99_us();
    projected.source_admission_p99_us = session.source_admission_p99_us();
    projected.source_admission_max_us = session.source_admission_max_us();
    projected.poll_path_p99_us = session.poll_path_p99_us();
    projected.poll_path_max_us = session.poll_path_max_us();
    projected.owner_apply_p99_us = session.owner_apply_p99_us();
    projected.owner_apply_max_us = session.owner_apply_max_us();
    projected.gateway_mutation_p99_us = session.gateway_mutation_p99_us();
    projected.gateway_mutation_max_us = session.gateway_mutation_max_us();
    projected.ordered_public_events_admitted = session.ordered_public_events_admitted();
    projected.ordered_public_queue_peak = session.ordered_public_queue_peak();
    projected.mandatory_source_ages_ms = state
        .sources
        .iter()
        .map(|(id, source)| (id.clone(), source.age_ms(state.now_ns)))
        .collect();
    projected.source_statuses = state
        .sources
        .iter()
        .map(|(id, source)| (id.clone(), source.status))
        .collect();
    projected.source_versions = state
        .sources
        .iter()
        .map(|(id, source)| (id.clone(), source.version))
        .collect();
    if !session.is_selected_profile() {
        projected.source_values = state
            .sources
            .iter()
            .map(|(id, source)| (id.clone(), source.value.clone()))
            .collect();
    }
    projected.can_enable = session.exchange_mutations_allowed()
        && session.credentials_ready
        && session.ui.source_ready
        && session.production.required_ready()
        && session.private_stream_ready
        && session.market.active_ticker.is_some()
        && session
            .market
            .strike
            .is_some_and(|strike| strike.is_finite() && strike > 0.0)
        && session.ui.fault.is_none()
        && matches!(
            session.owner.state.runtime,
            RuntimeState::ReadyOff | RuntimeState::TradingOn
        )
        && !state.account.unowned_position_conflict
        && !session.owner.state.unowned_position_conflict
        && session.owner.state.ambiguity == bot_domain::Ambiguity::None;
    projected.unowned_position_conflict = state.account.unowned_position_conflict;
    projected.ownership_ambiguity = session.owner.state.ambiguity;
    projected.rollover_pending_enable = session.rollover_pending_enable;
    if !session.is_selected_profile() {
        projected.latest_events = session.events.iter().cloned().collect();
    }
    projected
}
