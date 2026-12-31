use std::collections::{BTreeMap, BTreeSet};

use bot_domain::{
    CausalMarketState, EntryTimeInForce, LifecycleCandidate, LifecycleExitBasis, LifecycleKind,
    MoneyMicros, OrderAction, Outcome, PriceMicros, PriceRangeSet, QuantityCenticontracts,
    SourceSnapshot, SourceStatus, SourceValue, StructuralLifecycleIdentity, TargetDecision,
    TargetSide,
};
use execution_owner::{
    SizingResult, entry_debit, exit_balance_rounding_cost, size_for_calibration,
};
use kalshi_runtime::{FeeSchedule, estimate_taker_fee};
use market_data::{
    AggressorSide, AuthoritativePrivateSnapshot, BasisFrame, BookFrame, CanonicalObservation,
    CanonicalSourceFrame, CausalClocks, ContractDescriptor, DataPlaneError, DeliverySemantics,
    DerivativeFrame, DiscoveryFrame, Engine, NativeStateFrame, OracleFrame, PredictionFrame,
    PrivateSnapshotSection, ReferenceFrame, RouteFrame, RpcCommitment, RpcFrame,
    SOURCE_FRAME_SCHEMA_VERSION, SourceEnvelope, SourceFrameError, SourceKind, TradeFrame,
    authoritative_private_snapshot_digest, contract_by_id, shared_payload, shared_payload_digest,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use strategies::executable_leg::{ExecutableLegController, LegAction, LegPhase, LegTransition};
use strategies::production::btc_execution::Side;
use strategies::production_lifecycle::{
    ContractState, LifecycleClass, LifecycleError, LifecycleMarket, LifecycleTargetDecision,
    LifecycleTargetInput, ProductionLifecycleOwner, SettlementMode,
};
use strategies::runtime_data_plane::{ProductionProfileRuntime, RuntimeBindingError};
use strategies::stream_adapters::{EngineEvaluation, IncreaseReadiness};
use thiserror::Error;

use crate::btc_source_mesh;

const DEFAULT_PRICE_TICK_MICROS: i64 = 10_000;
const SOL_TRANSFER_HISTORY_WARMUP_NS: u64 = 4_250_000_000;
// The source mesh is explicitly a leading signal. Sampling it only once per
// second would discard most of that advantage before Kalshi reacts.
const BTC_MESH_CONTRACTS: [&str; 34] = [
    "B01", "B02", "B03", "B04", "B05", "B06", "B07", "B09", "B11", "B13", "B14", "B15", "B16",
    "B17", "B18", "B19", "B20", "B21", "B22", "B23", "B24", "B25", "B26", "B27", "B28", "B29",
    "B30", "B31", "B32", "B33", "B34", "B35", "B37", "B39",
];
const DOGE_MESH_CONTRACTS: [&str; 10] = [
    "DG02", "DG04", "DG05", "DG07", "DG08", "DG09", "DG10", "DG11", "DG13", "DG16",
];
const SOL_MESH_CONTRACTS: [&str; 10] = [
    "SL09", "SL13", "SL14", "SL15", "SL16", "SL17", "SL18", "SL19", "SL23", "SL24",
];

#[derive(Debug, Clone, Copy)]
pub struct ProductionRuntimeInput<'a> {
    pub market: &'a CausalMarketState,
    pub target_allocation: MoneyMicros,
    pub available_balance: MoneyMicros,
    pub fees: FeeSchedule,
    pub maker_fees: FeeSchedule,
    pub max_quantity: QuantityCenticontracts,
    pub price_tick: PriceMicros,
    pub price_ranges: Option<&'a PriceRangeSet>,
    pub contract_generation: u64,
    pub private_ready: bool,
    pub private_reduction_ready: bool,
    pub closing: bool,
    pub quantity_rounding: bot_domain::QuantityRounding,
}

#[derive(Debug, Default)]
struct LaneState {
    connection_generation: u64,
    sequence: u64,
    last_payload_digest: Option<[u8; 32]>,
    invalidated: bool,
}

#[derive(Debug, Clone, Copy)]
struct ReentryGate {
    contract_generation: u64,
    side: TargetSide,
}

// These flags report independent exchange/runtime facts. Combining them into
// one state enum would admit impossible states or obscure the source of truth.
#[allow(clippy::struct_excessive_bools)]
pub struct ProductionDesktopRuntime {
    engine: Engine,
    runtime: Option<ProductionProfileRuntime>,
    lifecycle: Option<ProductionLifecycleOwner>,
    account_id: String,
    stale_after_ms: u64,
    economic_margin_per_contract_micros: i64,
    expected_contract_ids: BTreeSet<&'static str>,
    lanes: BTreeMap<&'static str, LaneState>,
    private_contract_id: &'static str,
    private_snapshot_version: u64,
    private_payload_digest: Option<[u8; 32]>,
    private_invalidated: bool,
    private_cancel_required: bool,
    contract_generation: u64,
    last_cut_ns: u64,
    last_evaluation: Option<EngineEvaluation>,
    last_target_id: Option<String>,
    executable_ready: bool,
    preserve_owned_on_flat: bool,
    reentry_gate: Option<ReentryGate>,
    selected_leg: Option<ExecutableLegController>,
    last_leg_transition: Option<LegTransition>,
}

impl ProductionDesktopRuntime {
    pub fn new(
        strategy_id: &str,
        account_id: impl Into<String>,
        stale_after_ms: u64,
        economic_margin_per_contract: f64,
    ) -> Result<Self, ProductionRuntimeError> {
        let engine = engine_for_strategy(strategy_id)
            .ok_or_else(|| ProductionRuntimeError::UnknownStrategy(strategy_id.to_owned()))?;
        let selected_asset = selected_leg_asset(engine);
        if stale_after_ms == 0
            || !economic_margin_per_contract.is_finite()
            || economic_margin_per_contract < 0.0
            || (selected_asset.is_some() && economic_margin_per_contract != 0.0)
        {
            return Err(ProductionRuntimeError::InvalidConfiguration);
        }
        let account_id = account_id.into();
        if account_id.is_empty() {
            return Err(ProductionRuntimeError::InvalidConfiguration);
        }
        let selected_leg = selected_asset.map(ExecutableLegController::new);
        let runtime = if selected_leg.is_some() {
            None
        } else {
            Some(ProductionProfileRuntime::new_with_active_conditionals(
                engine,
                std::iter::empty(),
            )?)
        };
        let expected_contract_ids = runtime.as_ref().map_or_else(BTreeSet::new, |runtime| {
            runtime
                .data_plane()
                .expected_contract_ids()
                .into_iter()
                .collect::<BTreeSet<_>>()
        });
        let private_contract_id = private_contract_id(engine);
        if runtime.is_some() && !expected_contract_ids.contains(private_contract_id) {
            return Err(ProductionRuntimeError::InvalidConfiguration);
        }
        let economic_margin_per_contract_micros =
            (economic_margin_per_contract * 1_000_000.0).ceil() as i64;
        Ok(Self {
            engine,
            runtime,
            lifecycle: None,
            account_id,
            stale_after_ms,
            economic_margin_per_contract_micros,
            expected_contract_ids,
            lanes: BTreeMap::new(),
            private_contract_id,
            private_snapshot_version: 0,
            private_payload_digest: None,
            private_invalidated: false,
            private_cancel_required: false,
            contract_generation: 1,
            last_cut_ns: 0,
            last_evaluation: None,
            last_target_id: None,
            executable_ready: false,
            preserve_owned_on_flat: false,
            reentry_gate: None,
            selected_leg,
            last_leg_transition: None,
        })
    }

    #[must_use]
    pub const fn engine(&self) -> Engine {
        self.engine
    }

    #[must_use]
    pub const fn asset(&self) -> bot_domain::Asset {
        market_data::profile_identity(self.engine).asset
    }

    pub fn set_selected_source_freshness(
        &mut self,
        market_max_age_ms: u64,
        external_max_age_ms: u64,
        reference_max_age_ms: u64,
    ) {
        if let Some(controller) = &mut self.selected_leg {
            controller.set_freshness(market_max_age_ms, external_max_age_ms, reference_max_age_ms);
        }
    }

    pub fn take_last_leg_transition(&mut self) -> Option<LegTransition> {
        self.last_leg_transition.take()
    }

    pub fn defer_unsubmitted_selected_leg_entry(&mut self, transition: &LegTransition) {
        if let Some(controller) = &mut self.selected_leg {
            controller.defer_unsubmitted_entry(transition);
        }
    }

    pub fn defer_unsubmitted_selected_leg_exit(&mut self, transition: &LegTransition) {
        if let Some(controller) = &mut self.selected_leg {
            controller.defer_unsubmitted_exit(transition);
        }
    }

    #[must_use]
    pub const fn uses_selected_leg_controller(&self) -> bool {
        self.selected_leg.is_some()
    }

    #[must_use]
    pub fn engine_id(&self) -> &'static str {
        market_data::profile_identity(self.engine).engine_id
    }

    #[must_use]
    pub fn required_ready(&self) -> bool {
        if let Some(controller) = &self.selected_leg {
            return self.executable_ready && controller.ready();
        }
        self.executable_ready
            && self.last_evaluation.as_ref().is_some_and(|evaluation| {
                evaluation.readiness == IncreaseReadiness::Ready
                    && evaluation.invalid_contracts.is_empty()
            })
    }

    #[must_use]
    pub fn private_truth_only_warming(&self) -> bool {
        if self.selected_leg.is_some() {
            return false;
        }
        !self.private_cancel_required
            && self.last_evaluation.as_ref().is_some_and(|evaluation| {
                evaluation.readiness == IncreaseReadiness::InvalidMandatoryTruth
                    && evaluation.invalid_contracts.as_slice() == [self.private_contract_id]
            })
    }

    /// The most recent Flat decision represents unavailable observation truth,
    /// not economic or close-boundary authority to sell an owned position.
    #[must_use]
    pub const fn preserve_owned_on_flat(&self) -> bool {
        self.preserve_owned_on_flat
    }

    /// An internal selected-controller evaluation failure is not market
    /// evidence and therefore cannot authorize an owned sale through the
    /// generic Flat cleanup path. The supervisor uses this only on the failed
    /// cut; the next evaluation resets it before processing fresh evidence.
    pub fn preserve_owned_after_failed_evaluation(&mut self, owned: bool) {
        if self.selected_leg.is_some() {
            self.preserve_owned_on_flat = owned;
        }
    }

    pub fn recover_selected_ordered_gap(&mut self, recovery_cut_ns: u64) {
        if let Some(controller) = &mut self.selected_leg {
            controller.recover_ordered_gap(recovery_cut_ns);
            self.last_leg_transition = None;
            self.executable_ready = false;
        }
    }

    #[must_use]
    // This intentionally remains a method: legacy runtimes use instance state,
    // while the event-driven selected-leg runtime is due on every admitted cut.
    #[allow(clippy::unused_self)]
    pub const fn evaluation_due(&self, _now_ns: u64) -> bool {
        true
    }

    pub fn admit_ordered_public(
        &mut self,
        market: &CausalMarketState,
        source: &SourceSnapshot,
        price_tick: PriceMicros,
        contract_generation: u64,
        admission_ns: u64,
    ) -> Result<bool, ProductionRuntimeError> {
        self.synchronize_contract_generation(contract_generation, admission_ns)?;
        if let Some(controller) = &mut self.selected_leg {
            return Ok(controller.observe_ordered(market, source, admission_ns));
        }
        // Raw Kalshi trade/delta/reset events are published for the selected
        // executable-leg controller. The other eleven production engines keep
        // their existing coalesced Kalshi contract and must neither consume
        // these new semantics nor fault merely because the shared ingress saw
        // them.
        if matches!(
            &source.value,
            SourceValue::KalshiTrade { .. }
                | SourceValue::KalshiBookDelta { .. }
                | SourceValue::KalshiBookReset
        ) {
            return Ok(true);
        }
        let contract_ids: &[&'static str] = match market.asset {
            bot_domain::Asset::Btc => &BTC_MESH_CONTRACTS,
            bot_domain::Asset::Doge => &DOGE_MESH_CONTRACTS,
            bot_domain::Asset::Sol => &SOL_MESH_CONTRACTS,
        };
        let contract_id = contract_ids.iter().copied().find(|contract_id| {
            contract_by_id(contract_id).is_some_and(|contract| {
                contract.delivery == DeliverySemantics::OrderedEvents
                    && btc_source_mesh::contract_source_key(market.asset, contract_id).as_deref()
                        == Some(source.source_id.as_str())
            })
        });
        let Some(contract_id) = contract_id else {
            return Ok(false);
        };
        let descriptor = contract_descriptor(market, price_tick, contract_generation);
        self.sync_mesh_snapshot(
            contract_id,
            market,
            descriptor.as_ref(),
            Some(source),
            admission_ns.max(self.last_cut_ns.saturating_add(1)),
        )?;
        Ok(true)
    }

    pub fn evaluate(
        &mut self,
        input: ProductionRuntimeInput<'_>,
    ) -> Result<TargetDecision, ProductionRuntimeError> {
        self.preserve_owned_on_flat = false;
        self.synchronize_contract_generation(input.contract_generation, input.market.now_ns)?;
        if self.selected_leg.is_some() {
            return self.evaluate_selected_leg(input);
        }
        // The protocol snapshot's receive clock precedes this canonical bridge
        // publication. Keep a small explicit causal interval because several
        // frozen owners model receive/retrieval stages inside that interval.
        let admission_ns = input
            .market
            .now_ns
            .saturating_add(10_000)
            .max(self.last_cut_ns.saturating_add(1));
        self.synchronize_public(input.market, input.price_tick, admission_ns)?;
        self.synchronize_private(input.market, input.private_ready, admission_ns)?;

        if self.engine == Engine::SolCorrectedTransfer
            && admission_ns < SOL_TRANSFER_HISTORY_WARMUP_NS
        {
            self.last_evaluation = None;
            self.last_target_id = None;
            self.executable_ready = false;
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "production SOL transfer engine is warming its causal 5-second endpoint bank",
            ));
        }

        let evaluation = self.evaluate_cut(admission_ns.saturating_add(1))?;
        self.last_evaluation = Some(evaluation.clone());
        self.last_target_id = None;

        let held = held_position(input.market);
        if input.closing {
            // Closing forbids new exposure, but it must not preserve a stale
            // `executable_ready=false` from a just-completed private-account
            // reconciliation. The cut above is the current canonical view;
            // publish its readiness even though the returned decision remains
            // unconditionally Flat for this generation.
            self.executable_ready = input.private_ready
                && evaluation.readiness == IncreaseReadiness::Ready
                && evaluation.invalid_contracts.is_empty();
            if let Some((side, _)) = held {
                self.arm_reentry_after_exit(side);
            }
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "market close execution boundary; new exposure is disabled and owned exposure is flattening",
            ));
        }

        if evaluation.readiness != IncreaseReadiness::Ready
            && executable_market_truth_invalid(self.engine, &evaluation.invalid_contracts)
        {
            if let Some((side, _)) = held {
                self.preserve_owned_on_flat = true;
                self.arm_reentry_after_exit(side);
            }
            self.executable_ready = false;
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                format!(
                    "{}; preserving owned exposure until executable market truth recovers or the real close boundary requires reduction",
                    invalid_truth_reason(&evaluation)
                ),
            ));
        }

        let Some(book_view) = ExecutableBookView::from_market(input.market) else {
            if let Some((side, _)) = held {
                self.preserve_owned_on_flat = true;
                self.arm_reentry_after_exit(side);
            }
            self.executable_ready = false;
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "production runtime is warming: executable Kalshi YES/NO book is incomplete",
            ));
        };
        self.executable_ready = input.private_ready;
        if !input.private_ready {
            self.preserve_owned_on_flat = held.is_some();
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "production runtime is reduction-only: authoritative private truth is unavailable",
            ));
        }

        if held.is_none()
            && (!input.market.account.yes_position.is_zero()
                || !input.market.account.no_position.is_zero())
        {
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "authoritative account contains simultaneous YES and NO exposure",
            ));
        }
        if self.lifecycle.is_none() {
            self.lifecycle = Some(ProductionLifecycleOwner::new(
                self.engine,
                self.account_id.clone(),
                "kalshi-primary",
                100,
            )?);
        }
        let preview_market = lifecycle_market(
            input.market,
            &book_view,
            QuantityCenticontracts::from_raw(100),
            None,
            input.target_allocation,
            input.quantity_rounding,
            input.max_quantity,
            input.price_tick,
            input.fees,
            input.maker_fees,
            self.contract_generation,
            evaluation.cut_ns,
            None,
            None,
        )?;
        let preview_input = LifecycleTargetInput {
            evaluation: evaluation.clone(),
            market: preview_market,
            optional_source: None,
            settlement_mode: SettlementMode::CatchUpOnly,
            contract_state: ContractState::Open,
        };
        let preview = self
            .lifecycle
            .as_ref()
            .expect("lifecycle owner was initialized")
            .preview_candidate(&preview_input)?;

        if let Some((held_side, held_quantity)) = held {
            let Some(owned) = input.market.account.owned_lifecycle.as_ref() else {
                self.arm_reentry_after_exit(held_side);
                return Ok(TargetDecision::flat(
                    input.market.version,
                    input.target_allocation,
                    "held exposure has no authoritative owned lifecycle; flattening before any replacement",
                ));
            };
            if owned.side != held_side {
                self.arm_reentry_after_exit(held_side);
                return Ok(TargetDecision::flat(
                    input.market.version,
                    input.target_allocation,
                    "held exposure and owned lifecycle side disagree; flattening before any replacement",
                ));
            }
            let has_open_increasing_remainder =
                input.market.account.owned_orders.iter().any(|order| {
                    order.action == OrderAction::Buy && !order.remaining_quantity.is_zero()
                });
            if owned.quantity == held_quantity && !has_open_increasing_remainder {
                let disposition = owned_signal_disposition(&preview, held_side);
                if disposition != OwnedSignalDisposition::HoldOwnedTarget {
                    self.arm_reentry_after_exit(held_side);
                    return Ok(TargetDecision::flat(
                        input.market.version,
                        input.target_allocation,
                        match disposition {
                            OwnedSignalDisposition::ExitForOppositeCandidate => {
                                "a newly selected economically positive opposite-side candidate invalidated the owned hold; flattening before any replacement"
                            }
                            OwnedSignalDisposition::ExitForCausalOppositeTurn => {
                                "a causal opposite-side turn exceeded its modeled uncertainty before it became a new-entry candidate; flattening the owned side first"
                            }
                            OwnedSignalDisposition::HoldOwnedTarget => unreachable!(),
                        },
                    ));
                }
                if let Some(rollover) =
                    owned_profitable_rollover(input, &book_view, held_side, held_quantity, owned)
                {
                    self.arm_reentry_after_exit(held_side);
                    return Ok(TargetDecision::flat(
                        input.market.version,
                        input.target_allocation,
                        format!(
                            "owned executable profit rolled over: entry_debit={}, peak_bid={}, peak_proceeds={}, current_bid={}, current_proceeds={}; flattening before the available profit decays further",
                            owned.entry_debit,
                            owned.peak_executable_bid,
                            rollover.peak_proceeds,
                            rollover.current_bid,
                            rollover.current_proceeds,
                        ),
                    ));
                }
                self.arm_reentry_after_exit(held_side);
                return Ok(TargetDecision::flat_at_owned_limit(
                    input.market.version,
                    input.target_allocation,
                    held_quantity,
                    owned.predicted_exit_average_price,
                    "resting the entry-owned executable resale target immediately; forecast-window expiry has no liquidation authority and a causal reversal or profitable rollover may replace this target with an urgent IOC reduction",
                ));
            }
        }

        if evaluation.readiness != IncreaseReadiness::Ready {
            self.executable_ready = false;
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                invalid_truth_reason(&evaluation),
            ));
        }

        if held.is_none()
            && let Some(reason) = self.reentry_block_reason(&preview)
        {
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                reason,
            ));
        }

        let Some(preview_candidate) = preview.selected_candidate.as_ref() else {
            let target = self
                .lifecycle
                .as_mut()
                .expect("lifecycle owner was initialized")
                .select_target_for_candidate(&preview_input, &preview, 1)?;
            self.last_target_id = Some(target.target.target_id.clone());
            let mut decision = self.map_target(input, &book_view, held, &target);
            if let Some(best) = &preview.best_candidate {
                let side = target_side(best.side);
                decision.reason = format!(
                    "production {:?}: {:?}; best={side:?} horizon={}ms entry_limit={} current_ask={} future_value={} uncertainty={} entry_fee={} exit_fee={} slippage={} arrival={} expected_net={}",
                    self.engine,
                    preview.reason,
                    best.horizon_ns / 1_000_000,
                    MoneyMicros::from_raw(best.entry_limit_micros),
                    book_view.ask(side),
                    MoneyMicros::from_raw(best.future_value_micros),
                    MoneyMicros::from_raw(best.uncertainty_per_contract_micros),
                    MoneyMicros::from_raw(preview_input.market.entry_fee_micros),
                    MoneyMicros::from_raw(preview_input.market.future_exit_fee_micros),
                    MoneyMicros::from_raw(preview_input.market.unseen_slippage_per_contract_micros,),
                    MoneyMicros::from_raw(preview_input.market.arrival_cost_per_contract_micros),
                    MoneyMicros::from_raw(best.expected_net_micros),
                );
            }
            return Ok(decision);
        };
        let selected_side = target_side(preview_candidate.side);
        let selected_price = PriceMicros::from_raw(preview_candidate.entry_limit_micros);
        let quantity = if held.is_some_and(|(side, _)| side == selected_side) {
            held.expect("checked held side").1
        } else {
            let capacity = QuantityCenticontracts::from_raw(
                (if selected_price.raw() >= book_view.ask(selected_side).raw() {
                    book_view.acquisition_capacity(selected_side)
                } else {
                    input.max_quantity.raw()
                })
                .min(input.max_quantity.raw())
                .max(0),
            );
            let sizing = size_selected_entry(
                input.target_allocation,
                input.available_balance,
                selected_price,
                book_view.ask(selected_side),
                input.market.quantity_step,
                capacity,
                input.fees,
                input.maker_fees,
                input.quantity_rounding,
            );
            if sizing.quantity.is_zero() {
                return Ok(TargetDecision::flat(
                    input.market.version,
                    input.target_allocation,
                    format!(
                        "production {:?} selected {selected_side:?} at {}; calibration {} is not executable: available={}, minimum_debit={}",
                        self.engine,
                        selected_price,
                        sizing.target_allocation,
                        input.available_balance,
                        sizing
                            .minimum_executable_debit
                            .map_or_else(|| "unknown".to_owned(), MoneyMicros::to_decimal,),
                    ),
                ));
            }
            sizing.quantity
        };
        let exact_market = lifecycle_market(
            input.market,
            &book_view,
            quantity,
            Some(selected_side),
            input.target_allocation,
            input.quantity_rounding,
            input.max_quantity,
            input.price_tick,
            input.fees,
            input.maker_fees,
            self.contract_generation,
            evaluation.cut_ns,
            Some(selected_price),
            Some(PriceMicros::from_raw(preview_candidate.future_value_micros)),
        )?;
        let exact_input = LifecycleTargetInput {
            evaluation,
            market: exact_market,
            optional_source: None,
            settlement_mode: SettlementMode::CatchUpOnly,
            contract_state: ContractState::Open,
        };
        let target = self
            .lifecycle
            .as_mut()
            .expect("lifecycle owner was initialized")
            .select_target_for_candidate(&exact_input, &preview, quantity.raw())?;
        self.last_target_id = Some(target.target.target_id.clone());
        if target.selected_candidate.is_none() {
            let entry_notional = notional(selected_price, quantity);
            let entry_fee = MoneyMicros::from_raw(exact_input.market.entry_fee_micros);
            let rounded_debit = entry_debit(entry_notional, entry_fee);
            let rounding_cost = MoneyMicros::from_raw(
                rounded_debit
                    .raw()
                    .saturating_sub(entry_notional.raw())
                    .saturating_sub(entry_fee.raw()),
            );
            let signal_value = scaled_cost(preview_candidate.expected_net_micros, quantity);
            let exit_fee = MoneyMicros::from_raw(exact_input.market.future_exit_fee_micros);
            let predicted_exit_notional = notional(
                PriceMicros::from_raw(preview_candidate.future_value_micros),
                quantity,
            );
            let exit_rounding = exit_balance_rounding_cost(predicted_exit_notional, exit_fee);
            let exact_net = signal_value - entry_fee - exit_fee - rounding_cost - exit_rounding;
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                format!(
                    "production {:?} selected {selected_side:?} at {selected_price} before sizing; exact quantity={} notional={} debit={} signal_value={} entry_fee={} exit_fee={} entry_rounding={} exit_rounding={} expected_net={} did not clear zero",
                    self.engine,
                    quantity,
                    entry_notional,
                    rounded_debit,
                    signal_value,
                    entry_fee,
                    exit_fee,
                    rounding_cost,
                    exit_rounding,
                    exact_net,
                ),
            ));
        }
        Ok(self.map_target(input, &book_view, held, &target))
    }

    fn evaluate_selected_leg(
        &mut self,
        input: ProductionRuntimeInput<'_>,
    ) -> Result<TargetDecision, ProductionRuntimeError> {
        self.last_cut_ns = input.market.now_ns.max(self.last_cut_ns.saturating_add(1));
        self.last_evaluation = None;
        self.last_target_id = None;
        let held = held_position(input.market).map(|(side, quantity)| {
            (
                side.outcome()
                    .expect("held_position never returns a Flat side"),
                quantity,
            )
        });
        let selected_market_ready = self
            .selected_leg
            .as_ref()
            .is_some_and(|controller| controller.required_market_ready(input.market));
        let monotonic_market_ms =
            i64::try_from(input.market.now_ns / 1_000_000).unwrap_or(i64::MAX);
        let executable_book_ready = input.market.active_ticker.is_some() && selected_market_ready;
        let increase_market_ready = executable_book_ready
            && input.market.open_time_ms.is_some()
            && input
                .market
                .open_time_ms
                .is_some_and(|open| open <= monotonic_market_ms)
            && input
                .market
                .strike
                .is_some_and(|strike| strike.is_finite() && strike > 0.0)
            && input.market.close_time_ms.is_some()
            && input
                .market
                .close_time_ms
                .is_some_and(|close| close > monotonic_market_ms);
        self.executable_ready = increase_market_ready && input.private_ready;
        let mut transition = self
            .selected_leg
            .as_mut()
            .expect("selected leg branch requires a controller")
            .evaluate(
                input.market,
                input.contract_generation,
                held,
                input.price_tick,
            );

        if input.closing
            && let Some((side, _)) = held
        {
            // The real exchange lifecycle boundary is an execution event,
            // not a strategy horizon. Keep the structured transition aligned
            // with the urgent Flat decision so the serial owner recognizes
            // and attributes the sell submission truthfully.
            transition.action = LegAction::Exit;
            transition.side = Some(side);
            transition.phase = LegPhase::Exhaustion;
            transition.causal_cut_ns = transition.causal_cut_ns.max(input.market.now_ns);
            transition.urgency = transition.urgency.max(8.0);
            transition
                .causes
                .push("close:real_exchange_lifecycle_boundary".to_owned());
        }

        let decision = if input.closing {
            if let Some((side, quantity)) = held
                && let Some(limit) =
                    most_aggressive_legal_sell_price(input.price_tick, input.price_ranges)
            {
                let liquidation_levels = input.market.kalshi_book.sell_levels(side);
                let displayed_quantity = urgent_liquidation_order(&liquidation_levels, quantity)
                    .map_or(QuantityCenticontracts::ZERO, |(quantity, _)| quantity);
                let mut decision = TargetDecision::flat_urgent_at_owned_limit(
                    input.market.version,
                    input.target_allocation,
                    quantity,
                    limit,
                    format!(
                        "selected-three structural controller: real exchange close boundary; submitting the full owned quantity at the most aggressive legal IOC limit; currently displayed executable prefix={displayed_quantity}"
                    ),
                );
                // The order requests the full owned quantity at the most
                // aggressive legal IOC limit. Persist a quantity-walked value
                // only when the displayed ladder covers that same quantity;
                // recording a smaller visible prefix as if it valued the full
                // position would corrupt residual high-water state after a
                // partial close.
                let liquidation = if displayed_quantity == quantity {
                    quantity_walked_economics(&liquidation_levels, quantity, input.fees)
                } else {
                    None
                };
                decision.observed_liquidation_notional = liquidation.map(|value| value.notional);
                decision.observed_liquidation_proceeds = liquidation.map(|value| {
                    let rounding = exit_balance_rounding_cost(value.notional, value.fee);
                    value.notional - value.fee - rounding
                });
                Ok(decision)
            } else {
                self.preserve_owned_on_flat = held.is_some();
                Ok(TargetDecision::flat(
                    input.market.version,
                    input.target_allocation,
                    "exact_execution: real exchange close boundary has no authoritative legal sell grid; preserving ownership instead of invoking stale-price cleanup",
                ))
            }
        } else if !executable_book_ready {
            self.preserve_owned_on_flat = held.is_some();
            Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "required_source: exact active Kalshi market or executable ladder is unavailable",
            ))
        } else if held.is_none() && !increase_market_ready {
            Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "required_source: new exposure requires current lifecycle and strike truth",
            ))
        } else if !input.private_ready {
            if held.is_some()
                && input.private_reduction_ready
                && transition.action == LegAction::Exit
            {
                self.selected_leg_exit(input, held, &transition)
            } else {
                self.preserve_owned_on_flat = held.is_some();
                Ok(TargetDecision::flat(
                    input.market.version,
                    input.target_allocation,
                    "ownership: authoritative private truth is not current enough for an increase; confirmed ownership is preserved unless a reconciled structural reduction is required",
                ))
            }
        } else if held.is_none()
            && (!input.market.account.yes_position.is_zero()
                || !input.market.account.no_position.is_zero())
        {
            Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "ownership: simultaneous YES and NO account exposure blocks a new leg",
            ))
        } else {
            match transition.action {
                LegAction::Enter => self.selected_leg_entry(input, &transition),
                LegAction::Exit => self.selected_leg_exit(input, held, &transition),
                LegAction::Hold => self.selected_leg_hold(input, held, &transition),
                LegAction::Observe | LegAction::Rearm => {
                    if held.is_some() {
                        self.selected_leg_hold(input, held, &transition)
                    } else {
                        Ok(TargetDecision::flat(
                            input.market.version,
                            input.target_allocation,
                            transition_reason(&transition, "feature_state"),
                        ))
                    }
                }
            }
        };
        if held.is_none() && !input.private_ready && transition.is_entry() {
            self.selected_leg
                .as_mut()
                .expect("selected leg branch requires a controller")
                .defer_unsubmitted_entry(&transition);
        }
        self.last_leg_transition = Some(transition);
        decision
    }

    fn selected_leg_entry(
        &mut self,
        input: ProductionRuntimeInput<'_>,
        transition: &LegTransition,
    ) -> Result<TargetDecision, ProductionRuntimeError> {
        let side = transition
            .side
            .ok_or(ProductionRuntimeError::InvalidSelectedLegTransition)?;
        let acquisition_levels = input.market.kalshi_book.buy_levels(side);
        let sizing = size_for_executable_ladder(
            input.target_allocation,
            input.available_balance,
            &acquisition_levels,
            input.market.quantity_step,
            input.max_quantity,
            input.fees,
            input.quantity_rounding,
        );
        if sizing.quantity.is_zero() {
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                format!(
                    "exact_execution:sizing side={} allocation={} available={} minimum_debit={}",
                    outcome_name(side),
                    sizing.target_allocation,
                    input.available_balance,
                    sizing
                        .minimum_executable_debit
                        .map_or_else(|| "unavailable".to_owned(), MoneyMicros::to_decimal,),
                ),
            ));
        }
        let entry_notional = sizing.estimated_notional;
        let entry_fee = sizing.estimated_fee;
        let debit = sizing.estimated_debit;
        let entry_rounding = MoneyMicros::from_raw(
            debit
                .raw()
                .saturating_sub(entry_notional.raw())
                .saturating_sub(entry_fee.raw()),
        );
        let Some(exit) = minimum_positive_exit(
            debit,
            sizing.quantity,
            sizing.average_price,
            input.price_tick,
            input.price_ranges,
            input.fees,
        ) else {
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                format!(
                    "exact_execution:no_legal_positive_net_exit side={} quantity={} debit={}",
                    outcome_name(side),
                    sizing.quantity,
                    debit,
                ),
            ));
        };
        let ticker = input.market.active_ticker.as_deref().unwrap_or("unknown");
        let candidate_id = format!(
            "swing:{ticker}:g{}:l{}:t{}:{}:b{}",
            transition.contract_generation,
            transition.leg_id,
            transition.transition_id,
            outcome_name(side),
            transition.book_version,
        );
        let mut candidate = LifecycleCandidate {
            candidate_id: candidate_id.clone(),
            structural_identity: Some(StructuralLifecycleIdentity {
                contract_generation: transition.contract_generation,
                leg_id: transition.leg_id,
                transition_id: transition.transition_id,
                entry_basis: transition.entry_basis,
                entry_causal_cut_ns: transition.causal_cut_ns,
            }),
            kind: LifecycleKind::SwingLeg,
            exit_basis: LifecycleExitBasis::StructuralTransition,
            side: target_side_from_outcome(side),
            quantity: sizing.quantity,
            entry_time_in_force: EntryTimeInForce::ImmediateOrCancel,
            entry_limit_price: sizing.limit_price,
            entry_average_price: sizing.average_price,
            // For a structural leg these fields retain the concrete minimum
            // legal positive-net resale arithmetic. They are not a target,
            // forecast, horizon, hold rule, or exit trigger.
            predicted_exit_top_price: exit.price,
            predicted_exit_average_price: exit.price,
            entry_notional,
            predicted_exit_notional: exit.notional,
            deadline_ms: 0,
            entry_fee,
            entry_balance_rounding_cost: entry_rounding,
            exit_fee: exit.fee,
            exit_balance_rounding_cost: exit.rounding,
            uncertainty_cost: MoneyMicros::ZERO,
            economic_margin_cost: MoneyMicros::ZERO,
            expected_net: MoneyMicros::ZERO,
        };
        candidate.expected_net = candidate.computed_expected_net();
        if !candidate.is_internally_consistent() || candidate.expected_net.raw() <= 0 {
            return Err(ProductionRuntimeError::InvalidSelectedLegEconomics);
        }
        self.selected_leg
            .as_mut()
            .expect("selected leg entry requires a controller")
            .bind_entry_quantity(transition, &input.market.kalshi_book, sizing.quantity);
        self.last_target_id = Some(candidate_id);
        Ok(TargetDecision {
            version: input.market.version,
            side: target_side_from_outcome(side),
            requested_funds: input.target_allocation,
            requested_quantity: Some(sizing.quantity),
            preferred_price: Some(sizing.limit_price),
            exit_time_in_force: None,
            observed_liquidation_limit: None,
            observed_liquidation_proceeds: None,
            observed_liquidation_notional: None,
            strength: transition.urgency,
            gross_edge: transition.metrics.evidence_micros / 1_000_000.0,
            expected_net: candidate.expected_net,
            lifecycle: Some(candidate),
            horizon_ms: 0,
            reason: transition_reason(transition, "strategy_transition"),
            stale_after_ms: 250,
        })
    }

    // The selected action handlers share one fallible dispatch interface; Hold
    // itself performs no new arithmetic that can fail.
    #[allow(clippy::unnecessary_wraps)]
    fn selected_leg_hold(
        &mut self,
        input: ProductionRuntimeInput<'_>,
        held: Option<(Outcome, QuantityCenticontracts)>,
        transition: &LegTransition,
    ) -> Result<TargetDecision, ProductionRuntimeError> {
        let Some((side, held_quantity)) = held else {
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "ownership: hold transition arrived after authoritative Flat",
            ));
        };
        let Some(owned) = input.market.account.owned_lifecycle.as_ref() else {
            self.preserve_owned_on_flat = true;
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "ownership: confirmed position has no reconciled lifecycle basis; preserving it while private fill history repairs the identity",
            ));
        };
        if owned.side != target_side_from_outcome(side) {
            self.preserve_owned_on_flat = true;
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "ownership: confirmed position and reconciled lifecycle side disagree; preserving exposure and blocking mutation until reconciliation resolves it",
            ));
        }
        let lifecycle_quantity = owned.quantity;
        let liquidation = quantity_walked_economics(
            &input.market.kalshi_book.sell_levels(side),
            held_quantity,
            input.fees,
        );
        let current_liquidation = liquidation.as_ref().map(|value| {
            let rounding = exit_balance_rounding_cost(value.notional, value.fee);
            value.notional - value.fee - rounding
        });
        // A structural Hold is ownership/leg identity, not another economic
        // candidate and not a forecast of a future resale value. Keep the
        // durable entry basis truthful and leave legacy future-value fields
        // empty; the serial owner has a dedicated structural-hold validation
        // path and therefore does not require fabricated positive economics.
        let candidate = LifecycleCandidate {
            candidate_id: owned.candidate_id.clone(),
            structural_identity: owned.structural_identity,
            kind: owned.kind,
            exit_basis: owned.exit_basis,
            side: owned.side,
            quantity: lifecycle_quantity,
            entry_time_in_force: owned.entry_time_in_force,
            entry_limit_price: owned.entry_average_price,
            entry_average_price: owned.entry_average_price,
            predicted_exit_top_price: PriceMicros::ZERO,
            predicted_exit_average_price: PriceMicros::ZERO,
            entry_notional: owned.entry_notional,
            predicted_exit_notional: MoneyMicros::ZERO,
            deadline_ms: 0,
            entry_fee: owned.entry_fee,
            entry_balance_rounding_cost: owned.entry_balance_rounding_cost,
            exit_fee: MoneyMicros::ZERO,
            exit_balance_rounding_cost: MoneyMicros::ZERO,
            uncertainty_cost: MoneyMicros::ZERO,
            economic_margin_cost: MoneyMicros::ZERO,
            expected_net: MoneyMicros::ZERO,
        };
        Ok(TargetDecision {
            version: input.market.version,
            side: owned.side,
            requested_funds: input.target_allocation,
            requested_quantity: Some(lifecycle_quantity),
            preferred_price: None,
            exit_time_in_force: None,
            observed_liquidation_limit: liquidation.as_ref().map(|value| value.limit_price),
            observed_liquidation_proceeds: current_liquidation,
            observed_liquidation_notional: liquidation.as_ref().map(|value| value.notional),
            strength: transition.urgency,
            gross_edge: transition.metrics.evidence_micros / 1_000_000.0,
            expected_net: MoneyMicros::ZERO,
            lifecycle: Some(candidate),
            horizon_ms: 0,
            reason: format!(
                "{} current_quantity_walked_proceeds={}",
                transition_reason(transition, "owned_path"),
                current_liquidation
                    .map_or_else(|| "unavailable".to_owned(), MoneyMicros::to_decimal,),
            ),
            stale_after_ms: 1_000,
        })
    }

    // The selected action handlers share one fallible dispatch interface; Exit
    // reuses already-validated executable ladders and cannot add a new error.
    #[allow(clippy::unnecessary_wraps)]
    fn selected_leg_exit(
        &mut self,
        input: ProductionRuntimeInput<'_>,
        held: Option<(Outcome, QuantityCenticontracts)>,
        transition: &LegTransition,
    ) -> Result<TargetDecision, ProductionRuntimeError> {
        let Some((side, quantity)) = held else {
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "ownership: exit transition completed at authoritative Flat",
            ));
        };
        let Some((executable_quantity, limit)) =
            urgent_liquidation_order(&input.market.kalshi_book.sell_levels(side), quantity)
        else {
            self.preserve_owned_on_flat = true;
            return Ok(TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "exact_execution: owned side has no displayed liquidation capacity; retaining ownership until an urgent IOC has an executable limit",
            ));
        };
        let mut decision = TargetDecision::flat_urgent_at_owned_limit(
            input.market.version,
            input.target_allocation,
            executable_quantity,
            limit,
            transition_reason(transition, "owned_path"),
        );
        let liquidation = quantity_walked_economics(
            &input.market.kalshi_book.sell_levels(side),
            executable_quantity,
            input.fees,
        );
        decision.observed_liquidation_notional = liquidation.map(|value| value.notional);
        decision.observed_liquidation_proceeds = liquidation.map(|value| {
            let rounding = exit_balance_rounding_cost(value.notional, value.fee);
            value.notional - value.fee - rounding
        });
        Ok(decision)
    }

    fn synchronize_contract_generation(
        &mut self,
        requested: u64,
        rollover_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        if requested == self.contract_generation {
            return Ok(());
        }
        if requested != self.contract_generation.saturating_add(1) {
            return Err(ProductionRuntimeError::SkippedContractGeneration {
                current: self.contract_generation,
                requested,
            });
        }
        let rollover_ns = rollover_ns.max(self.last_cut_ns.saturating_add(1));
        if let Some(runtime) = &mut self.runtime {
            runtime
                .data_plane_mut()
                .advance_contract_generation(requested, rollover_ns)?;
        }
        self.contract_generation = requested;
        self.private_invalidated = true;
        self.private_cancel_required = false;
        self.lifecycle = None;
        self.preserve_owned_on_flat = false;
        self.reentry_gate = None;
        if let Some(controller) = &mut self.selected_leg {
            controller.reset_contract(requested);
        }
        self.last_leg_transition = None;
        Ok(())
    }

    fn arm_reentry_after_exit(&mut self, side: TargetSide) {
        if self.reentry_gate.is_some_and(|gate| {
            gate.contract_generation == self.contract_generation && gate.side == side
        }) {
            return;
        }
        self.reentry_gate = Some(ReentryGate {
            contract_generation: self.contract_generation,
            side,
        });
    }

    fn reentry_block_reason(
        &mut self,
        preview: &strategies::production_lifecycle::LifecycleCandidatePreview,
    ) -> Option<String> {
        let gate = self.reentry_gate?;
        if gate.contract_generation != self.contract_generation {
            self.reentry_gate = None;
            return None;
        }
        let actionable_side = preview
            .selected_candidate
            .as_ref()
            .map(|candidate| target_side(candidate.side));
        if actionable_side == Some(gate.side) {
            return Some(format!(
                "post-exit re-entry gate is waiting for an observable reset of the prior-side signal: side={:?}",
                gate.side,
            ));
        }
        self.reentry_gate = None;
        None
    }

    fn synchronize_public(
        &mut self,
        market: &CausalMarketState,
        price_tick: PriceMicros,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        let descriptor = contract_descriptor(market, price_tick, self.contract_generation);
        match self.engine {
            Engine::BtcLatencyRescue
            | Engine::BtcIncrementalState
            | Engine::BtcDualClock
            | Engine::BtcExecutionOwner
            | Engine::BtcFamilyFusion
            | Engine::BtcOddsCatchup
            | Engine::BtcReferenceDislocation => {
                for contract_id in BTC_MESH_CONTRACTS {
                    self.sync_mesh_contract(
                        contract_id,
                        market,
                        descriptor.as_ref(),
                        admission_ns,
                    )?;
                }
                self.sync_reference("B08", market, admission_ns)?;
                if !self.sync_btc_mesh_discovery(
                    "B10",
                    market,
                    descriptor.as_ref(),
                    admission_ns,
                )? {
                    self.sync_discovery("B10", market, descriptor.as_ref(), admission_ns)?;
                }
                self.sync_kalshi_book("B12", market, descriptor.as_ref(), admission_ns)?;
                if !self.sync_btc_mesh_discovery(
                    "B36",
                    market,
                    descriptor.as_ref(),
                    admission_ns,
                )? {
                    self.sync_discovery("B36", market, descriptor.as_ref(), admission_ns)?;
                }
            }
            Engine::DogeLeanForecaster | Engine::DogeAggressiveExtremum => {
                for contract_id in DOGE_MESH_CONTRACTS {
                    self.sync_mesh_contract(
                        contract_id,
                        market,
                        descriptor.as_ref(),
                        admission_ns,
                    )?;
                }
                self.sync_spot("DG01", "coinbase-spot", market, admission_ns)?;
                self.sync_spot("DG03", "kraken-spot", market, admission_ns)?;
                self.sync_reference("DG06", market, admission_ns)?;
                self.sync_kalshi_book("DG14", market, descriptor.as_ref(), admission_ns)?;
            }
            Engine::SolCorrectedTransfer
            | Engine::SolHybridSlot
            | Engine::SolLiquidityGraph
            | Engine::SolFlowExhaustion
            | Engine::SolOracleImitation => {
                for contract_id in SOL_MESH_CONTRACTS {
                    self.sync_mesh_contract(
                        contract_id,
                        market,
                        descriptor.as_ref(),
                        admission_ns,
                    )?;
                }
                self.sync_rpc("SL01", RpcProjection::Consensus, market, admission_ns)?;
                self.sync_rpc("SL02", RpcProjection::Executed, market, admission_ns)?;
                self.sync_rpc("SL03", RpcProjection::Branch, market, admission_ns)?;
                self.sync_solana_native_flow("SL04", "solana-leader-state", market, admission_ns)?;
                self.sync_solana_native_flow(
                    "SL05",
                    "solana-fee-conflict-state",
                    market,
                    admission_ns,
                )?;
                self.sync_solana_route_state("SL06", "solana-clmm-route", market, admission_ns)?;
                self.sync_solana_route_state("SL07", "solana-dlmm-route", market, admission_ns)?;
                self.sync_solana_route("SL08", "route-quotes", market, admission_ns)?;
                self.sync_spot("SL11", "coinbase-spot", market, admission_ns)?;
                self.sync_spot("SL12", "kraken-spot", market, admission_ns)?;
                self.sync_reference("SL20", market, admission_ns)?;
                self.sync_kalshi_book("SL21", market, descriptor.as_ref(), admission_ns)?;
            }
        }
        Ok(())
    }

    fn sync_mesh_contract(
        &mut self,
        contract_id: &'static str,
        market: &CausalMarketState,
        descriptor: Option<&ContractDescriptor>,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        if !self.owns(contract_id) {
            return Ok(());
        }
        let key = btc_source_mesh::contract_source_key(market.asset, contract_id)
            .ok_or(ProductionRuntimeError::InvalidConfiguration)?;
        let source = market
            .sources
            .get(&key)
            .filter(|source| usable_source(source, admission_ns))
            .or_else(|| match contract_id {
                "B20" => market
                    .sources
                    .get("coinbase-spot")
                    .filter(|source| usable_source(source, admission_ns)),
                "B24" => market
                    .sources
                    .get("kraken-spot")
                    .filter(|source| usable_source(source, admission_ns)),
                _ => None,
            });
        self.sync_mesh_snapshot(contract_id, market, descriptor, source, admission_ns)
    }

    fn sync_mesh_snapshot(
        &mut self,
        contract_id: &'static str,
        market: &CausalMarketState,
        descriptor: Option<&ContractDescriptor>,
        source: Option<&SourceSnapshot>,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        let observation = source.and_then(|source| {
            let SourceValue::Spot {
                price,
                bid,
                ask,
                signed_flow,
            } = &source.value
            else {
                return None;
            };
            if !price.is_finite() || *price <= 0.0 || !signed_flow.is_finite() {
                return None;
            }
            let contract = contract_by_id(contract_id)?;
            let bid = bid.unwrap_or(*price);
            let ask = ask.unwrap_or(*price);
            match contract.kind {
                SourceKind::Book => canonical_book(
                    &format!(
                        "{}:{contract_id}:{}",
                        market.asset.display(),
                        source.source_id
                    ),
                    bid,
                    ask,
                    1.0,
                    1.0,
                    *signed_flow,
                    None,
                )
                .map(CanonicalObservation::Book),
                SourceKind::Trade => Some(CanonicalObservation::Trade(TradeFrame {
                    symbol: format!("{}:{contract_id}", market.asset.display()),
                    trade_id: format!("{}:{}", source.source_id, source.version),
                    price: *price,
                    quantity: signed_flow.abs().max(0.000_000_001),
                    aggressor: if *signed_flow > 0.0 {
                        AggressorSide::Buy
                    } else if *signed_flow < 0.0 {
                        AggressorSide::Sell
                    } else {
                        AggressorSide::Unknown
                    },
                })),
                SourceKind::Oracle => Some(CanonicalObservation::Oracle(OracleFrame {
                    feed_id: format!("{contract_id}:{}", source.source_id),
                    price: *price,
                    confidence: (ask - bid).abs() / 2.0,
                    exponent: 0,
                })),
                SourceKind::Prediction => {
                    let probability = price.clamp(0.001, 0.999);
                    let prediction_bid = bid.clamp(0.001, 0.999).min(probability);
                    let prediction_ask = ask.clamp(0.001, 0.999).max(probability);
                    Some(CanonicalObservation::Prediction(PredictionFrame {
                        instrument: format!("{}:{contract_id}", market.asset.display()),
                        probability_yes: probability,
                        bid: prediction_bid,
                        ask: prediction_ask,
                        traded_quantity: signed_flow.abs(),
                    }))
                }
                SourceKind::Discovery => descriptor.cloned().map(|descriptor| {
                    CanonicalObservation::Discovery(DiscoveryFrame {
                        catalog_generation: self.contract_generation,
                        descriptor,
                        mapped_probability: price.clamp(0.001, 0.999),
                    })
                }),
                SourceKind::Basis => Some(CanonicalObservation::Basis(BasisFrame {
                    pair: "USDT/USD".to_owned(),
                    bid,
                    ask: ask.max(bid),
                    quantity: 1.0,
                    confidence: 1.0,
                })),
                SourceKind::Derivative => Some(CanonicalObservation::Derivative(DerivativeFrame {
                    symbol: format!("{}:{contract_id}", market.asset.display()),
                    mark_price: *price,
                    index_price: f64::midpoint(bid, ask),
                    funding_rate: 0.0,
                    open_interest: 0.0,
                    liquidation_notional: 0.0,
                    signed_flow: *signed_flow,
                })),
                _ => None,
            }
        });
        self.sync_contract(contract_id, source, observation, market, admission_ns)
    }

    fn sync_btc_mesh_discovery(
        &mut self,
        contract_id: &'static str,
        market: &CausalMarketState,
        descriptor: Option<&ContractDescriptor>,
        admission_ns: u64,
    ) -> Result<bool, ProductionRuntimeError> {
        if !self.owns(contract_id) {
            return Ok(true);
        }
        let Some(key) = btc_source_mesh::contract_source_key(market.asset, contract_id) else {
            return Ok(false);
        };
        let Some(source) = market
            .sources
            .get(&key)
            .filter(|source| usable_source(source, admission_ns))
        else {
            return Ok(false);
        };
        let Some(mapped_probability) = (match &source.value {
            SourceValue::Spot { price, .. } if price.is_finite() && *price > 0.0 => {
                Some(price.clamp(0.001, 0.999))
            }
            _ => None,
        }) else {
            return Ok(false);
        };
        let Some(descriptor) = descriptor.cloned() else {
            return Ok(false);
        };
        let observation = CanonicalObservation::Discovery(DiscoveryFrame {
            catalog_generation: self.contract_generation,
            descriptor,
            mapped_probability,
        });
        self.sync_contract(
            contract_id,
            Some(source),
            Some(observation),
            market,
            admission_ns,
        )?;
        Ok(true)
    }

    fn sync_reference(
        &mut self,
        contract_id: &'static str,
        market: &CausalMarketState,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        if !self.owns(contract_id) {
            return Ok(());
        }
        let source = market.sources.get("settlement-reference-state");
        let observation = source.and_then(|source| match &source.value {
            SourceValue::Reference {
                value,
                official: true,
                ..
            } if usable_source(source, admission_ns) && value.is_finite() && *value > 0.0 => {
                Some(CanonicalObservation::Reference(ReferenceFrame {
                    symbol: market.asset.display().to_owned(),
                    price: *value,
                    confidence: 0.0,
                    sample_slot: None,
                    official: true,
                }))
            }
            _ => None,
        });
        self.sync_contract(contract_id, source, observation, market, admission_ns)
    }

    fn sync_discovery(
        &mut self,
        contract_id: &'static str,
        market: &CausalMarketState,
        descriptor: Option<&ContractDescriptor>,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        if !self.owns(contract_id) {
            return Ok(());
        }
        let source = market.sources.get("kalshi-active-market");
        let observation = source.and_then(|source| {
            let book = match &source.value {
                SourceValue::KalshiBook { book } if usable_source(source, admission_ns) => book,
                _ => return None,
            };
            let descriptor = descriptor?.clone();
            let bid = book.best_bid()?.price.as_f64();
            let ask = book.best_ask()?.price.as_f64();
            Some(CanonicalObservation::Discovery(DiscoveryFrame {
                catalog_generation: self.contract_generation,
                descriptor,
                mapped_probability: f64::midpoint(bid, ask).clamp(0.0, 1.0),
            }))
        });
        self.sync_contract(contract_id, source, observation, market, admission_ns)
    }

    fn sync_kalshi_book(
        &mut self,
        contract_id: &'static str,
        market: &CausalMarketState,
        descriptor: Option<&ContractDescriptor>,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        if !self.owns(contract_id) {
            return Ok(());
        }
        let source = market.sources.get("kalshi-active-market");
        let observation = source.and_then(|source| {
            let book = match &source.value {
                SourceValue::KalshiBook { book } if usable_source(source, admission_ns) => book,
                _ => return None,
            };
            canonical_book(
                market.active_ticker.as_deref()?,
                book.best_bid()?.price.as_f64(),
                book.best_ask()?.price.as_f64(),
                book.best_bid()?.quantity.as_f64(),
                book.best_ask()?.quantity.as_f64(),
                0.0,
                descriptor.cloned(),
            )
            .map(CanonicalObservation::Book)
        });
        self.sync_contract(contract_id, source, observation, market, admission_ns)
    }

    fn sync_spot(
        &mut self,
        contract_id: &'static str,
        source_id: &str,
        market: &CausalMarketState,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        if !self.owns(contract_id) {
            return Ok(());
        }
        let source = market.sources.get(source_id);
        let observation = source.and_then(|source| match &source.value {
            SourceValue::Spot {
                price,
                bid,
                ask,
                signed_flow,
            } if usable_source(source, admission_ns) => canonical_book(
                &format!("{}:{}", market.asset.display(), source_id),
                bid.unwrap_or(*price),
                ask.unwrap_or(*price),
                1.0,
                1.0,
                *signed_flow,
                None,
            )
            .map(CanonicalObservation::Book),
            _ => None,
        });
        self.sync_contract(contract_id, source, observation, market, admission_ns)
    }

    fn sync_rpc(
        &mut self,
        contract_id: &'static str,
        projection: RpcProjection,
        market: &CausalMarketState,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        if !self.owns(contract_id) {
            return Ok(());
        }
        let source = market.sources.get("solana-mainnet-rpc");
        let observation = source.and_then(|source| match &source.value {
            SourceValue::Rpc {
                processed_slot,
                confirmed_slot,
                finalized_slot,
                commitment,
                fork_epoch,
            } if usable_source(source, admission_ns) => {
                let reliability = commitment.clamp(0.0, 1.0);
                match projection {
                    RpcProjection::Consensus => Some(CanonicalObservation::Rpc(RpcFrame {
                        slot: (*processed_slot).max(1),
                        parent_slot: (*processed_slot).max(1).saturating_sub(1),
                        commitment: RpcCommitment::Processed,
                        value: *processed_slot as f64,
                        fork_probability: 1.0 - reliability,
                        conflict: processed_slot < confirmed_slot,
                    })),
                    RpcProjection::Executed => Some(CanonicalObservation::Rpc(RpcFrame {
                        slot: (*confirmed_slot).max(1),
                        parent_slot: (*confirmed_slot).max(1).saturating_sub(1),
                        commitment: RpcCommitment::Confirmed,
                        value: *confirmed_slot as f64,
                        fork_probability: 1.0 - reliability,
                        conflict: confirmed_slot < finalized_slot,
                    })),
                    RpcProjection::Branch => {
                        Some(CanonicalObservation::NativeState(NativeStateFrame {
                            state_id: format!("solana-fork-{fork_epoch}"),
                            value: *finalized_slot as f64,
                            priority: processed_slot.saturating_sub(*confirmed_slot) as f64,
                            congestion: confirmed_slot.saturating_sub(*finalized_slot) as f64,
                            leader_reliability: reliability,
                            conflict: processed_slot < confirmed_slot
                                || confirmed_slot < finalized_slot,
                            quantity: 1.0,
                        }))
                    }
                }
            }
            _ => None,
        });
        self.sync_contract(contract_id, source, observation, market, admission_ns)
    }

    fn sync_solana_native_flow(
        &mut self,
        contract_id: &'static str,
        source_id: &str,
        market: &CausalMarketState,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        if !self.owns(contract_id) {
            return Ok(());
        }
        let source = market.sources.get(source_id);
        let observation = source.and_then(|source| match &source.value {
            SourceValue::Flow {
                signed_intensity,
                impact_efficiency,
            } if usable_source(source, admission_ns)
                && signed_intensity.is_finite()
                && impact_efficiency.is_finite() =>
            {
                let efficiency = impact_efficiency.clamp(0.0, 1.0);
                Some(CanonicalObservation::NativeState(NativeStateFrame {
                    state_id: format!("{contract_id}:{source_id}"),
                    value: *signed_intensity,
                    priority: signed_intensity.abs(),
                    congestion: 1.0 - efficiency,
                    leader_reliability: efficiency,
                    conflict: contract_id == "SL05" && signed_intensity.abs() > 1.0,
                    quantity: 1.0,
                }))
            }
            _ => None,
        });
        self.sync_contract(contract_id, source, observation, market, admission_ns)
    }

    fn sync_solana_route_state(
        &mut self,
        contract_id: &'static str,
        source_id: &str,
        market: &CausalMarketState,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        if !self.owns(contract_id) {
            return Ok(());
        }
        let source = market.sources.get(source_id);
        let observation = source.and_then(|source| match &source.value {
            SourceValue::Route {
                best_margin,
                capacity,
                defect,
            } if usable_source(source, admission_ns)
                && best_margin.is_finite()
                && *best_margin > 0.0
                && capacity.is_finite()
                && *capacity >= 0.0
                && defect.is_finite() =>
            {
                let reference = market.reference_value.unwrap_or(*best_margin).max(1e-9);
                Some(CanonicalObservation::NativeState(NativeStateFrame {
                    state_id: format!("{contract_id}:{source_id}"),
                    value: *best_margin,
                    priority: ((*best_margin / reference).ln()).abs(),
                    congestion: defect.abs(),
                    leader_reliability: (1.0 - defect.abs()).clamp(0.0, 1.0),
                    conflict: defect.abs() > 0.02,
                    quantity: *capacity,
                }))
            }
            _ => None,
        });
        self.sync_contract(contract_id, source, observation, market, admission_ns)
    }

    fn sync_solana_route(
        &mut self,
        contract_id: &'static str,
        source_id: &str,
        market: &CausalMarketState,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        if !self.owns(contract_id) {
            return Ok(());
        }
        let source = market.sources.get(source_id);
        let observation = source.and_then(|source| match &source.value {
            SourceValue::Route {
                best_margin,
                capacity,
                defect,
            } if usable_source(source, admission_ns)
                && best_margin.is_finite()
                && *best_margin > 0.0
                && capacity.is_finite()
                && *capacity > 0.0
                && defect.is_finite() =>
            {
                let reference = market.reference_value.unwrap_or(*best_margin).max(1e-9);
                let defect = defect.abs().clamp(0.0, 0.99);
                Some(CanonicalObservation::Route(RouteFrame {
                    route_id: format!("{contract_id}:{source_id}:{}", source.version),
                    from_asset: "SOL".to_owned(),
                    to_asset: "USDC".to_owned(),
                    exchange_rate: *best_margin,
                    reference_rate: reference,
                    fee_fraction: defect,
                    latency_seconds: 0.0,
                    failure_probability: defect,
                    input_quantity: *capacity,
                    output_quantity: *capacity * *best_margin,
                    account_mask: 1,
                }))
            }
            _ => None,
        });
        self.sync_contract(contract_id, source, observation, market, admission_ns)
    }

    fn sync_contract(
        &mut self,
        contract_id: &'static str,
        source: Option<&SourceSnapshot>,
        observation: Option<CanonicalObservation>,
        market: &CausalMarketState,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        let Some(observation) = observation else {
            return self.invalidate_contract(contract_id);
        };
        let source = source.ok_or(ProductionRuntimeError::InvalidConfiguration)?;
        let publication_ns = admission_ns.max(source.received_at_ns);
        let frame = CanonicalSourceFrame {
            schema_version: SOURCE_FRAME_SCHEMA_VERSION,
            observation_id: format!(
                "{}:{}:{}:{}:{}",
                source.source_id,
                source.version,
                source.received_at_ns,
                contract_id,
                self.contract_generation
            ),
            event_ns: source.received_at_ns.min(publication_ns),
            publication_ns: Some(publication_ns),
            observation,
        };
        let payload = shared_payload(frame.encode_for(contract_id)?);
        let digest = shared_payload_digest(&payload);
        let lane = self.lanes.entry(contract_id).or_default();
        if !lane.invalidated && lane.last_payload_digest == Some(digest) {
            return Ok(());
        }
        if lane.connection_generation == 0 {
            lane.connection_generation = 1;
        } else if lane.invalidated {
            lane.connection_generation = lane.connection_generation.saturating_add(1);
            lane.sequence = 0;
        }
        lane.sequence = lane.sequence.saturating_add(1);
        let envelope = SourceEnvelope {
            contract_id,
            instrument_id: market
                .active_ticker
                .clone()
                .unwrap_or_else(|| market.asset.display().to_owned()),
            schema_version: u32::from(SOURCE_FRAME_SCHEMA_VERSION),
            connection_generation: lane.connection_generation,
            sequence: lane.sequence,
            clocks: CausalClocks {
                source_event_ms: source.source_time_ms,
                source_publication_ms: source.source_time_ms,
                local_receive_ns: source.received_at_ns.min(publication_ns),
                local_retrieval_ns: publication_ns,
                local_admission_ns: publication_ns,
            },
            payload_digest: digest,
            payload,
            snapshot: lane.sequence == 1,
            gap: false,
            parse_valid: true,
            checksum_valid: true,
        };
        self.runtime
            .as_mut()
            .expect("frozen source bridge is not live for the selected three")
            .data_plane_mut()
            .admit_public(envelope)?;
        lane.last_payload_digest = Some(digest);
        lane.invalidated = false;
        Ok(())
    }

    fn invalidate_contract(
        &mut self,
        contract_id: &'static str,
    ) -> Result<(), ProductionRuntimeError> {
        let lane = self.lanes.entry(contract_id).or_default();
        if lane.invalidated {
            return Ok(());
        }
        self.runtime
            .as_mut()
            .expect("frozen source bridge is not live for the selected three")
            .data_plane_mut()
            .invalidate_public(contract_id)?;
        lane.invalidated = true;
        lane.last_payload_digest = None;
        Ok(())
    }

    fn synchronize_private(
        &mut self,
        market: &CausalMarketState,
        private_ready: bool,
        admission_ns: u64,
    ) -> Result<(), ProductionRuntimeError> {
        let account_consistent = private_ready
            && !market.account.unowned_position_conflict
            && !(market.account.yes_position.raw() > 0 && market.account.no_position.raw() > 0);
        if !account_consistent {
            if !self.private_invalidated {
                self.runtime
                    .as_mut()
                    .expect("frozen source bridge is not live for the selected three")
                    .data_plane_mut()
                    .mark_restart(admission_ns);
                self.private_invalidated = true;
            }
            return Ok(());
        }

        let payload = private_payload(market)?;
        let content_digest: [u8; 32] = Sha256::digest(&payload).into();
        if !self.private_invalidated && self.private_payload_digest == Some(content_digest) {
            return Ok(());
        }
        self.private_snapshot_version = self.private_snapshot_version.saturating_add(1);
        let open_increasing_order_ids = open_increasing_order_ids_requiring_reconcile(market);
        self.private_cancel_required = !open_increasing_order_ids.is_empty();
        let complete_sections = private_section_digests(market)?;
        let mut snapshot = AuthoritativePrivateSnapshot {
            contract_id: self.private_contract_id,
            account_id: self.account_id.clone(),
            connection_generation: self.contract_generation,
            last_sequence: self.private_snapshot_version,
            snapshot_version: self.private_snapshot_version,
            admission_ns: admission_ns.saturating_add(u64::from(self.private_invalidated)),
            payload_digest: [0; 32],
            payload: shared_payload(payload),
            complete_sections,
            account_consistent: true,
            open_increasing_order_ids,
        };
        snapshot.payload_digest = authoritative_private_snapshot_digest(&snapshot);
        self.runtime
            .as_mut()
            .expect("frozen source bridge is not live for the selected three")
            .data_plane_mut()
            .reconcile_private(snapshot)?;
        self.private_payload_digest = Some(content_digest);
        self.private_invalidated = false;
        Ok(())
    }

    fn evaluate_cut(
        &mut self,
        requested_cut_ns: u64,
    ) -> Result<EngineEvaluation, ProductionRuntimeError> {
        let cut_ns = requested_cut_ns.max(self.last_cut_ns.saturating_add(1));
        let runtime = self
            .runtime
            .as_mut()
            .expect("frozen source bridge is not live for the selected three");
        let cut = runtime.prepare_cut(cut_ns)?;
        let evaluation = runtime.evaluate_and_commit(cut)?;
        self.last_cut_ns = cut_ns;
        Ok(evaluation)
    }

    fn map_target(
        &self,
        input: ProductionRuntimeInput<'_>,
        book: &ExecutableBookView,
        held: Option<(TargetSide, QuantityCenticontracts)>,
        target: &LifecycleTargetDecision,
    ) -> TargetDecision {
        let Some(selected) = target.selected_candidate.as_ref() else {
            return TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                format!("production {:?}: {:?}", self.engine, target.reason),
            );
        };
        let quantity = QuantityCenticontracts::from_raw(selected.quantity_centis);
        let side = target_side(selected.side);
        let lifecycle_id = target.target.candidate.lifecycle.lifecycle_id.clone();
        let held_same_lifecycle = held.is_some_and(|(held_side, held_quantity)| {
            held_side == side
                && held_quantity == quantity
                && input
                    .market
                    .account
                    .owned_lifecycle
                    .as_ref()
                    .is_some_and(|owned| {
                        owned.candidate_id == lifecycle_id
                            && owned.kind == lifecycle_kind(selected.lifecycle)
                    })
        });
        let entry_price = if held_same_lifecycle {
            book.bid(side)
        } else {
            PriceMicros::from_raw(selected.entry_limit_micros)
        };
        let predicted_exit_price = PriceMicros::from_raw(
            selected
                .future_value_micros
                .clamp(1, PriceMicros::ONE.raw() - 1),
        );
        let entry_notional = notional(entry_price, quantity);
        let predicted_exit_notional = notional(predicted_exit_price, quantity);
        let entry_fee = if held_same_lifecycle {
            MoneyMicros::ZERO
        } else {
            let fee_schedule =
                entry_fee_schedule(entry_price, book.ask(side), input.fees, input.maker_fees);
            estimate_taker_fee(entry_price, quantity, fee_schedule)
        };
        let rounded_debit = if held_same_lifecycle {
            entry_notional
        } else {
            entry_debit(entry_notional, entry_fee)
        };
        let entry_balance_rounding_cost = MoneyMicros::from_raw(
            rounded_debit
                .raw()
                .saturating_sub(entry_notional.raw())
                .saturating_sub(entry_fee.raw()),
        );
        let exit_fee = estimate_taker_fee(predicted_exit_price, quantity, input.fees);
        let exit_balance_rounding_cost =
            exit_balance_rounding_cost(predicted_exit_notional, exit_fee);
        let uncertainty_cost = scaled_cost(selected.uncertainty_per_contract_micros, quantity);
        let economic_margin_cost = scaled_cost(self.economic_margin_per_contract_micros, quantity);
        let mut candidate = LifecycleCandidate {
            candidate_id: lifecycle_id,
            structural_identity: None,
            kind: lifecycle_kind(selected.lifecycle),
            exit_basis: LifecycleExitBasis::FutureExecutableBid,
            side,
            quantity,
            entry_time_in_force: entry_time_in_force(entry_price, book.ask(side)),
            entry_limit_price: entry_price,
            entry_average_price: entry_price,
            predicted_exit_top_price: predicted_exit_price,
            predicted_exit_average_price: predicted_exit_price,
            entry_notional,
            predicted_exit_notional,
            deadline_ms: input
                .market
                .wall_time_ms
                .saturating_add(i64::try_from(selected.horizon_ns / 1_000_000).unwrap_or(i64::MAX)),
            entry_fee,
            entry_balance_rounding_cost,
            exit_fee,
            exit_balance_rounding_cost,
            uncertainty_cost,
            economic_margin_cost,
            expected_net: MoneyMicros::ZERO,
        };
        candidate.expected_net = candidate.computed_expected_net();
        if candidate.expected_net.raw() <= 0 {
            return TargetDecision::flat(
                input.market.version,
                input.target_allocation,
                "production lifecycle has no positive exact executable value after fees and rounding",
            );
        }
        let horizon_ms = selected.horizon_ns / 1_000_000;
        TargetDecision {
            version: input.market.version,
            side,
            requested_funds: input.target_allocation,
            requested_quantity: Some(quantity),
            preferred_price: (!held_same_lifecycle).then_some(entry_price),
            exit_time_in_force: None,
            observed_liquidation_limit: None,
            observed_liquidation_proceeds: None,
            observed_liquidation_notional: None,
            strength: (candidate.expected_net.raw() as f64
                / input.target_allocation.raw().max(1) as f64
                * 100.0)
                .clamp(0.0, 100.0),
            gross_edge: predicted_exit_price.as_f64() - entry_price.as_f64(),
            expected_net: candidate.expected_net,
            lifecycle: Some(candidate),
            horizon_ms,
            reason: format!(
                "production {:?}; lifecycle={:?}; decision={:?}; hold={held_same_lifecycle}; target={}",
                self.engine, selected.lifecycle, target.reason, target.target.target_id
            ),
            stale_after_ms: self.stale_after_ms,
        }
    }

    fn owns(&self, contract_id: &'static str) -> bool {
        self.expected_contract_ids.contains(contract_id)
    }
}

#[derive(Debug, Clone, Copy)]
enum RpcProjection {
    Consensus,
    Executed,
    Branch,
}

#[derive(Debug, Clone, Copy)]
struct ExecutableBookView {
    yes_bid: PriceMicros,
    yes_ask: PriceMicros,
    no_bid: PriceMicros,
    no_ask: PriceMicros,
    yes_bid_quantity_centis: i64,
    yes_ask_quantity_centis: i64,
    no_bid_quantity_centis: i64,
    no_ask_quantity_centis: i64,
    visible_depth_centis: i64,
    version: u64,
}

impl ExecutableBookView {
    fn from_market(market: &CausalMarketState) -> Option<Self> {
        let yes_bid = market.kalshi_book.best_wire_bid(Outcome::Yes)?;
        let yes_ask = market.kalshi_book.best_wire_ask(Outcome::Yes)?;
        let no_bid = market.kalshi_book.best_wire_bid(Outcome::No)?;
        let no_ask = market.kalshi_book.best_wire_ask(Outcome::No)?;
        let visible_depth_centis = [
            yes_bid.quantity.raw(),
            yes_ask.quantity.raw(),
            no_bid.quantity.raw(),
            no_ask.quantity.raw(),
        ]
        .into_iter()
        .min()?;
        (yes_bid.price.raw() > 0
            && yes_ask.price.raw() < PriceMicros::ONE.raw()
            && no_bid.price.raw() > 0
            && no_ask.price.raw() < PriceMicros::ONE.raw()
            && yes_bid.price <= yes_ask.price
            && no_bid.price <= no_ask.price
            && visible_depth_centis > 0)
            .then_some(Self {
                yes_bid: yes_bid.price,
                yes_ask: yes_ask.price,
                no_bid: no_bid.price,
                no_ask: no_ask.price,
                yes_bid_quantity_centis: yes_bid.quantity.raw(),
                yes_ask_quantity_centis: yes_ask.quantity.raw(),
                no_bid_quantity_centis: no_bid.quantity.raw(),
                no_ask_quantity_centis: no_ask.quantity.raw(),
                visible_depth_centis,
                version: market.kalshi_book.version,
            })
    }

    const fn bid(self, side: TargetSide) -> PriceMicros {
        match side {
            TargetSide::Yes => self.yes_bid,
            TargetSide::No => self.no_bid,
            TargetSide::Flat => PriceMicros::ZERO,
        }
    }

    const fn ask(self, side: TargetSide) -> PriceMicros {
        match side {
            TargetSide::Yes => self.yes_ask,
            TargetSide::No => self.no_ask,
            TargetSide::Flat => PriceMicros::ZERO,
        }
    }

    const fn acquisition_capacity(self, side: TargetSide) -> i64 {
        match side {
            TargetSide::Yes => self.yes_ask_quantity_centis,
            TargetSide::No => self.no_ask_quantity_centis,
            TargetSide::Flat => 0,
        }
    }

    const fn lifecycle_depth(self, side: TargetSide) -> i64 {
        match side {
            TargetSide::Yes => {
                if self.yes_ask_quantity_centis < self.yes_bid_quantity_centis {
                    self.yes_ask_quantity_centis
                } else {
                    self.yes_bid_quantity_centis
                }
            }
            TargetSide::No => {
                if self.no_ask_quantity_centis < self.no_bid_quantity_centis {
                    self.no_ask_quantity_centis
                } else {
                    self.no_bid_quantity_centis
                }
            }
            TargetSide::Flat => self.visible_depth_centis,
        }
    }
}

fn engine_for_strategy(strategy_id: &str) -> Option<Engine> {
    Some(match strategy_id {
        "btc-latency-rescue" => Engine::BtcLatencyRescue,
        "btc-incremental-state" => Engine::BtcIncrementalState,
        "btc-dual-clock" => Engine::BtcDualClock,
        "btc-execution-owner" => Engine::BtcExecutionOwner,
        "btc-family-fusion" => Engine::BtcFamilyFusion,
        "btc-odds-catchup" => Engine::BtcOddsCatchup,
        "btc-reference-dislocation" => Engine::BtcReferenceDislocation,
        "doge-lean-forecaster" => Engine::DogeLeanForecaster,
        "doge-aggressive-extremum" => Engine::DogeAggressiveExtremum,
        "sol-corrected-transfer" => Engine::SolCorrectedTransfer,
        "sol-hybrid-slot" => Engine::SolHybridSlot,
        "sol-liquidity-graph" => Engine::SolLiquidityGraph,
        "sol-flow-exhaustion" => Engine::SolFlowExhaustion,
        "sol-oracle-imitation" => Engine::SolOracleImitation,
        _ => return None,
    })
}

const fn private_contract_id(engine: Engine) -> &'static str {
    match engine {
        Engine::BtcLatencyRescue
        | Engine::BtcIncrementalState
        | Engine::BtcDualClock
        | Engine::BtcExecutionOwner
        | Engine::BtcFamilyFusion
        | Engine::BtcOddsCatchup
        | Engine::BtcReferenceDislocation => "B38",
        Engine::DogeLeanForecaster | Engine::DogeAggressiveExtremum => "DG15",
        Engine::SolCorrectedTransfer
        | Engine::SolHybridSlot
        | Engine::SolLiquidityGraph
        | Engine::SolFlowExhaustion
        | Engine::SolOracleImitation => "SL22",
    }
}

fn usable_source(source: &SourceSnapshot, now_ns: u64) -> bool {
    source.status == SourceStatus::Ready && source.received_at_ns <= now_ns
}

fn contract_descriptor(
    market: &CausalMarketState,
    price_tick: PriceMicros,
    generation: u64,
) -> Option<ContractDescriptor> {
    let ticker = market.active_ticker.as_ref()?;
    let strike = market
        .strike
        .filter(|strike| strike.is_finite() && *strike > 0.0)?;
    let open_ms = market.open_time_ms?;
    let close_ms = market.close_time_ms?;
    if open_ms > close_ms {
        return None;
    }
    let opens_ns = u64::try_from(open_ms.max(0))
        .ok()?
        .saturating_mul(1_000_000);
    let closes_ns = u64::try_from(close_ms.max(1))
        .ok()?
        .saturating_mul(1_000_000);
    let mut hasher = Sha256::new();
    hasher.update(ticker.as_bytes());
    hasher.update(generation.to_be_bytes());
    hasher.update(strike.to_bits().to_be_bytes());
    hasher.update(market.settlement_decimals.to_be_bytes());
    hasher.update([u8::from(market.equality_resolves_yes)]);
    hasher.update(market.quantity_step.raw().to_be_bytes());
    hasher.update(closes_ns.to_be_bytes());
    let rule_digest = nonzero_digest(hasher.finalize().into());
    let effective_price_tick = if price_tick.raw() > 0 {
        price_tick
    } else {
        PriceMicros::from_raw(DEFAULT_PRICE_TICK_MICROS)
    };
    Some(ContractDescriptor {
        generation,
        instrument: ticker.clone(),
        underlying: market.asset.display().to_owned(),
        rule_digest,
        strike,
        payout_dollars: 1.0,
        price_tick: effective_price_tick.as_f64(),
        quantity_increment: market.quantity_step.as_f64(),
        opens_ns,
        closes_ns,
        settlement_ns: closes_ns,
        active: {
            let now_ms = i64::try_from(market.now_ns / 1_000_000).unwrap_or(i64::MAX);
            open_ms <= now_ms && now_ms < close_ms
        },
    })
}

fn canonical_book(
    symbol: &str,
    bid: f64,
    ask: f64,
    bid_quantity: f64,
    ask_quantity: f64,
    signed_flow: f64,
    contract: Option<ContractDescriptor>,
) -> Option<BookFrame> {
    if ![bid, ask, bid_quantity, ask_quantity, signed_flow]
        .into_iter()
        .all(f64::is_finite)
        || bid <= 0.0
        || ask < bid
        || bid_quantity < 0.0
        || ask_quantity < 0.0
    {
        return None;
    }
    let total = bid_quantity + ask_quantity;
    let depth_imbalance = if total > 0.0 {
        ((bid_quantity - ask_quantity) / total).clamp(-1.0, 1.0)
    } else {
        0.0
    };
    Some(BookFrame {
        symbol: symbol.to_owned(),
        reference_price: f64::midpoint(bid, ask),
        bid,
        ask,
        bid_quantity,
        ask_quantity,
        depth_imbalance,
        signed_flow,
        uncertainty: (ask - bid).max(0.0) / 2.0,
        contract,
    })
}

fn lifecycle_market(
    market: &CausalMarketState,
    book: &ExecutableBookView,
    quantity: QuantityCenticontracts,
    selected_side: Option<TargetSide>,
    target_allocation: MoneyMicros,
    quantity_rounding: bot_domain::QuantityRounding,
    max_quantity: QuantityCenticontracts,
    price_tick: PriceMicros,
    fees: FeeSchedule,
    maker_fees: FeeSchedule,
    contract_generation: u64,
    cut_ns: u64,
    selected_entry_price: Option<PriceMicros>,
    selected_future_exit_price: Option<PriceMicros>,
) -> Result<LifecycleMarket, ProductionRuntimeError> {
    let descriptor = contract_descriptor(market, price_tick, contract_generation)
        .ok_or(ProductionRuntimeError::IncompleteExecutionMarket)?;
    let entry_fee_micros = selected_side.map_or_else(
        || {
            estimate_taker_fee(book.yes_ask, quantity, fees)
                .max(estimate_taker_fee(book.no_ask, quantity, fees))
                .raw()
        },
        |side| {
            let entry_price = selected_entry_price.unwrap_or_else(|| book.ask(side));
            let fee_schedule = entry_fee_schedule(entry_price, book.ask(side), fees, maker_fees);
            estimate_taker_fee(entry_price, quantity, fee_schedule).raw()
        },
    );
    let future_exit_fee_micros = estimate_taker_fee(
        selected_future_exit_price
            .unwrap_or_else(|| PriceMicros::from_raw(PriceMicros::ONE.raw() / 2)),
        quantity,
        fees,
    )
    .raw();
    let mut limits = Sha256::new();
    limits.update(target_allocation.raw().to_be_bytes());
    limits.update([match quantity_rounding {
        bot_domain::QuantityRounding::Down => 0,
        bot_domain::QuantityRounding::Nearest => 1,
        bot_domain::QuantityRounding::Up => 2,
    }]);
    limits.update([match selected_side {
        None | Some(TargetSide::Flat) => 0,
        Some(TargetSide::Yes) => 1,
        Some(TargetSide::No) => 2,
    }]);
    limits.update(max_quantity.raw().to_be_bytes());
    limits.update(market.quantity_step.raw().to_be_bytes());
    limits.update(price_tick.raw().to_be_bytes());
    limits.update(
        selected_entry_price
            .map_or(0, PriceMicros::raw)
            .to_be_bytes(),
    );
    limits.update(
        selected_future_exit_price
            .map_or(0, PriceMicros::raw)
            .to_be_bytes(),
    );
    limits.update(fees.taker_rate_bps.to_be_bytes());
    limits.update(fees.multiplier_micros.to_be_bytes());
    limits.update(maker_fees.taker_rate_bps.to_be_bytes());
    limits.update(maker_fees.multiplier_micros.to_be_bytes());
    Ok(LifecycleMarket {
        version: book.version.clamp(1, 999_999),
        event_id: format!(
            "{}:{}:{}",
            market.active_ticker.as_deref().unwrap_or("unknown"),
            book.version,
            cut_ns
        ),
        market_ticker: market
            .active_ticker
            .clone()
            .ok_or(ProductionRuntimeError::IncompleteExecutionMarket)?,
        rule_digest: descriptor.rule_digest,
        operator_limit_digest: nonzero_digest(limits.finalize().into()),
        admission_ns: market
            .sources
            .get("kalshi-active-market")
            .map_or(market.now_ns, |source| source.received_at_ns)
            .min(cut_ns),
        yes_ask_micros: book.yes_ask.raw(),
        yes_bid_micros: book.yes_bid.raw(),
        no_ask_micros: book.no_ask.raw(),
        no_bid_micros: book.no_bid.raw(),
        visible_depth_centis: bounded_lifecycle_depth(
            selected_side.map_or(book.visible_depth_centis, |side| book.lifecycle_depth(side)),
        ),
        payout_micros: MoneyMicros::from_raw(1_000_000).raw(),
        entry_fee_micros,
        future_exit_fee_micros,
        unseen_slippage_per_contract_micros: 0,
        arrival_cost_per_contract_micros: 0,
        settlement_cost_micros: 0,
        cancel_remainder_per_contract_micros: 0,
        send_to_ack_q90_ns: 1_000_000,
        tif_timeout_ns: 5_000_000_000,
        measured_reconciliation_cost_micros: 0,
        measured_reconciliation_q90_ns: 1_000_000,
    })
}

const fn entry_fee_schedule(
    entry_price: PriceMicros,
    current_ask: PriceMicros,
    taker: FeeSchedule,
    maker: FeeSchedule,
) -> FeeSchedule {
    if entry_price.raw() < current_ask.raw() {
        maker
    } else {
        taker
    }
}

const fn entry_time_in_force(
    entry_price: PriceMicros,
    current_ask: PriceMicros,
) -> EntryTimeInForce {
    if entry_price.raw() < current_ask.raw() {
        EntryTimeInForce::GoodTillCanceled
    } else {
        EntryTimeInForce::ImmediateOrCancel
    }
}

#[allow(clippy::too_many_arguments)]
fn size_selected_entry(
    target_allocation: MoneyMicros,
    available_balance: MoneyMicros,
    entry_price: PriceMicros,
    current_ask: PriceMicros,
    quantity_step: QuantityCenticontracts,
    maximum_quantity: QuantityCenticontracts,
    taker: FeeSchedule,
    maker: FeeSchedule,
    rounding: bot_domain::QuantityRounding,
) -> SizingResult {
    size_for_calibration(
        target_allocation,
        available_balance,
        entry_price,
        quantity_step,
        maximum_quantity,
        entry_fee_schedule(entry_price, current_ask, taker, maker),
        rounding,
    )
}

const fn bounded_lifecycle_depth(visible_depth_centis: i64) -> i64 {
    visible_depth_centis
}

fn private_payload(market: &CausalMarketState) -> Result<Vec<u8>, ProductionRuntimeError> {
    serde_json::to_vec(&json!({
        "available_balance_micros": market.account.available_balance.raw(),
        "portfolio_value_micros": market.account.portfolio_value.raw(),
        "yes_position_centis": market.account.yes_position.raw(),
        "no_position_centis": market.account.no_position.raw(),
        "owned_orders": market.account.owned_orders,
        "last_fill": market.account.last_fill,
        "owned_lifecycle": market.account.owned_lifecycle,
        "unowned_position_conflict": market.account.unowned_position_conflict,
    }))
    .map_err(ProductionRuntimeError::Json)
}

fn open_increasing_order_ids_requiring_reconcile(market: &CausalMarketState) -> Vec<String> {
    let open_increasing_orders = market
        .account
        .owned_orders
        .iter()
        .filter(|order| order.is_exposure_increasing() && !order.remaining_quantity.is_zero())
        .collect::<Vec<_>>();
    let expected_current_entry = match (
        open_increasing_orders.as_slice(),
        market.account.owned_lifecycle.as_ref(),
        market.active_ticker.as_deref(),
    ) {
        ([order], Some(lifecycle), Some(active_ticker)) => {
            let (same_side_position, opposite_position) = match lifecycle.side {
                TargetSide::Yes => (market.account.yes_position, market.account.no_position),
                TargetSide::No => (market.account.no_position, market.account.yes_position),
                TargetSide::Flat => return open_increasing_order_ids(open_increasing_orders),
            };
            !lifecycle.candidate_id.is_empty()
                && !lifecycle.quantity.is_zero()
                && lifecycle.entry_time_in_force == EntryTimeInForce::GoodTillCanceled
                && lifecycle.side.outcome() == Some(order.outcome)
                && order.market_ticker == active_ticker
                && order.requested_quantity == lifecycle.quantity
                && order
                    .filled_quantity
                    .raw()
                    .saturating_add(order.remaining_quantity.raw())
                    == order.requested_quantity.raw()
                && same_side_position.raw() <= order.filled_quantity.raw()
                && opposite_position.is_zero()
                && order.ambiguity == bot_domain::Ambiguity::None
                && matches!(
                    order.status,
                    bot_domain::OrderStatus::Open | bot_domain::OrderStatus::PartiallyFilled
                )
        }
        _ => false,
    };
    if expected_current_entry {
        Vec::new()
    } else {
        open_increasing_order_ids(open_increasing_orders)
    }
}

fn open_increasing_order_ids(orders: Vec<&bot_domain::OwnedOrder>) -> Vec<String> {
    let mut ids = orders
        .into_iter()
        .map(|order| order.client_order_id.clone())
        .collect::<Vec<_>>();
    ids.sort();
    ids.dedup();
    ids
}

fn private_section_digests(
    market: &CausalMarketState,
) -> Result<BTreeMap<PrivateSnapshotSection, [u8; 32]>, ProductionRuntimeError> {
    let orders =
        serde_json::to_vec(&market.account.owned_orders).map_err(ProductionRuntimeError::Json)?;
    let fills =
        serde_json::to_vec(&market.account.last_fill).map_err(ProductionRuntimeError::Json)?;
    let positions = serde_json::to_vec(&(
        market.account.yes_position,
        market.account.no_position,
        market.account.available_balance,
        market.account.portfolio_value,
    ))
    .map_err(ProductionRuntimeError::Json)?;
    let settlements = serde_json::to_vec(&market.account.owned_lifecycle)
        .map_err(ProductionRuntimeError::Json)?;
    Ok([
        (
            PrivateSnapshotSection::Orders,
            digest_section("orders", &orders),
        ),
        (
            PrivateSnapshotSection::Fills,
            digest_section("fills", &fills),
        ),
        (
            PrivateSnapshotSection::Positions,
            digest_section("positions", &positions),
        ),
        (
            PrivateSnapshotSection::Settlements,
            digest_section("settlements", &settlements),
        ),
    ]
    .into_iter()
    .collect())
}

fn digest_section(label: &str, bytes: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(label.as_bytes());
    digest.update(bytes);
    nonzero_digest(digest.finalize().into())
}

fn nonzero_digest(mut digest: [u8; 32]) -> [u8; 32] {
    if digest == [0; 32] {
        digest[0] = 1;
    }
    digest
}

fn held_position(market: &CausalMarketState) -> Option<(TargetSide, QuantityCenticontracts)> {
    match (
        market.account.yes_position.is_zero(),
        market.account.no_position.is_zero(),
    ) {
        (false, true) => Some((TargetSide::Yes, market.account.yes_position)),
        (true, false) => Some((TargetSide::No, market.account.no_position)),
        _ => None,
    }
}

fn executable_market_truth_invalid(engine: Engine, invalid_contracts: &[&str]) -> bool {
    invalid_contracts.iter().any(|contract_id| match engine {
        Engine::BtcLatencyRescue => matches!(*contract_id, "B10" | "B12" | "B36"),
        Engine::DogeAggressiveExtremum => *contract_id == "DG14",
        Engine::SolFlowExhaustion => *contract_id == "SL21",
        _ => false,
    })
}

const fn target_side(side: Side) -> TargetSide {
    match side {
        Side::Yes => TargetSide::Yes,
        Side::No => TargetSide::No,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnedSignalDisposition {
    HoldOwnedTarget,
    ExitForOppositeCandidate,
    ExitForCausalOppositeTurn,
}

fn owned_signal_disposition(
    preview: &strategies::production_lifecycle::LifecycleCandidatePreview,
    held_side: TargetSide,
) -> OwnedSignalDisposition {
    if preview
        .selected_candidate
        .as_ref()
        .is_some_and(|candidate| target_side(candidate.side) != held_side)
    {
        OwnedSignalDisposition::ExitForOppositeCandidate
    } else if preview.best_candidate.as_ref().is_some_and(|candidate| {
        target_side(candidate.side) != held_side
            && candidate
                .future_value_micros
                .saturating_sub(candidate.entry_limit_micros)
                > candidate.uncertainty_per_contract_micros
    }) {
        OwnedSignalDisposition::ExitForCausalOppositeTurn
    } else {
        OwnedSignalDisposition::HoldOwnedTarget
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OwnedProfitRollover {
    peak_proceeds: MoneyMicros,
    current_bid: PriceMicros,
    current_proceeds: MoneyMicros,
}

fn owned_profitable_rollover(
    input: ProductionRuntimeInput<'_>,
    book: &ExecutableBookView,
    side: TargetSide,
    quantity: QuantityCenticontracts,
    owned: &bot_domain::OwnedLifecycle,
) -> Option<OwnedProfitRollover> {
    let current_bid = book.bid(side);
    if owned.entry_debit.raw() <= 0
        || owned.peak_executable_bid.raw() <= current_bid.raw()
        || owned.peak_executable_bid.raw() <= 0
    {
        return None;
    }
    let peak_proceeds = executable_sale_proceeds(owned.peak_executable_bid, quantity, input.fees);
    if peak_proceeds.raw() <= owned.entry_debit.raw() {
        return None;
    }
    Some(OwnedProfitRollover {
        peak_proceeds,
        current_bid,
        current_proceeds: executable_sale_proceeds(current_bid, quantity, input.fees),
    })
}

fn executable_sale_proceeds(
    price: PriceMicros,
    quantity: QuantityCenticontracts,
    fees: FeeSchedule,
) -> MoneyMicros {
    let exit_notional = notional(price, quantity);
    let exit_fee = estimate_taker_fee(price, quantity, fees);
    let exit_rounding = exit_balance_rounding_cost(exit_notional, exit_fee);
    MoneyMicros::from_raw(
        exit_notional
            .raw()
            .saturating_sub(exit_fee.raw())
            .saturating_sub(exit_rounding.raw()),
    )
}

const fn lifecycle_kind(lifecycle: LifecycleClass) -> LifecycleKind {
    match lifecycle {
        LifecycleClass::CatchUp => LifecycleKind::CatchUp,
        LifecycleClass::Settle => LifecycleKind::Settle,
    }
}

const fn selected_leg_asset(engine: Engine) -> Option<bot_domain::Asset> {
    match engine {
        Engine::BtcLatencyRescue => Some(bot_domain::Asset::Btc),
        Engine::DogeAggressiveExtremum => Some(bot_domain::Asset::Doge),
        Engine::SolFlowExhaustion => Some(bot_domain::Asset::Sol),
        _ => None,
    }
}

const fn target_side_from_outcome(outcome: Outcome) -> TargetSide {
    match outcome {
        Outcome::Yes => TargetSide::Yes,
        Outcome::No => TargetSide::No,
    }
}

const fn outcome_name(outcome: Outcome) -> &'static str {
    match outcome {
        Outcome::Yes => "yes",
        Outcome::No => "no",
    }
}

#[derive(Debug, Clone, Copy)]
struct ExactExitEconomics {
    price: PriceMicros,
    notional: MoneyMicros,
    fee: MoneyMicros,
    rounding: MoneyMicros,
}

#[derive(Debug, Clone, Copy)]
struct QuantityWalkedEconomics {
    limit_price: PriceMicros,
    notional: MoneyMicros,
    fee: MoneyMicros,
}

#[derive(Debug, Clone, Copy)]
struct ExecutableLadderSizing {
    target_allocation: MoneyMicros,
    quantity: QuantityCenticontracts,
    limit_price: PriceMicros,
    average_price: PriceMicros,
    estimated_notional: MoneyMicros,
    estimated_fee: MoneyMicros,
    estimated_debit: MoneyMicros,
    minimum_executable_debit: Option<MoneyMicros>,
}

fn size_for_executable_ladder(
    target_allocation: MoneyMicros,
    available_balance: MoneyMicros,
    levels: &[bot_domain::market::BookLevel],
    quantity_step: QuantityCenticontracts,
    max_quantity: QuantityCenticontracts,
    fees: FeeSchedule,
    rounding: bot_domain::QuantityRounding,
) -> ExecutableLadderSizing {
    let empty = || ExecutableLadderSizing {
        target_allocation,
        quantity: QuantityCenticontracts::ZERO,
        limit_price: PriceMicros::ZERO,
        average_price: PriceMicros::ZERO,
        estimated_notional: MoneyMicros::ZERO,
        estimated_fee: MoneyMicros::ZERO,
        estimated_debit: MoneyMicros::ZERO,
        minimum_executable_debit: None,
    };
    let step = quantity_step.raw();
    if target_allocation.raw() <= 0
        || available_balance.raw() <= 0
        || step <= 0
        || max_quantity.raw() <= 0
    {
        return empty();
    }
    let visible = levels.iter().fold(0_i64, |total, level| {
        total.saturating_add(level.quantity.raw().max(0))
    });
    let capacity = visible.min(max_quantity.raw()).saturating_div(step) * step;
    if capacity < step {
        return empty();
    }
    let minimum_quantity = QuantityCenticontracts::from_raw(step);
    let minimum_walk = quantity_walked_economics(levels, minimum_quantity, fees);
    let minimum_executable_debit = minimum_walk.map(|walk| entry_debit(walk.notional, walk.fee));

    let mut cumulative_quantity = 0_i64;
    let mut cumulative_notional = 0_i128;
    let mut desired_raw = 0_i64;
    for level in levels {
        let available = level
            .quantity
            .raw()
            .max(0)
            .min(capacity.saturating_sub(cumulative_quantity));
        if available == 0 {
            continue;
        }
        let level_notional = i128::from(available)
            .saturating_mul(i128::from(level.price.raw()))
            .saturating_div(100);
        if cumulative_notional.saturating_add(level_notional) >= i128::from(target_allocation.raw())
        {
            let remaining = i128::from(target_allocation.raw())
                .saturating_sub(cumulative_notional)
                .max(0);
            let numerator = remaining.saturating_mul(100);
            let price = i128::from(level.price.raw().max(1));
            let within = numerator.saturating_div(price);
            desired_raw =
                cumulative_quantity.saturating_add(i64::try_from(within).unwrap_or(i64::MAX));
            break;
        }
        cumulative_quantity = cumulative_quantity.saturating_add(available);
        cumulative_notional = cumulative_notional.saturating_add(level_notional);
        desired_raw = cumulative_quantity;
        if cumulative_quantity == capacity {
            break;
        }
    }
    let floor_units = desired_raw.saturating_div(step);
    let remainder = desired_raw.rem_euclid(step);
    let rounded_units = match rounding {
        bot_domain::QuantityRounding::Down => floor_units,
        bot_domain::QuantityRounding::Nearest => {
            floor_units.saturating_add(i64::from(remainder.saturating_mul(2) >= step))
        }
        bot_domain::QuantityRounding::Up => floor_units.saturating_add(i64::from(remainder > 0)),
    };
    let requested = rounded_units.max(1).saturating_mul(step).min(capacity);
    let requested_walk =
        quantity_walked_economics(levels, QuantityCenticontracts::from_raw(requested), fees);
    let Some(requested_walk) = requested_walk else {
        return empty();
    };
    let requested_debit = entry_debit(requested_walk.notional, requested_walk.fee);
    let executable_raw = if requested_debit <= available_balance {
        requested
    } else {
        let mut low = 0_i64;
        let mut high = requested.saturating_div(step).saturating_add(1);
        while low + 1 < high {
            let mid = i64::midpoint(low, high);
            let quantity = QuantityCenticontracts::from_raw(mid.saturating_mul(step));
            let affordable = quantity_walked_economics(levels, quantity, fees)
                .is_some_and(|walk| entry_debit(walk.notional, walk.fee) <= available_balance);
            if affordable {
                low = mid;
            } else {
                high = mid;
            }
        }
        low.saturating_mul(step)
    };
    if executable_raw == 0 {
        let mut result = empty();
        result.minimum_executable_debit = minimum_executable_debit;
        return result;
    }
    let quantity = QuantityCenticontracts::from_raw(executable_raw);
    let Some(walk) = quantity_walked_economics(levels, quantity, fees) else {
        return empty();
    };
    let debit = entry_debit(walk.notional, walk.fee);
    let average_price = PriceMicros::from_raw(
        i64::try_from(
            i128::from(walk.notional.raw())
                .saturating_mul(100)
                .saturating_div(i128::from(executable_raw)),
        )
        .unwrap_or(i64::MAX),
    );
    ExecutableLadderSizing {
        target_allocation,
        quantity,
        limit_price: walk.limit_price,
        average_price,
        estimated_notional: walk.notional,
        estimated_fee: walk.fee,
        estimated_debit: debit,
        minimum_executable_debit,
    }
}

fn minimum_positive_exit(
    entry_debit_value: MoneyMicros,
    quantity: QuantityCenticontracts,
    entry_price: PriceMicros,
    fallback_tick: PriceMicros,
    price_ranges: Option<&PriceRangeSet>,
    fees: FeeSchedule,
) -> Option<ExactExitEconomics> {
    if quantity.is_zero() {
        return None;
    }
    let gross_lower_bound = i64::try_from(
        i128::from(entry_debit_value.raw().saturating_add(1))
            .saturating_mul(100)
            .saturating_add(i128::from(quantity.raw()).saturating_sub(1))
            .saturating_div(i128::from(quantity.raw())),
    )
    .unwrap_or(i64::MAX);
    let lower_bound = entry_price.raw().saturating_add(1).max(gross_lower_bound);
    let exact_exit = |raw: i64| {
        let price = PriceMicros::from_raw(raw);
        let notional = notional(price, quantity);
        let fee = estimate_taker_fee(price, quantity, fees);
        let rounding = exit_balance_rounding_cost(notional, fee);
        let proceeds = notional - fee - rounding;
        (proceeds > entry_debit_value).then_some(ExactExitEconomics {
            price,
            notional,
            fee,
            rounding,
        })
    };
    if let Some(ranges) = price_ranges {
        for range in &ranges.0 {
            let tick = range.tick.raw().max(1);
            let desired = lower_bound.max(range.start.raw());
            let relative = desired.saturating_sub(range.start.raw());
            let ticks = relative
                .saturating_add(tick.saturating_sub(1))
                .saturating_div(tick);
            let mut raw = range.start.raw().saturating_add(ticks.saturating_mul(tick));
            while raw < range.end_exclusive.raw() && raw < PriceMicros::ONE.raw() {
                if let Some(exit) = exact_exit(raw) {
                    return Some(exit);
                }
                raw = raw.saturating_add(tick);
            }
        }
    } else {
        let tick = fallback_tick.raw().max(1);
        let mut raw = lower_bound
            .saturating_add(tick)
            .saturating_sub(1)
            .saturating_div(tick)
            .saturating_mul(tick);
        while raw < PriceMicros::ONE.raw() {
            if let Some(exit) = exact_exit(raw) {
                return Some(exit);
            }
            raw = raw.saturating_add(tick);
        }
    }
    None
}

fn urgent_liquidation_order(
    levels: &[bot_domain::market::BookLevel],
    quantity: QuantityCenticontracts,
) -> Option<(QuantityCenticontracts, PriceMicros)> {
    let mut remaining = quantity.raw();
    let mut executable = 0_i64;
    let mut limit = None;
    for level in levels {
        if remaining <= 0 {
            break;
        }
        let take = remaining.min(level.quantity.raw().max(0));
        if take == 0 {
            continue;
        }
        remaining = remaining.saturating_sub(take);
        executable = executable.saturating_add(take);
        limit = Some(level.price);
    }
    Some((QuantityCenticontracts::from_raw(executable), limit?))
}

fn most_aggressive_legal_sell_price(
    fallback_tick: PriceMicros,
    price_ranges: Option<&PriceRangeSet>,
) -> Option<PriceMicros> {
    if let Some(ranges) = price_ranges {
        for range in &ranges.0 {
            let tick = range.tick.raw().max(1);
            let raw = if range.start.raw() > 0 {
                range.start.raw()
            } else {
                range.start.raw().saturating_add(tick)
            };
            if raw > 0 && raw < range.end_exclusive.raw() && raw < PriceMicros::ONE.raw() {
                return Some(PriceMicros::from_raw(raw));
            }
        }
        return None;
    }
    let raw = fallback_tick.raw().max(1);
    (raw < PriceMicros::ONE.raw()).then_some(PriceMicros::from_raw(raw))
}

fn quantity_walked_economics(
    levels: &[bot_domain::market::BookLevel],
    quantity: QuantityCenticontracts,
    fees: FeeSchedule,
) -> Option<QuantityWalkedEconomics> {
    let mut remaining = quantity.raw();
    let mut limit = None;
    let mut notional_value = MoneyMicros::ZERO;
    let mut fee = MoneyMicros::ZERO;
    for level in levels {
        if remaining <= 0 {
            break;
        }
        let take_raw = remaining.min(level.quantity.raw().max(0));
        if take_raw == 0 {
            continue;
        }
        let take = QuantityCenticontracts::from_raw(take_raw);
        notional_value += notional(level.price, take);
        fee += estimate_taker_fee(level.price, take, fees);
        remaining = remaining.saturating_sub(take_raw);
        limit = Some(level.price);
    }
    (remaining == 0).then_some(QuantityWalkedEconomics {
        limit_price: limit?,
        notional: notional_value,
        fee,
    })
}

fn transition_reason(transition: &LegTransition, stage: &str) -> String {
    format!(
        "selected_three_leg_v1 stage={stage} asset={} generation={} book={} leg={} transition={} {:?}->{:?} action={:?} side={} causes={}",
        transition.asset.display(),
        transition.contract_generation,
        transition.book_version,
        transition.leg_id,
        transition.transition_id,
        transition.prior_phase,
        transition.phase,
        transition.action,
        transition.side.map_or("none", outcome_name),
        transition.causes.join("|"),
    )
}

fn notional(price: PriceMicros, quantity: QuantityCenticontracts) -> MoneyMicros {
    let raw = i128::from(price.raw()).saturating_mul(i128::from(quantity.raw())) / 100;
    MoneyMicros::from_raw(i64::try_from(raw).unwrap_or(i64::MAX))
}

fn scaled_cost(per_contract_micros: i64, quantity: QuantityCenticontracts) -> MoneyMicros {
    let raw =
        i128::from(per_contract_micros.max(0)).saturating_mul(i128::from(quantity.raw().max(0)));
    let rounded_up = raw.saturating_add(99) / 100;
    MoneyMicros::from_raw(i64::try_from(rounded_up).unwrap_or(i64::MAX))
}

fn invalid_truth_reason(evaluation: &EngineEvaluation) -> String {
    if evaluation.invalid_contracts.is_empty() {
        return format!(
            "production {:?} is warming its generation",
            evaluation.engine
        );
    }
    format!(
        "production {:?} is reduction-only; invalid canonical contracts: {}",
        evaluation.engine,
        evaluation.invalid_contracts.join(",")
    )
}

#[derive(Debug, Error)]
pub enum ProductionRuntimeError {
    #[error("unknown production strategy: {0}")]
    UnknownStrategy(String),
    #[error("production runtime configuration is invalid")]
    InvalidConfiguration,
    #[error("contract generation skipped from {current} to {requested}")]
    SkippedContractGeneration { current: u64, requested: u64 },
    #[error("production data plane failed: {0}")]
    DataPlane(#[from] DataPlaneError),
    #[error("production runtime binding failed: {0}")]
    Runtime(#[from] RuntimeBindingError),
    #[error("canonical source frame failed: {0}")]
    SourceFrame(#[from] SourceFrameError),
    #[error("production lifecycle selection failed: {0}")]
    Lifecycle(#[from] LifecycleError),
    #[error("private account projection failed: {0}")]
    Json(serde_json::Error),
    #[error("the executable market is incomplete")]
    IncompleteExecutionMarket,
    #[error("selected-three executable-leg transition is malformed")]
    InvalidSelectedLegTransition,
    #[error("selected-three exact entry economics are internally inconsistent")]
    InvalidSelectedLegEconomics,
}

#[cfg(test)]
mod row17_tests {
    use super::{
        ProductionDesktopRuntime, ProductionRuntimeInput, engine_for_strategy, private_contract_id,
    };
    use bot_domain::{
        Asset, CausalMarketState, ExecutableBook, MoneyMicros, Outcome, PriceMicros,
        QuantityCenticontracts, SourceFamily, SourceSnapshot, SourceStatus, SourceValue,
        TargetSide,
    };
    use kalshi_runtime::FeeSchedule;

    const PROFILES: [(&str, Asset); 14] = [
        ("btc-latency-rescue", Asset::Btc),
        ("btc-incremental-state", Asset::Btc),
        ("btc-dual-clock", Asset::Btc),
        ("btc-execution-owner", Asset::Btc),
        ("btc-family-fusion", Asset::Btc),
        ("btc-odds-catchup", Asset::Btc),
        ("btc-reference-dislocation", Asset::Btc),
        ("doge-lean-forecaster", Asset::Doge),
        ("doge-aggressive-extremum", Asset::Doge),
        ("sol-corrected-transfer", Asset::Sol),
        ("sol-hybrid-slot", Asset::Sol),
        ("sol-liquidity-graph", Asset::Sol),
        ("sol-flow-exhaustion", Asset::Sol),
        ("sol-oracle-imitation", Asset::Sol),
    ];

    #[test]
    fn row17_all_fourteen_desktop_profiles_use_production_runtime_and_fail_closed() {
        let supervisor_source = include_str!("supervisor.rs");
        assert!(!supervisor_source.contains("Box<dyn Strategy>"));
        assert!(!supervisor_source.contains("strategy.update(&self.market)"));
        assert!(supervisor_source.contains("self.production.evaluate(ProductionRuntimeInput"));

        for (profile_index, (strategy_id, asset)) in PROFILES.into_iter().enumerate() {
            let engine = engine_for_strategy(strategy_id).expect("closed profile registry");
            let mut runtime = ProductionDesktopRuntime::new(
                strategy_id,
                format!("row17-account-{profile_index}"),
                1_000,
                0.0,
            )
            .expect("production desktop runtime");
            assert_eq!(runtime.engine(), engine);
            assert_eq!(runtime.engine_id(), strategy_id);
            if runtime.uses_selected_leg_controller() {
                assert!(runtime.runtime.is_none());
                assert!(runtime.expected_contract_ids.is_empty());
            } else {
                assert!(
                    runtime
                        .expected_contract_ids
                        .contains(private_contract_id(engine))
                );
            }

            let mut market = fixture_market(asset, profile_index as u64);
            let mut final_decision = None;
            for step in 0..24_u64 {
                advance_fixture(&mut market, step);
                let decision = runtime
                    .evaluate(runtime_input(&market))
                    .unwrap_or_else(|error| {
                        panic!("{strategy_id} step {step} production evaluation failed: {error}")
                    });
                final_decision = Some(decision);
                if runtime.required_ready() {
                    break;
                }
            }
            let final_decision = final_decision.expect("at least one production evaluation");
            assert!(
                runtime.required_ready(),
                "{strategy_id} did not reach production readiness: {}",
                final_decision.reason
            );
            assert!(
                final_decision.side == TargetSide::Flat
                    || final_decision
                        .lifecycle
                        .as_ref()
                        .is_some_and(bot_domain::LifecycleCandidate::is_internally_consistent),
                "{strategy_id} emitted an inconsistent lifecycle"
            );
        }

        let mut market = fixture_market(Asset::Btc, 99);
        let mut runtime = ProductionDesktopRuntime::new(
            "btc-latency-rescue",
            "row17-official-reference-gate",
            1_000,
            0.0,
        )
        .expect("production desktop runtime");
        for step in 0..24_u64 {
            advance_fixture(&mut market, step);
            runtime
                .evaluate(runtime_input(&market))
                .expect("production warmup");
            if runtime.required_ready() {
                break;
            }
        }
        assert!(runtime.required_ready());
        market.now_ns = market.now_ns.saturating_add(50_000_000);
        let reference = market
            .sources
            .get_mut("settlement-reference-state")
            .expect("reference fixture");
        reference.version = reference.version.saturating_add(1);
        reference.received_at_ns = market.now_ns;
        reference.value = SourceValue::Reference {
            value: market.reference_value.expect("reference value"),
            official: false,
            window_average: None,
            window_count: None,
        };
        market.reference_official = false;
        market.version = market.version.saturating_add(1);
        let decision = runtime
            .evaluate(runtime_input(&market))
            .expect("provisional truth fails closed without crashing");
        assert_eq!(decision.side, TargetSide::Flat);
        assert!(!runtime.required_ready());
    }

    #[test]
    fn closing_reconciled_private_truth_reaches_the_real_execution_boundary() {
        let mut market = fixture_market(Asset::Btc, 101);
        let mut runtime = ProductionDesktopRuntime::new(
            "btc-latency-rescue",
            "closing-private-reconciliation",
            1_000,
            0.0,
        )
        .expect("production desktop runtime");

        for step in 0..24_u64 {
            advance_fixture(&mut market, step);
            runtime
                .evaluate(runtime_input(&market))
                .expect("production warmup");
            if runtime.required_ready() {
                break;
            }
        }
        assert!(runtime.required_ready());

        advance_fixture(&mut market, 100);
        let mut reconciling = runtime_input(&market);
        reconciling.private_ready = false;
        let unavailable = runtime
            .evaluate(reconciling)
            .expect("private truth invalidates without crashing");
        assert_eq!(unavailable.side, TargetSide::Flat);
        assert!(!runtime.required_ready());

        advance_fixture(&mut market, 101);
        let mut closing = runtime_input(&market);
        closing.closing = true;
        let decision = runtime
            .evaluate(closing)
            .expect("reconciled close cut evaluates");

        assert_eq!(decision.side, TargetSide::Flat);
        assert!(decision.reason.contains("real exchange close boundary"));
        assert!(runtime.required_ready());
        assert!(!runtime.preserve_owned_on_flat());
    }

    fn runtime_input(market: &CausalMarketState) -> ProductionRuntimeInput<'_> {
        ProductionRuntimeInput {
            market,
            target_allocation: MoneyMicros::from_raw(1_000_000),
            available_balance: market.account.available_balance,
            fees: FeeSchedule::default(),
            maker_fees: kalshi_runtime::LiquidityFeeSchedule::default().maker,
            max_quantity: QuantityCenticontracts::from_raw(10_000),
            price_tick: PriceMicros::from_raw(10_000),
            price_ranges: None,
            contract_generation: 1,
            private_ready: true,
            private_reduction_ready: true,
            closing: false,
            quantity_rounding: bot_domain::QuantityRounding::Nearest,
        }
    }

    fn fixture_market(asset: Asset, seed: u64) -> CausalMarketState {
        let now_ns = 10_000_000_000_u64.saturating_add(seed.saturating_mul(10_000_000));
        let mut market = CausalMarketState::empty(asset, now_ns);
        market.active_ticker = Some(format!("{}-ROW17-{seed}", asset.series()));
        market.open_time_ms = Some(
            i64::try_from(now_ns / 1_000_000)
                .unwrap_or(i64::MAX)
                .saturating_sub(1_000),
        );
        market.close_time_ms = Some(
            i64::try_from(now_ns / 1_000_000)
                .unwrap_or(i64::MAX)
                .saturating_add(900_000),
        );
        market.strike = Some(asset_price(asset));
        market.quantity_step = QuantityCenticontracts::from_raw(1);
        market.wall_time_ms = 1_800_000_000_000;
        market.account.available_balance = MoneyMicros::from_raw(100_000_000);
        market.account.portfolio_value = MoneyMicros::from_raw(100_000_000);
        market
    }

    fn advance_fixture(market: &mut CausalMarketState, step: u64) {
        market.now_ns = market.now_ns.saturating_add(50_000_000);
        market.wall_time_ms = market.wall_time_ms.saturating_add(50);
        let version = step.saturating_add(1);
        let baseline = asset_price(market.asset);
        let direction = if step.is_multiple_of(2) { 1.0 } else { -1.0 };
        let moved = baseline * (1.0 + direction * (step as f64 + 1.0) * 0.000_01);
        publish_spot(market, "coinbase-spot", moved, version);
        publish_spot(market, "kraken-spot", moved * 1.000_001, version);
        publish_reference(market, moved, version, true);
        publish_book(market, version, step);
        if market.asset == Asset::Sol {
            publish_rpc(market, version, step);
        }
    }

    fn publish_spot(market: &mut CausalMarketState, source_id: &str, price: f64, version: u64) {
        market.publish(SourceSnapshot {
            source_id: source_id.to_owned(),
            asset: market.asset,
            family: SourceFamily::Spot,
            source_time_ms: None,
            received_at_ns: market.now_ns,
            version,
            status: SourceStatus::Ready,
            value: SourceValue::Spot {
                price,
                bid: Some(price * 0.999_999),
                ask: Some(price * 1.000_001),
                signed_flow: if version.is_multiple_of(2) { -0.1 } else { 0.1 },
            },
        });
    }

    fn publish_reference(market: &mut CausalMarketState, value: f64, version: u64, official: bool) {
        market.publish(SourceSnapshot {
            source_id: "settlement-reference-state".to_owned(),
            asset: market.asset,
            family: SourceFamily::OfficialReference,
            source_time_ms: None,
            received_at_ns: market.now_ns,
            version,
            status: SourceStatus::Ready,
            value: SourceValue::Reference {
                value,
                official,
                window_average: None,
                window_count: None,
            },
        });
    }

    fn publish_book(market: &mut CausalMarketState, version: u64, step: u64) {
        let mut book = ExecutableBook::default();
        let yes_bid = PriceMicros::from_raw(390_000 + i64::try_from(step % 3).unwrap_or(0) * 5_000);
        let no_bid = PriceMicros::from_raw(390_000 - i64::try_from(step % 3).unwrap_or(0) * 5_000);
        book.set_bid(
            Outcome::Yes,
            yes_bid,
            QuantityCenticontracts::from_raw(10_000),
        )
        .expect("YES fixture bid");
        book.set_bid(
            Outcome::No,
            no_bid,
            QuantityCenticontracts::from_raw(10_000),
        )
        .expect("NO fixture bid");
        market.publish(SourceSnapshot {
            source_id: "kalshi-active-market".to_owned(),
            asset: market.asset,
            family: SourceFamily::Kalshi,
            source_time_ms: None,
            received_at_ns: market.now_ns,
            version,
            status: SourceStatus::Ready,
            value: SourceValue::KalshiBook { book },
        });
    }

    fn publish_rpc(market: &mut CausalMarketState, version: u64, step: u64) {
        let processed_slot = 10_000_u64.saturating_add(step.saturating_mul(3));
        market.publish(SourceSnapshot {
            source_id: "solana-mainnet-rpc".to_owned(),
            asset: Asset::Sol,
            family: SourceFamily::SolanaRpc,
            source_time_ms: None,
            received_at_ns: market.now_ns,
            version,
            status: SourceStatus::Ready,
            value: SourceValue::Rpc {
                processed_slot,
                confirmed_slot: processed_slot.saturating_sub(1),
                finalized_slot: processed_slot.saturating_sub(2),
                commitment: 0.99,
                fork_epoch: step / 10,
            },
        });
    }

    const fn asset_price(asset: Asset) -> f64 {
        match asset {
            Asset::Btc => 100_000.0,
            Asset::Doge => 0.1,
            Asset::Sol => 150.0,
        }
    }
}

#[cfg(test)]
mod funded_observation_regressions {
    use super::{
        ProductionDesktopRuntime, entry_time_in_force,
        open_increasing_order_ids_requiring_reconcile,
    };
    use bot_domain::{
        Ambiguity, Asset, CausalMarketState, EntryTimeInForce, LifecycleExitBasis, LifecycleKind,
        MoneyMicros, OrderAction, OrderStatus, Outcome, OwnedLifecycle, OwnedOrder, PriceMicros,
        QuantityCenticontracts, SourceFamily, SourceSnapshot, SourceStatus, SourceValue,
        TargetSide,
    };

    #[test]
    fn declared_ordered_btc_trade_burst_reaches_profile_queue_without_coalescing() {
        let mut runtime =
            ProductionDesktopRuntime::new("btc-incremental-state", "account", 1_000, 0.0).unwrap();
        let mut market = CausalMarketState::empty(Asset::Btc, 10_000_000_000);
        market.active_ticker = Some("KXBTC15M-ORDERED-PROOF".to_owned());
        market.strike = Some(100_000.0);
        market.close_time_ms = Some(10_900_000);

        for version in 1..=3 {
            let source = SourceSnapshot {
                source_id: "btc-mesh/coinbase-btcusd-trades/ws-00".to_owned(),
                asset: Asset::Btc,
                family: SourceFamily::Spot,
                source_time_ms: None,
                received_at_ns: market.now_ns.saturating_add(version),
                version,
                status: SourceStatus::Ready,
                value: SourceValue::Spot {
                    price: 100_000.0 + version as f64,
                    bid: None,
                    ask: None,
                    signed_flow: if version.is_multiple_of(2) {
                        -0.25
                    } else {
                        0.5
                    },
                },
            };
            assert!(
                runtime
                    .admit_ordered_public(
                        &market,
                        &source,
                        PriceMicros::from_raw(10_000),
                        1,
                        market.now_ns.saturating_add(100 + version),
                    )
                    .unwrap()
            );
        }

        assert_eq!(
            runtime
                .runtime
                .as_ref()
                .expect("legacy runtime fixture")
                .data_plane()
                .retained_ordered_events(),
            3
        );
        assert_eq!(runtime.lanes["B30"].sequence, 3);
    }

    // These frozen-runtime regressions described the superseded selected-three
    // forecast route. Keep their text as historical evidence, but remove them
    // from compilation and execution now that the selected bots have one
    // structural controller authority.
    #[cfg(any())]
    #[test]
    fn selected_three_expected_owned_gtc_entry_reconciles_ready_but_extra_increase_requires_cancel()
    {
        for (strategy_id, asset) in [
            ("btc-latency-rescue", Asset::Btc),
            ("doge-aggressive-extremum", Asset::Doge),
            ("sol-flow-exhaustion", Asset::Sol),
        ] {
            let mut runtime =
                ProductionDesktopRuntime::new(strategy_id, "account", 1_000, 0.0).unwrap();
            let mut market = CausalMarketState::empty(asset, 1_000);
            let ticker = format!("{}-EXPECTED-GTC", asset.series());
            market.active_ticker = Some(ticker.clone());
            market.wall_time_ms = 10_000;
            market.account.available_balance = MoneyMicros::from_decimal("20.00").unwrap();
            market.account.portfolio_value = MoneyMicros::from_decimal("0.70").unwrap();

            runtime
                .synchronize_private(&market, true, 100)
                .expect("initial Flat private snapshot");
            assert!(
                runtime
                    .runtime
                    .data_plane()
                    .private_readiness()
                    .allows_increase()
            );
            runtime
                .synchronize_private(&market, false, 200)
                .expect("private event temporarily invalidates the canonical snapshot");
            assert!(
                !runtime
                    .runtime
                    .data_plane()
                    .private_readiness()
                    .allows_increase()
            );

            let quantity = QuantityCenticontracts::from_decimal("0.22").unwrap();
            market.account.owned_lifecycle = Some(OwnedLifecycle {
                candidate_id: format!("{strategy_id}:expected-entry"),
                structural_identity: None,
                kind: LifecycleKind::CatchUp,
                exit_basis: LifecycleExitBasis::FutureExecutableBid,
                side: TargetSide::No,
                quantity,
                entry_time_in_force: EntryTimeInForce::GoodTillCanceled,
                entry_debit: MoneyMicros::from_decimal("0.10").unwrap(),
                entry_average_price: PriceMicros::from_decimal("0.46").unwrap(),
                entry_notional: MoneyMicros::from_decimal("0.10").unwrap(),
                entry_fee: MoneyMicros::ZERO,
                entry_rebate: MoneyMicros::ZERO,
                entry_balance_rounding_cost: MoneyMicros::ZERO,
                private_revision: 0,
                peak_executable_bid: PriceMicros::ZERO,
                peak_liquidation_proceeds: MoneyMicros::ZERO,
                origin_liquidation_notional: MoneyMicros::ZERO,
                peak_liquidation_notional: MoneyMicros::ZERO,
                owned_leg_has_progressed: false,
                deadline_ms: 70_000,
                predicted_exit_average_price: PriceMicros::from_decimal("0.52").unwrap(),
            });
            let expected = OwnedOrder {
                bot_id: strategy_id.to_owned(),
                client_order_id: format!("{strategy_id}-expected"),
                exchange_order_id: Some(format!("exchange-{strategy_id}-expected")),
                market_ticker: ticker,
                outcome: Outcome::No,
                action: OrderAction::Buy,
                price: PriceMicros::from_decimal("0.46").unwrap(),
                requested_quantity: quantity,
                filled_quantity: QuantityCenticontracts::ZERO,
                remaining_quantity: quantity,
                status: OrderStatus::Open,
                ambiguity: Ambiguity::None,
                intent_version: 1,
            };
            market.account.owned_orders = vec![expected.clone()];

            assert!(open_increasing_order_ids_requiring_reconcile(&market).is_empty());
            runtime
                .synchronize_private(&market, true, 300)
                .expect("the exact current lifecycle order is authoritative private truth");
            assert!(
                runtime
                    .runtime
                    .data_plane()
                    .private_readiness()
                    .allows_increase()
            );
            assert!(!runtime.private_cancel_required);

            let mut extra = expected;
            extra.client_order_id = format!("{strategy_id}-extra");
            extra.exchange_order_id = Some(format!("exchange-{strategy_id}-extra"));
            extra.intent_version = 2;
            market.account.owned_orders.push(extra);
            let unsafe_ids = open_increasing_order_ids_requiring_reconcile(&market);
            assert_eq!(unsafe_ids.len(), 2);

            runtime
                .synchronize_private(&market, true, 400)
                .expect("extra increasing order remains a cancel-and-reconcile condition");
            assert!(
                !runtime
                    .runtime
                    .data_plane()
                    .private_readiness()
                    .allows_increase()
            );
            assert!(runtime.private_cancel_required);
        }
    }

    #[cfg(any())]
    #[test]
    fn btc_latency_live_evaluation_uses_the_qualified_bounded_cadence() {
        let mut runtime =
            ProductionDesktopRuntime::new("btc-latency-rescue", "account", 1_000, 0.0).unwrap();
        assert!(runtime.evaluation_due(1));
        runtime.last_cut_ns = 10_000;
        assert!(!runtime.evaluation_due(10_000 + BTC_LATENCY_EVALUATION_INTERVAL_NS - 1));
        assert!(runtime.evaluation_due(10_000 + BTC_LATENCY_EVALUATION_INTERVAL_NS));

        let mut other =
            ProductionDesktopRuntime::new("btc-incremental-state", "account", 1_000, 0.0).unwrap();
        other.last_cut_ns = u64::MAX;
        assert!(other.evaluation_due(1));
    }

    #[cfg(any())]
    #[test]
    fn selected_three_btc_warmup_covers_the_complete_longest_endpoint_window() {
        let longest_scale_ns = (strategies::production::LATENCY_SCALES_SECONDS
            .into_iter()
            .fold(0.0_f64, f64::max)
            * 1e9) as u64;
        assert!(BTC_LATENCY_HISTORY_WARMUP_NS >= longest_scale_ns);
    }

    #[cfg(any())]
    #[test]
    fn selected_three_btc_scheduled_refresh_reaches_due_before_the_profile_stale_boundary() {
        let profile_stale_ns = 1_000_u64 * 1_000_000;
        let mut runtime =
            ProductionDesktopRuntime::new("btc-latency-rescue", "account", 1_000, 0.0).unwrap();
        runtime.last_cut_ns = 50_000;

        assert!(BTC_LATENCY_EVALUATION_INTERVAL_NS <= profile_stale_ns);
        assert!(runtime.evaluation_due(runtime.last_cut_ns + profile_stale_ns));
    }

    #[cfg(any())]
    #[test]
    fn selected_three_tunable_quantity_is_not_clamped_to_the_legacy_hundred_contract_model() {
        assert_eq!(bounded_lifecycle_depth(424_654), 424_654);
        assert_eq!(bounded_lifecycle_depth(53), 53);
    }

    #[cfg(any())]
    #[test]
    fn selected_three_resting_entry_uses_maker_metadata_and_crossing_entry_uses_taker_metadata() {
        let price = PriceMicros::from_decimal("0.49").unwrap();
        let ask = PriceMicros::from_decimal("0.50").unwrap();
        let quantity = QuantityCenticontracts::from_decimal("1.00").unwrap();
        let taker = FeeSchedule::default();
        let maker = LiquidityFeeSchedule::default().maker;

        let resting = estimate_taker_fee(
            price,
            quantity,
            entry_fee_schedule(price, ask, taker, maker),
        );
        let crossing =
            estimate_taker_fee(ask, quantity, entry_fee_schedule(ask, ask, taker, maker));

        assert_eq!(resting.raw(), 0);
        assert_eq!(crossing.to_decimal(), "0.0175");
    }

    #[cfg(any())]
    #[test]
    fn selected_three_resting_runtime_sizes_with_the_same_maker_schedule_as_the_owner() {
        let price = PriceMicros::from_decimal("0.49").unwrap();
        let ask = PriceMicros::from_decimal("0.50").unwrap();
        let taker = FeeSchedule::default();
        let maker = LiquidityFeeSchedule::default().maker;
        let sizing = size_selected_entry(
            MoneyMicros::from_decimal("0.49").unwrap(),
            MoneyMicros::from_decimal("0.49").unwrap(),
            price,
            ask,
            QuantityCenticontracts::from_decimal("0.01").unwrap(),
            QuantityCenticontracts::from_decimal("1.00").unwrap(),
            taker,
            maker,
            QuantityRounding::Nearest,
        );

        assert_eq!(sizing.quantity.to_decimal(), "1");
        assert_eq!(sizing.estimated_fee.raw(), 0);
        assert_eq!(sizing.estimated_debit.to_decimal(), "0.49");
        assert!(!sizing.constrained_by_available_balance);
    }

    #[cfg(any())]
    #[test]
    fn selected_three_post_exit_reentry_uses_observable_signal_reset_without_time_gate() {
        for strategy_id in [
            "btc-latency-rescue",
            "doge-aggressive-extremum",
            "sol-flow-exhaustion",
        ] {
            let mut runtime =
                ProductionDesktopRuntime::new(strategy_id, "account", 1_000, 0.0).unwrap();
            runtime.arm_reentry_after_exit(TargetSide::Yes);
            let reset = LifecycleCandidatePreview {
                reason: DecisionReason::CostsToFlat,
                selected_candidate: None,
                best_candidate: None,
                optional_decay_factor: 1.0,
            };

            assert!(runtime.reentry_block_reason(&reset).is_none());
        }
        assert!(executable_market_truth_invalid(
            market_data::Engine::BtcLatencyRescue,
            &["B12"]
        ));
        assert!(!executable_market_truth_invalid(
            market_data::Engine::BtcLatencyRescue,
            &["B38"]
        ));
    }

    #[cfg(any())]
    #[test]
    fn selected_three_identifies_only_private_truth_warming_without_masking_public_loss() {
        let mut runtime =
            ProductionDesktopRuntime::new("sol-flow-exhaustion", "account", 1_000, 0.0).unwrap();
        runtime.last_evaluation = Some(EngineEvaluation {
            engine: market_data::Engine::SolFlowExhaustion,
            contract_generation: 1,
            target_generation: 1,
            cut_ns: 1,
            readiness: IncreaseReadiness::InvalidMandatoryTruth,
            invalid_contracts: vec!["SL22"],
            intermediates: Vec::new(),
            forecast_values: Vec::new(),
            forecast_digest: [0; 32],
            candidate_digest: [0; 32],
        });
        assert!(runtime.private_truth_only_warming());

        runtime
            .last_evaluation
            .as_mut()
            .unwrap()
            .invalid_contracts
            .push("SL21");
        assert!(!runtime.private_truth_only_warming());
    }

    #[cfg(any())]
    #[test]
    fn selected_three_owned_exit_is_event_driven_and_profit_rollover_is_exact_costed() {
        let candidate = |side| SelectedLifecycleCandidate {
            lifecycle: LifecycleClass::CatchUp,
            side,
            horizon_ns: 30_000_000_000,
            fixed_expiry_ns: None,
            probability: 0.60,
            entry_limit_micros: 250_000,
            future_value_micros: 350_000,
            uncertainty_per_contract_micros: 10_000,
            quantity_centis: 40,
            expected_net_picos: 1,
            expected_net_micros: 1,
            source_terminal_index: 0,
            provenance_digest: [1; 32],
        };
        let no_signal = LifecycleCandidatePreview {
            reason: DecisionReason::CostsToFlat,
            selected_candidate: None,
            best_candidate: None,
            optional_decay_factor: 1.0,
        };
        let same_side = LifecycleCandidatePreview {
            reason: DecisionReason::Candidate,
            selected_candidate: Some(candidate(Side::Yes)),
            best_candidate: Some(candidate(Side::Yes)),
            optional_decay_factor: 1.0,
        };
        let opposite_side = LifecycleCandidatePreview {
            reason: DecisionReason::Candidate,
            selected_candidate: Some(candidate(Side::No)),
            best_candidate: Some(candidate(Side::No)),
            optional_decay_factor: 1.0,
        };
        let raw_opposite_turn = LifecycleCandidatePreview {
            reason: DecisionReason::CostsToFlat,
            selected_candidate: None,
            best_candidate: Some(candidate(Side::No)),
            optional_decay_factor: 1.0,
        };
        assert_eq!(
            owned_signal_disposition(&no_signal, TargetSide::Yes),
            OwnedSignalDisposition::HoldOwnedTarget
        );
        assert_eq!(
            owned_signal_disposition(&same_side, TargetSide::Yes),
            OwnedSignalDisposition::HoldOwnedTarget
        );
        assert_eq!(
            owned_signal_disposition(&opposite_side, TargetSide::Yes),
            OwnedSignalDisposition::ExitForOppositeCandidate
        );
        assert_eq!(
            owned_signal_disposition(&raw_opposite_turn, TargetSide::Yes),
            OwnedSignalDisposition::ExitForCausalOppositeTurn
        );

        for (strategy_id, asset) in [
            ("btc-latency-rescue", Asset::Btc),
            ("doge-aggressive-extremum", Asset::Doge),
            ("sol-flow-exhaustion", Asset::Sol),
        ] {
            let mut market = CausalMarketState::empty(asset, 1);
            market.version = 11;
            market.wall_time_ms = 100_000;
            let input = ProductionRuntimeInput {
                market: &market,
                target_allocation: MoneyMicros::from_decimal("0.10").unwrap(),
                available_balance: MoneyMicros::from_decimal("10.00").unwrap(),
                fees: FeeSchedule::default(),
                maker_fees: LiquidityFeeSchedule::default().maker,
                max_quantity: QuantityCenticontracts::from_decimal("10.00").unwrap(),
                price_tick: PriceMicros::from_decimal("0.01").unwrap(),
                price_ranges: None,
                contract_generation: 1,
                private_ready: true,
                private_reduction_ready: true,
                closing: false,
                quantity_rounding: QuantityRounding::Nearest,
            };
            let mut book = ExecutableBookView {
                yes_bid: PriceMicros::from_decimal("0.24").unwrap(),
                yes_ask: PriceMicros::from_decimal("0.25").unwrap(),
                no_bid: PriceMicros::from_decimal("0.75").unwrap(),
                no_ask: PriceMicros::from_decimal("0.76").unwrap(),
                yes_bid_quantity_centis: 10_000,
                yes_ask_quantity_centis: 10_000,
                no_bid_quantity_centis: 10_000,
                no_ask_quantity_centis: 10_000,
                visible_depth_centis: 10_000,
                version: 12,
            };
            let quantity = QuantityCenticontracts::from_decimal("0.40").unwrap();
            let owned = OwnedLifecycle {
                candidate_id: format!("{strategy_id}-owned-low"),
                structural_identity: None,
                kind: LifecycleKind::CatchUp,
                exit_basis: LifecycleExitBasis::FutureExecutableBid,
                side: TargetSide::Yes,
                quantity,
                entry_time_in_force: EntryTimeInForce::ImmediateOrCancel,
                entry_debit: MoneyMicros::from_decimal("0.10").unwrap(),
                entry_average_price: PriceMicros::from_decimal("0.10").unwrap(),
                entry_notional: MoneyMicros::from_decimal("0.10").unwrap(),
                entry_fee: MoneyMicros::ZERO,
                entry_rebate: MoneyMicros::ZERO,
                entry_balance_rounding_cost: MoneyMicros::ZERO,
                private_revision: 0,
                peak_executable_bid: PriceMicros::from_decimal("0.24").unwrap(),
                peak_liquidation_proceeds: MoneyMicros::ZERO,
                origin_liquidation_notional: MoneyMicros::ZERO,
                peak_liquidation_notional: MoneyMicros::ZERO,
                owned_leg_has_progressed: false,
                deadline_ms: 31_000,
                predicted_exit_average_price: PriceMicros::from_decimal("0.50").unwrap(),
            };
            assert!(owned.deadline_ms < market.wall_time_ms);
            let target = bot_domain::TargetDecision::flat_at_owned_limit(
                market.version,
                input.target_allocation,
                quantity,
                owned.predicted_exit_average_price,
                "event-driven owned target",
            );
            assert!(target.is_owned_limit_exit());
            assert_eq!(
                target.preferred_price,
                Some(owned.predicted_exit_average_price)
            );

            let mut rolled = owned.clone();
            rolled.peak_executable_bid = PriceMicros::from_decimal("0.45").unwrap();
            book.yes_bid = PriceMicros::from_decimal("0.40").unwrap();
            let rollover =
                super::owned_profitable_rollover(input, &book, TargetSide::Yes, quantity, &rolled)
                    .expect("a retreat from an exact profitable high-water mark exits");
            assert!(rollover.peak_proceeds > rolled.entry_debit);
            assert_eq!(rollover.current_bid, book.yes_bid);
        }
    }

    #[test]
    fn btc_doge_sol_live_ask_is_ioc_while_a_true_passive_bid_remains_g_t_c() {
        for ask in ["0.21", "0.47", "0.80"] {
            let ask = PriceMicros::from_decimal(ask).unwrap();
            assert_eq!(
                entry_time_in_force(ask, ask),
                EntryTimeInForce::ImmediateOrCancel
            );
            assert_eq!(
                entry_time_in_force(PriceMicros::from_raw(ask.raw() - 1), ask),
                EntryTimeInForce::GoodTillCanceled
            );
        }
    }

    #[test]
    fn btc_doge_sol_ioc_entry_cannot_be_exempted_as_a_resting_private_order() {
        for (strategy_id, asset) in [
            ("btc-latency-rescue", Asset::Btc),
            ("doge-aggressive-extremum", Asset::Doge),
            ("sol-flow-exhaustion", Asset::Sol),
        ] {
            let ticker = format!("{strategy_id}-active");
            let quantity = QuantityCenticontracts::from_decimal("0.40").unwrap();
            let mut market = CausalMarketState::empty(asset, 1);
            market.active_ticker = Some(ticker.clone());
            market.account.owned_lifecycle = Some(OwnedLifecycle {
                candidate_id: format!("{strategy_id}-ioc"),
                structural_identity: None,
                kind: LifecycleKind::CatchUp,
                exit_basis: LifecycleExitBasis::FutureExecutableBid,
                side: TargetSide::Yes,
                quantity,
                entry_time_in_force: EntryTimeInForce::ImmediateOrCancel,
                entry_debit: MoneyMicros::from_decimal("0.10").unwrap(),
                entry_average_price: PriceMicros::from_decimal("0.25").unwrap(),
                entry_notional: MoneyMicros::from_decimal("0.10").unwrap(),
                entry_fee: MoneyMicros::ZERO,
                entry_rebate: MoneyMicros::ZERO,
                entry_balance_rounding_cost: MoneyMicros::ZERO,
                private_revision: 0,
                peak_executable_bid: PriceMicros::ZERO,
                peak_liquidation_proceeds: MoneyMicros::ZERO,
                origin_liquidation_notional: MoneyMicros::ZERO,
                peak_liquidation_notional: MoneyMicros::ZERO,
                owned_leg_has_progressed: false,
                deadline_ms: 30_000,
                predicted_exit_average_price: PriceMicros::from_decimal("0.40").unwrap(),
            });
            market.account.owned_orders = vec![OwnedOrder {
                bot_id: strategy_id.to_owned(),
                client_order_id: format!("{strategy_id}-ioc-order"),
                exchange_order_id: Some(format!("{strategy_id}-ioc-exchange")),
                market_ticker: ticker,
                outcome: Outcome::Yes,
                action: OrderAction::Buy,
                price: PriceMicros::from_decimal("0.25").unwrap(),
                requested_quantity: quantity,
                filled_quantity: QuantityCenticontracts::ZERO,
                remaining_quantity: quantity,
                status: OrderStatus::Open,
                ambiguity: Ambiguity::None,
                intent_version: 1,
            }];

            assert_eq!(
                open_increasing_order_ids_requiring_reconcile(&market),
                vec![format!("{strategy_id}-ioc-order")]
            );
        }
    }
}

#[cfg(test)]
mod selected_three_replacement_proofs {
    use super::{ProductionDesktopRuntime, ProductionRuntimeInput, contract_descriptor};
    use bot_domain::{
        Asset, CausalMarketState, EntryTimeInForce, ExecutableBook, LifecycleExitBasis,
        MoneyMicros, Outcome, PriceMicros, QuantityCenticontracts, QuantityRounding, SourceFamily,
        SourceSnapshot, SourceStatus, SourceValue, StructuralEntryBasis, TargetSide,
        TradeAggressor,
    };
    use kalshi_runtime::{FeeSchedule, LiquidityFeeSchedule};
    use strategies::executable_leg::{
        ExecutableLegController, LegAction, LegMetrics, LegPhase, LegTransition, SideBookState,
    };

    const SELECTED: [(&str, Asset); 3] = [
        ("btc-latency-rescue", Asset::Btc),
        ("doge-aggressive-extremum", Asset::Doge),
        ("sol-flow-exhaustion", Asset::Sol),
    ];

    fn price(cents: i64) -> PriceMicros {
        PriceMicros::from_raw(cents.saturating_mul(10_000))
    }

    fn quantity(contracts: i64) -> QuantityCenticontracts {
        QuantityCenticontracts::from_raw(contracts.saturating_mul(100))
    }

    const fn target_side(outcome: Outcome) -> TargetSide {
        match outcome {
            Outcome::Yes => TargetSide::Yes,
            Outcome::No => TargetSide::No,
        }
    }

    fn exact_market(asset: Asset) -> CausalMarketState {
        let now_ns = 5_000_000_000;
        let mut market = CausalMarketState::empty(asset, now_ns);
        market.active_ticker = Some(format!("{}-REPLACEMENT-PROOF", asset.series()));
        market.open_time_ms = Some(4_000);
        market.close_time_ms = Some(6_000);
        market.wall_time_ms = 1_900_000_000_000;
        market.strike = Some(match asset {
            Asset::Btc => 100_000.0,
            Asset::Doge => 0.1,
            Asset::Sol => 150.0,
        });
        market.reference_value = market.strike;
        market.reference_official = true;
        market.quantity_step = QuantityCenticontracts::from_raw(1);
        market.fractional_trading_enabled = true;
        market.account.available_balance = MoneyMicros::from_decimal("10.00").unwrap();

        let mut book = ExecutableBook::default();
        book.set_bid(Outcome::Yes, price(19), quantity(20)).unwrap();
        book.set_bid(Outcome::No, price(80), quantity(20)).unwrap();
        book.version = 1;
        market.publish(SourceSnapshot {
            source_id: "kalshi-active-market".to_owned(),
            asset,
            family: SourceFamily::Kalshi,
            source_time_ms: None,
            received_at_ns: now_ns,
            version: 1,
            status: SourceStatus::Ready,
            value: SourceValue::KalshiBook { book },
        });
        market.publish(SourceSnapshot {
            source_id: "settlement-reference-state".to_owned(),
            asset,
            family: SourceFamily::OfficialReference,
            source_time_ms: Some(1_900_000_000_000),
            received_at_ns: now_ns,
            version: 1,
            status: SourceStatus::Ready,
            value: SourceValue::Reference {
                value: market.strike.unwrap(),
                official: true,
                window_average: market.strike,
                window_count: Some(1),
            },
        });
        market
    }

    fn entry_transition(asset: Asset, side: Outcome) -> LegTransition {
        LegTransition {
            asset,
            contract_generation: 1,
            causal_cut_ns: 5_000_000_001,
            book_version: 1,
            leg_id: 2,
            transition_id: 3,
            prior_phase: LegPhase::Quiet,
            phase: LegPhase::Ignition,
            action: LegAction::Enter,
            side: Some(side),
            entry_basis: StructuralEntryBasis::KalshiLocal,
            urgency: 1.0,
            book: Some(SideBookState::default()),
            metrics: LegMetrics::default(),
            causes: vec!["strategy_transition:enter_emerging_leg".to_owned()],
        }
    }

    fn runtime_input(market: &CausalMarketState) -> ProductionRuntimeInput<'_> {
        ProductionRuntimeInput {
            market,
            target_allocation: MoneyMicros::from_decimal("0.10").unwrap(),
            available_balance: market.account.available_balance,
            fees: FeeSchedule::default(),
            maker_fees: LiquidityFeeSchedule::default().maker,
            max_quantity: quantity(100),
            price_tick: price(1),
            price_ranges: None,
            contract_generation: 1,
            private_ready: true,
            private_reduction_ready: true,
            closing: false,
            quantity_rounding: QuantityRounding::Nearest,
        }
    }

    #[test]
    fn selected_three_replacement_authority_descriptor_and_exact_economics_are_single_sourced() {
        let mut controller_type = None;
        for (strategy_id, asset) in SELECTED {
            assert!(ProductionDesktopRuntime::new(strategy_id, "proof-account", 1, 0.01,).is_err());
            let mut runtime =
                ProductionDesktopRuntime::new(strategy_id, "proof-account", 1, 0.0).unwrap();
            assert!(runtime.uses_selected_leg_controller());
            assert!(runtime.runtime.is_none());
            assert!(runtime.lifecycle.is_none());
            assert!(runtime.expected_contract_ids.is_empty());
            assert_eq!(runtime.asset(), asset);

            let selected = runtime.selected_leg.as_ref().unwrap();
            let current_type = std::any::type_name_of_val(selected);
            assert!(current_type.ends_with("ExecutableLegController"));
            assert_eq!(*controller_type.get_or_insert(current_type), current_type);

            let descriptor = strategies::mechanism_descriptor(strategy_id).unwrap();
            let identity = strategies::executable_leg::mechanism_identity(strategy_id).unwrap();
            assert_eq!(
                (descriptor.name, descriptor.form, descriptor.description),
                identity
            );
            assert!(!descriptor.description.contains("future bid forecast"));
            assert!(descriptor.description.contains("Kalshi"));
            if strategy_id == "doge-aggressive-extremum" {
                assert!(
                    descriptor
                        .description
                        .contains("archival and qualification-only")
                );
                assert!(
                    descriptor
                        .description
                        .contains("no production order authority")
                );
            }

            let market = exact_market(asset);
            for side in [Outcome::Yes, Outcome::No] {
                let transition = entry_transition(asset, side);
                let decision = runtime
                    .selected_leg_entry(runtime_input(&market), &transition)
                    .unwrap();
                assert_eq!(decision.side, target_side(side));
                assert_eq!(decision.requested_funds.to_decimal(), "0.1");
                assert!(
                    decision
                        .requested_quantity
                        .is_some_and(|value| !value.is_zero())
                );
                assert_eq!(decision.horizon_ms, 0);
                let candidate = decision.lifecycle.unwrap();
                assert_eq!(candidate.kind, bot_domain::LifecycleKind::SwingLeg);
                assert_eq!(
                    candidate.exit_basis,
                    LifecycleExitBasis::StructuralTransition
                );
                assert_eq!(
                    candidate.entry_time_in_force,
                    EntryTimeInForce::ImmediateOrCancel
                );
                assert_eq!(candidate.deadline_ms, 0);
                assert!(candidate.uncertainty_cost.is_zero());
                assert!(candidate.economic_margin_cost.is_zero());
                assert!(candidate.expected_net.raw() > 0);
                assert!(candidate.predicted_exit_average_price < PriceMicros::ONE);
            }

            // The calibration is not a worst-limit cap. A ten-cent target can
            // acquire 0.50 at 10 cents and 0.25 at 20 cents because the exact
            // walked debit is eleven cents after fees and cent rounding. It
            // must not be rejected by pretending all 0.75 contracts cost the
            // twenty-cent limit price.
            let mut walked_market = exact_market(asset);
            walked_market.account.available_balance = MoneyMicros::from_decimal("0.12").unwrap();
            let mut walked_book = ExecutableBook::default();
            walked_book
                .set_bid(Outcome::Yes, price(9), quantity(20))
                .unwrap();
            walked_book
                .set_bid(
                    Outcome::No,
                    price(90),
                    QuantityCenticontracts::from_decimal("0.50").unwrap(),
                )
                .unwrap();
            walked_book
                .set_bid(
                    Outcome::No,
                    price(80),
                    QuantityCenticontracts::from_decimal("0.25").unwrap(),
                )
                .unwrap();
            walked_book.version = 2;
            walked_market.publish(SourceSnapshot {
                source_id: "kalshi-active-market".to_owned(),
                asset,
                family: SourceFamily::Kalshi,
                source_time_ms: None,
                received_at_ns: walked_market.now_ns,
                version: 2,
                status: SourceStatus::Ready,
                value: SourceValue::KalshiBook { book: walked_book },
            });
            let walked = runtime
                .selected_leg_entry(
                    runtime_input(&walked_market),
                    &entry_transition(asset, Outcome::Yes),
                )
                .unwrap();
            assert_eq!(
                walked.requested_quantity,
                Some(QuantityCenticontracts::from_decimal("0.75").unwrap())
            );
            let walked_candidate = walked.lifecycle.unwrap();
            assert_eq!(walked_candidate.entry_limit_price, price(20));
            assert_eq!(
                walked_candidate.entry_notional,
                MoneyMicros::from_decimal("0.10").unwrap()
            );
            assert_eq!(
                walked_candidate.entry_notional
                    + walked_candidate.entry_fee
                    + walked_candidate.entry_balance_rounding_cost,
                MoneyMicros::from_decimal("0.11").unwrap()
            );

            let mut impossible_market = market;
            impossible_market.account.available_balance = MoneyMicros::ZERO;
            let impossible = runtime
                .selected_leg_entry(
                    runtime_input(&impossible_market),
                    &entry_transition(asset, Outcome::Yes),
                )
                .unwrap();
            assert_eq!(impossible.side, TargetSide::Flat);
            assert!(impossible.reason.starts_with("exact_execution:sizing"));

            let mut no_positive_exit_market = exact_market(asset);
            let mut terminal_book = ExecutableBook::default();
            terminal_book
                .set_bid(Outcome::Yes, price(1), quantity(20))
                .unwrap();
            terminal_book
                .set_bid(Outcome::No, price(1), quantity(20))
                .unwrap();
            terminal_book.version = 2;
            no_positive_exit_market.publish(SourceSnapshot {
                source_id: "kalshi-active-market".to_owned(),
                asset,
                family: SourceFamily::Kalshi,
                source_time_ms: None,
                received_at_ns: no_positive_exit_market.now_ns,
                version: 2,
                status: SourceStatus::Ready,
                value: SourceValue::KalshiBook {
                    book: terminal_book,
                },
            });
            let no_positive_exit = runtime
                .selected_leg_entry(
                    runtime_input(&no_positive_exit_market),
                    &entry_transition(asset, Outcome::Yes),
                )
                .unwrap();
            assert_eq!(no_positive_exit.side, TargetSide::Flat);
            assert!(
                no_positive_exit
                    .reason
                    .starts_with("exact_execution:no_legal_positive_net_exit")
            );
        }

        let legacy =
            ProductionDesktopRuntime::new("btc-incremental-state", "proof-account", 1_000, 0.0)
                .unwrap();
        assert!(!legacy.uses_selected_leg_controller());
        assert!(legacy.runtime.is_some());
    }

    #[test]
    fn selected_three_replacement_source_clock_and_feature_semantics_remain_distinct() {
        let mut market = exact_market(Asset::Btc);
        let descriptor = contract_descriptor(&market, price(1), 7).unwrap();
        assert_eq!(descriptor.opens_ns, 4_000_000_000);
        assert_eq!(descriptor.closes_ns, 6_000_000_000);
        assert!(descriptor.active);
        assert_eq!(descriptor.quantity_increment, 0.01);

        let mut controller = ExecutableLegController::new(Asset::Btc);
        let initial = controller.evaluate(&market, 1, None, price(1));
        assert!(initial.book.is_none());
        let yes_book = market.kalshi_book.best_wire_bid(Outcome::Yes).unwrap();
        let yes_ask = market.kalshi_book.best_wire_ask(Outcome::Yes).unwrap();
        assert_eq!(yes_book.price, price(19));
        assert_eq!(yes_ask.price, price(20));
        let no_book = market.kalshi_book.best_wire_bid(Outcome::No).unwrap();
        let no_ask = market.kalshi_book.best_wire_ask(Outcome::No).unwrap();
        assert_eq!(no_book.price, price(80));
        assert_eq!(no_ask.price, price(81));

        market.now_ns = market.now_ns.saturating_add(1_000_000);
        let kalshi_trade = SourceSnapshot {
            source_id: "kalshi-active-trade".to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Kalshi,
            source_time_ms: Some(1_900_000_000_001),
            received_at_ns: market.now_ns,
            version: 1,
            status: SourceStatus::Ready,
            value: SourceValue::KalshiTrade {
                trade_id: "clock-proof-kalshi-flow".to_owned(),
                outcome: Outcome::Yes,
                aggressor: TradeAggressor::Buy,
                price: price(20),
                quantity: quantity(2),
                sequence: Some(2),
            },
        };
        assert!(controller.observe_ordered(&market, &kalshi_trade, market.now_ns));
        market.publish(kalshi_trade);

        let source_id = "btc-mesh/coinbase-btcusd/ws-00";
        for (version, midpoint, bid_quantity, ask_quantity) in [
            (1, 100_000.0, 5.0, 12.0),
            (2, 100_020.0, 12.0, 5.0),
            (3, 100_050.0, 15.0, 4.0),
        ] {
            market.now_ns = market.now_ns.saturating_add(1_000_000);
            let snapshot = SourceSnapshot {
                source_id: source_id.to_owned(),
                asset: Asset::Btc,
                family: SourceFamily::Spot,
                source_time_ms: Some(2_000 + i64::try_from(version).unwrap()),
                received_at_ns: market.now_ns,
                version,
                status: SourceStatus::Ready,
                value: SourceValue::ExternalBook {
                    price: midpoint,
                    bid: Some(midpoint - 1.0),
                    ask: Some(midpoint + 1.0),
                    bid_quantity: Some(bid_quantity),
                    ask_quantity: Some(ask_quantity),
                },
            };
            assert!(controller.observe_ordered(&market, &snapshot, market.now_ns));
            market.publish(snapshot);
        }
        market.now_ns = market.now_ns.saturating_add(5_000_000);
        let price_only = controller.evaluate(&market, 1, None, price(1));
        assert!(price_only.metrics.kalshi_trade_flow > 0.0);
        assert!(price_only.metrics.external_impulse > 0.0);
        assert_eq!(price_only.metrics.external_trade_flow, 0.0);

        for (version, id) in [(4, "sell-1"), (5, "sell-2")] {
            market.now_ns = market.now_ns.saturating_add(1_000_000);
            let snapshot = SourceSnapshot {
                source_id: source_id.to_owned(),
                asset: Asset::Btc,
                family: SourceFamily::Spot,
                source_time_ms: Some(3_000 + i64::try_from(version).unwrap()),
                received_at_ns: market.now_ns,
                version,
                status: SourceStatus::Ready,
                value: SourceValue::ExternalTrade {
                    trade_id: id.to_owned(),
                    price: 100_050.0,
                    quantity: 2.0,
                    aggressor: TradeAggressor::Sell,
                },
            };
            assert!(controller.observe_ordered(&market, &snapshot, market.now_ns));
            market.publish(snapshot);
        }
        market.now_ns = market.now_ns.saturating_add(5_000_000);
        let separated = controller.evaluate(&market, 1, None, price(1));
        assert!(separated.metrics.external_impulse > 0.0);
        assert!(separated.metrics.external_trade_flow < 0.0);
        let provider = separated
            .metrics
            .provider_contributions
            .iter()
            .find(|provider| provider.source_id == source_id)
            .unwrap();
        assert!(provider.age_ms > 0);
        assert!(provider.source_time_ms.is_some());
        assert_eq!(provider.bid_quantity, Some(15.0));
        assert_eq!(provider.ask_quantity, Some(4.0));
        assert!(provider.normalized_impulse > 0.0);
        assert!(provider.genuine_trade_flow < 0.0);

        let reference_source = "btc-mesh/kalshi-cfbenchmarks-brti/ws-00";
        for (version, value) in [(1, 100_050.0), (2, 100_075.0)] {
            market.now_ns = market.now_ns.saturating_add(1_000_000);
            let snapshot = SourceSnapshot {
                source_id: reference_source.to_owned(),
                asset: Asset::Btc,
                family: SourceFamily::Kalshi,
                source_time_ms: Some(4_000 + i64::try_from(version).unwrap()),
                received_at_ns: market.now_ns,
                version,
                status: SourceStatus::Ready,
                value: SourceValue::ExternalBook {
                    price: value,
                    bid: None,
                    ask: None,
                    bid_quantity: None,
                    ask_quantity: None,
                },
            };
            assert!(controller.observe_ordered(&market, &snapshot, market.now_ns));
            market.publish(snapshot);
        }
        let with_supplemental_reference = controller.evaluate(&market, 1, None, price(1));
        assert!(
            with_supplemental_reference
                .metrics
                .provider_contributions
                .iter()
                .any(|provider| {
                    provider.source_id == reference_source && provider.normalized_impulse > 0.0
                })
        );
        assert!(
            !with_supplemental_reference
                .metrics
                .explicitly_non_authoritative_sources
                .iter()
                .any(|source| source == reference_source)
        );

        market.now_ns = market.now_ns.saturating_add(1_000_000);
        let recovered_epoch = SourceSnapshot {
            source_id: source_id.to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: Some(5_000),
            received_at_ns: market.now_ns,
            version: 1,
            status: SourceStatus::Ready,
            value: SourceValue::ExternalBook {
                price: 101_000.0,
                bid: Some(100_999.0),
                ask: Some(101_001.0),
                bid_quantity: Some(7.0),
                ask_quantity: Some(7.0),
            },
        };
        assert!(controller.observe_ordered(&market, &recovered_epoch, market.now_ns));
        let after_reconnect = controller.evaluate(&market, 1, None, price(1));
        let recovered_provider = after_reconnect
            .metrics
            .provider_contributions
            .iter()
            .find(|provider| provider.source_id == source_id)
            .unwrap();
        assert_eq!(recovered_provider.normalized_impulse, 0.0);
        assert_eq!(recovered_provider.genuine_trade_flow, 0.0);

        // A REST-style source can keep increasing its local version across an
        // outage. The receive gap itself must still begin a new epoch, or the
        // first recovered quote would manufacture a large directional lead.
        market.now_ns = market.now_ns.saturating_add(3_000_000_001);
        let recovered_after_stale_gap = SourceSnapshot {
            source_id: source_id.to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: Some(9_000),
            received_at_ns: market.now_ns,
            version: 2,
            status: SourceStatus::Ready,
            value: SourceValue::ExternalBook {
                price: 110_000.0,
                bid: Some(109_999.0),
                ask: Some(110_001.0),
                bid_quantity: Some(9.0),
                ask_quantity: Some(6.0),
            },
        };
        assert!(controller.observe_ordered(&market, &recovered_after_stale_gap, market.now_ns,));
        let mut live_book = market.sources["kalshi-active-market"].clone();
        live_book.received_at_ns = market.now_ns;
        live_book.version = live_book.version.saturating_add(1);
        market.publish(live_book);
        let after_stale_gap = controller.evaluate(&market, 1, None, price(1));
        let recovered_provider = after_stale_gap
            .metrics
            .provider_contributions
            .iter()
            .find(|provider| provider.source_id == source_id)
            .unwrap();
        assert_eq!(recovered_provider.normalized_impulse, 0.0);
        assert_eq!(recovered_provider.genuine_trade_flow, 0.0);

        market.now_ns = market.now_ns.saturating_add(1_000_000);
        market.publish(SourceSnapshot {
            source_id: source_id.to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: Some(9_001),
            received_at_ns: market.now_ns,
            version: 3,
            status: SourceStatus::Faulted,
            value: SourceValue::Heartbeat,
        });
        let faulted = controller.evaluate(&market, 1, None, price(1));
        assert!(
            !faulted
                .metrics
                .provider_contributions
                .iter()
                .any(|provider| provider.source_id == source_id)
        );

        market.now_ns = market.now_ns.saturating_add(1_000_000);
        let recovered_after_fault = SourceSnapshot {
            source_id: source_id.to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: Some(9_002),
            received_at_ns: market.now_ns,
            version: 4,
            status: SourceStatus::Ready,
            value: SourceValue::ExternalBook {
                price: 120_000.0,
                bid: Some(119_999.0),
                ask: Some(120_001.0),
                bid_quantity: Some(8.0),
                ask_quantity: Some(8.0),
            },
        };
        assert!(controller.observe_ordered(&market, &recovered_after_fault, market.now_ns,));
        market.publish(recovered_after_fault);
        let after_fault = controller.evaluate(&market, 1, None, price(1));
        let recovered_provider = after_fault
            .metrics
            .provider_contributions
            .iter()
            .find(|provider| provider.source_id == source_id)
            .unwrap_or_else(|| panic!("recovered provider trace: {after_fault:#?}"));
        assert_eq!(recovered_provider.normalized_impulse, 0.0);
        assert_eq!(recovered_provider.genuine_trade_flow, 0.0);

        let reference_source = "settlement-reference-state";
        market.now_ns = market.now_ns.saturating_add(1_000_000);
        let reference_version = market.sources[reference_source].version.saturating_add(1);
        market.publish(SourceSnapshot {
            source_id: reference_source.to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::OfficialReference,
            source_time_ms: None,
            received_at_ns: market.now_ns,
            version: reference_version,
            status: SourceStatus::Ready,
            value: SourceValue::Reference {
                value: market.strike.unwrap() + 1.0,
                official: true,
                window_average: market.reference_window_average,
                window_count: market.reference_window_count,
            },
        });
        let moved_reference = controller.evaluate(&market, 1, None, price(1));
        assert_ne!(moved_reference.metrics.reference_impulse, 0.0);

        market.now_ns = market.now_ns.saturating_add(1_000_000);
        market.publish(SourceSnapshot {
            source_id: reference_source.to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::OfficialReference,
            source_time_ms: None,
            received_at_ns: market.now_ns,
            version: reference_version.saturating_add(1),
            status: SourceStatus::Faulted,
            value: SourceValue::Heartbeat,
        });
        let faulted_reference = controller.evaluate(&market, 1, None, price(1));
        assert_eq!(faulted_reference.metrics.reference_impulse, 0.0);

        market.now_ns = market.now_ns.saturating_add(1_000_000);
        market.publish(SourceSnapshot {
            source_id: reference_source.to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::OfficialReference,
            source_time_ms: None,
            received_at_ns: market.now_ns,
            version: reference_version.saturating_add(2),
            status: SourceStatus::Ready,
            value: SourceValue::Reference {
                value: market.strike.unwrap() + 2.0,
                official: true,
                window_average: market.reference_window_average,
                window_count: market.reference_window_count,
            },
        });
        let recovered_reference = controller.evaluate(&market, 1, None, price(1));
        assert_eq!(recovered_reference.metrics.reference_impulse, 0.0);

        market.now_ns = market.now_ns.saturating_add(1_000_000);
        market.publish(SourceSnapshot {
            source_id: reference_source.to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::OfficialReference,
            source_time_ms: None,
            received_at_ns: market.now_ns,
            version: reference_version.saturating_add(3),
            status: SourceStatus::Ready,
            value: SourceValue::Reference {
                value: market.strike.unwrap() + 3.0,
                official: true,
                window_average: market.reference_window_average,
                window_count: market.reference_window_count,
            },
        });
        assert_ne!(
            controller
                .evaluate(&market, 1, None, price(1))
                .metrics
                .reference_impulse,
            0.0
        );

        // Receiving a fresh value after a silent interval is a new source
        // epoch even when the producer's version remains monotonic. It may
        // establish a baseline, but it may not compare against the pre-gap
        // reference and manufacture a lead.
        market.now_ns = market.now_ns.saturating_add(5_000_000_001);
        market.publish(SourceSnapshot {
            source_id: reference_source.to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::OfficialReference,
            source_time_ms: None,
            received_at_ns: market.now_ns,
            version: reference_version.saturating_add(4),
            status: SourceStatus::Ready,
            value: SourceValue::Reference {
                value: market.strike.unwrap() + 100.0,
                official: true,
                window_average: market.reference_window_average,
                window_count: market.reference_window_count,
            },
        });
        let mut current_book = market.sources["kalshi-active-market"].clone();
        current_book.received_at_ns = market.now_ns;
        current_book.version = current_book.version.saturating_add(1);
        if let SourceValue::KalshiBook { book } = &mut current_book.value {
            book.version = current_book.version;
        }
        market.publish(current_book);
        let reference_after_silent_gap = controller.evaluate(&market, 1, None, price(1));
        assert_eq!(reference_after_silent_gap.metrics.reference_impulse, 0.0);

        let stale_source = "btc-mesh/bitstamp-btcusd/ws-00";
        market.publish(SourceSnapshot {
            source_id: stale_source.to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: None,
            received_at_ns: market.now_ns.saturating_sub(4_000_000_000),
            version: 1,
            status: SourceStatus::Stale,
            value: SourceValue::Heartbeat,
        });
        market.now_ns = market.now_ns.saturating_add(1_000_000);
        let degraded = controller.evaluate(&market, 1, None, price(1));
        assert!(
            degraded
                .metrics
                .degraded_sources
                .iter()
                .any(|id| id == stale_source)
        );

        market.now_ns = market.now_ns.max(7_000_000_000);
        assert!(!contract_descriptor(&market, price(1), 7).unwrap().active);
    }

    #[test]
    fn selected_three_real_close_emits_a_truthful_structured_exit() {
        for (strategy_id, asset) in SELECTED {
            let mut runtime =
                ProductionDesktopRuntime::new(strategy_id, "proof-account", 1, 0.0).unwrap();
            let mut market = exact_market(asset);
            market.account.yes_position = quantity(1);
            market.account.reconciled_at_ns = market.now_ns;
            let mut input = runtime_input(&market);
            input.closing = true;

            let decision = runtime.evaluate(input).unwrap();
            assert!(decision.is_owned_limit_exit());
            assert_eq!(decision.side, TargetSide::Flat);
            assert_eq!(decision.requested_quantity, Some(quantity(1)));
            let transition = runtime.take_last_leg_transition().unwrap();
            assert_eq!(transition.action, LegAction::Exit);
            assert_eq!(transition.side, Some(Outcome::Yes));
            assert_eq!(transition.phase, LegPhase::Exhaustion);
            assert!(
                transition
                    .causes
                    .iter()
                    .any(|cause| cause == "close:real_exchange_lifecycle_boundary")
            );
        }
    }

    #[test]
    fn selected_three_reference_gap_degrades_context_without_vetoing_a_local_leg() {
        let mut runtime =
            ProductionDesktopRuntime::new("btc-latency-rescue", "proof-account", 1, 0.0).unwrap();
        let mut market = exact_market(Asset::Btc);
        market.now_ns = market.now_ns.saturating_add(1_000_000);
        market.publish(SourceSnapshot {
            source_id: "settlement-reference-state".to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::OfficialReference,
            source_time_ms: None,
            received_at_ns: market.now_ns,
            version: 2,
            status: SourceStatus::Faulted,
            value: SourceValue::Heartbeat,
        });
        assert_eq!(
            runtime.evaluate(runtime_input(&market)).unwrap().side,
            TargetSide::Flat
        );

        for (version, yes_bid, no_bid) in [(2, 20, 79), (3, 21, 78)] {
            market.now_ns = market.now_ns.saturating_add(40_000_000);
            let mut book = ExecutableBook::default();
            book.set_bid(Outcome::Yes, price(yes_bid), quantity(20))
                .unwrap();
            book.set_bid(Outcome::No, price(no_bid), quantity(20))
                .unwrap();
            book.version = version;
            market.publish(SourceSnapshot {
                source_id: "kalshi-active-market".to_owned(),
                asset: Asset::Btc,
                family: SourceFamily::Kalshi,
                source_time_ms: None,
                received_at_ns: market.now_ns,
                version,
                status: SourceStatus::Ready,
                value: SourceValue::KalshiBook { book },
            });
            let decision = runtime.evaluate(runtime_input(&market)).unwrap();
            if version == 3 {
                assert_eq!(decision.side, TargetSide::Yes);
                let transition = runtime.take_last_leg_transition().unwrap();
                assert_eq!(transition.action, LegAction::Enter);
                assert_eq!(transition.metrics.reference_impulse, 0.0);
                assert!(
                    transition
                        .metrics
                        .degraded_sources
                        .iter()
                        .any(|source| source == "settlement-reference-state")
                );
            }
        }
    }
}
