use std::{collections::VecDeque, sync::Arc};

use anyhow::{Context, Result};
use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tracing::{info, warn};
use uuid::Uuid;

use crate::{
    account::{AccountAction, ActionAuthorization},
    config::ExecutionConfig,
    domain::{
        ContractSide, LiquidityIntent, OrderAction, OrderIntent, OrderStatus, OwnOrderUpdate,
        SignedTarget, TargetIntent,
    },
    order_book::{round_order_price, round_quantity_down, ExecutablePath, ExecutionTier},
    state::BotState,
};

#[async_trait]
pub trait ExecutionGateway: Send + Sync {
    async fn submit(&self, intent: &OrderIntent) -> Result<OwnOrderUpdate>;
    async fn cancel(&self, order_id: &str) -> Result<()>;
    async fn reconcile(&self, market_ticker: &str) -> Result<GatewaySnapshot>;
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GatewaySnapshot {
    pub signed_position: Option<Decimal>,
    pub open_orders: Vec<OwnOrderUpdate>,
}

#[derive(Debug)]
pub struct PaperGateway {
    state: Mutex<GatewaySnapshot>,
}

impl Default for PaperGateway {
    fn default() -> Self {
        Self {
            state: Mutex::new(GatewaySnapshot {
                signed_position: Some(Decimal::ZERO),
                open_orders: Vec::new(),
            }),
        }
    }
}

#[async_trait]
impl ExecutionGateway for PaperGateway {
    async fn submit(&self, intent: &OrderIntent) -> Result<OwnOrderUpdate> {
        let order_id = format!("paper-{}", Uuid::new_v4());
        info!(%order_id, ticker = %intent.market_ticker, quantity = %intent.quantity, "paper order accepted");
        let update = OwnOrderUpdate {
            order_id: order_id.clone(),
            client_order_id: intent.client_order_id.clone(),
            market_ticker: intent.market_ticker.clone(),
            contract_side: intent.contract_side,
            action: intent.action,
            price_dollars: intent.limit_price_dollars,
            original_quantity: intent.quantity,
            filled_quantity: intent.quantity,
            remaining_quantity: Decimal::ZERO,
            status: OrderStatus::Filled,
        };
        let signed_change = match (intent.contract_side, intent.action) {
            (ContractSide::Yes, OrderAction::Buy) => intent.quantity,
            (ContractSide::Yes, OrderAction::Sell) => -intent.quantity,
            (ContractSide::No, OrderAction::Buy) => -intent.quantity,
            (ContractSide::No, OrderAction::Sell) => intent.quantity,
        };
        let mut state = self.state.lock().await;
        let current = state.signed_position.unwrap_or(Decimal::ZERO);
        state.signed_position = Some(current + signed_change);
        Ok(update)
    }

    async fn cancel(&self, order_id: &str) -> Result<()> {
        let mut state = self.state.lock().await;
        state.open_orders.retain(|order| order.order_id != order_id);
        Ok(())
    }

    async fn reconcile(&self, _market_ticker: &str) -> Result<GatewaySnapshot> {
        Ok(self.state.lock().await.clone())
    }
}

/// Deliberate boundary. Bind this to the existing authenticated
/// Kalshi client, request signing, current endpoint schemas, and fixed-point
/// order fields. The skeleton refuses to invent those details.
pub struct LiveKalshiGateway;

#[async_trait]
impl ExecutionGateway for LiveKalshiGateway {
    async fn submit(&self, _intent: &OrderIntent) -> Result<OwnOrderUpdate> {
        anyhow::bail!("live Kalshi gateway is intentionally unimplemented")
    }

    async fn cancel(&self, _order_id: &str) -> Result<()> {
        anyhow::bail!("live Kalshi gateway is intentionally unimplemented")
    }

    async fn reconcile(&self, _market_ticker: &str) -> Result<GatewaySnapshot> {
        anyhow::bail!("live Kalshi gateway is intentionally unimplemented")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransitionState {
    Planned,
    ClosingPriorSide,
    OpeningNewSide,
    AdjustingSameSide,
    AwaitingAuthoritativePosition,
    Complete,
    Frozen,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransitionPlan {
    pub transition_id: Uuid,
    pub target: SignedTarget,
    pub state: TransitionState,
    pub queued_orders: VecDeque<OrderIntent>,
    pub submitted_order_ids: Vec<String>,
    pub last_error: Option<String>,
}

pub struct ExecutionOwner {
    config: ExecutionConfig,
    gateway: Arc<dyn ExecutionGateway>,
    active_plan: Option<TransitionPlan>,
    pending_target: Option<SignedTarget>,
    reconciled_position: Option<Decimal>,
}

impl ExecutionOwner {
    pub fn new(config: ExecutionConfig, gateway: Arc<dyn ExecutionGateway>) -> Self {
        Self {
            config,
            gateway,
            active_plan: None,
            pending_target: None,
            reconciled_position: None,
        }
    }

    pub fn active_plan(&self) -> Option<&TransitionPlan> {
        self.active_plan.as_ref()
    }

    pub async fn accept_target(&mut self, intent: TargetIntent, state: &BotState) -> Result<()> {
        match intent {
            TargetIntent::Active(target) => {
                if let Some(plan) = &self.active_plan {
                    let still_in_flight = !matches!(
                        plan.state,
                        TransitionState::Complete
                            | TransitionState::Failed
                            | TransitionState::Frozen
                    );
                    let materially_same = plan.target.leg_id == target.leg_id
                        && (plan.target.signed_contracts - target.signed_contracts).abs()
                            < self.config.quantity_increment
                        && (plan.target.urgency - target.urgency).abs() < Decimal::new(5, 2);
                    if still_in_flight && materially_same {
                        return Ok(());
                    }
                    if still_in_flight {
                        // Do not stack a new transition on top of an unresolved
                        // order lifecycle. Preserve the newest target and replan
                        // after authoritative fills and position reconciliation.
                        self.pending_target = Some(target);
                        return Ok(());
                    }
                }
                let plan = self.plan_transition(target, state)?;
                self.active_plan = Some(plan);
                self.drive(state).await
            }
            TargetIntent::Frozen { reason, .. } => {
                warn!(%reason, "execution frozen by hard capability boundary");
                if let Some(plan) = &mut self.active_plan {
                    plan.state = TransitionState::Frozen;
                    plan.last_error = Some(reason);
                }
                Ok(())
            }
            TargetIntent::Killed {
                reason,
                generated_monotonic_ns,
            } => {
                warn!(%reason, "kill state received; planning a reconciled flatten transition");
                let Some(market_ticker) = state.current_market_ticker() else {
                    anyhow::bail!("cannot flatten without exact market identity")
                };
                let target = SignedTarget {
                    market_ticker: market_ticker.to_owned(),
                    signed_contracts: Decimal::ZERO,
                    urgency: Decimal::ONE,
                    leg_id: Uuid::new_v4(),
                    evidence_ids: Vec::new(),
                    reasons: vec![format!("operator kill: {reason}")],
                    generated_monotonic_ns,
                };
                self.active_plan = Some(self.plan_transition(target, state)?);
                self.drive(state).await
            }
        }
    }

    pub async fn on_order_update(
        &mut self,
        update: &OwnOrderUpdate,
        state: &BotState,
    ) -> Result<()> {
        self.on_order_status(&update.order_id, update.status, state)
            .await
    }

    pub async fn on_order_status(
        &mut self,
        order_id: &str,
        status: OrderStatus,
        state: &BotState,
    ) -> Result<()> {
        let mut should_drive = false;
        {
            let Some(plan) = &mut self.active_plan else {
                return Ok(());
            };
            if !plan.submitted_order_ids.iter().any(|id| id == order_id) {
                return Ok(());
            }
            match status {
                OrderStatus::Filled => {
                    plan.state = if plan.queued_orders.is_empty() {
                        TransitionState::AwaitingAuthoritativePosition
                    } else {
                        plan.state
                    };
                    should_drive = true;
                }
                OrderStatus::Rejected | OrderStatus::UnknownDisposition => {
                    plan.state = TransitionState::Failed;
                    plan.last_error = Some(format!("order {order_id} entered {status:?}"));
                }
                _ => {}
            }
        }
        if should_drive {
            self.drive(state).await?;
        }
        Ok(())
    }

    pub async fn reconcile(&mut self, state: &BotState) -> Result<()> {
        let Some(ticker) = state.current_market_ticker() else {
            return Ok(());
        };
        let snapshot = self.gateway.reconcile(ticker).await?;
        if snapshot.signed_position.is_some() {
            self.reconciled_position = snapshot.signed_position;
        }
        let mut completed = false;
        if let (Some(plan), Some(position)) = (&mut self.active_plan, snapshot.signed_position) {
            if (position - plan.target.signed_contracts).abs() < self.config.quantity_increment {
                plan.state = TransitionState::Complete;
                completed = true;
            }
        }
        if completed {
            if let Some(target) = self.pending_target.take() {
                self.active_plan = Some(self.plan_transition(target, state)?);
                self.drive(state).await?;
            }
        }
        Ok(())
    }

    fn plan_transition(&self, target: SignedTarget, state: &BotState) -> Result<TransitionPlan> {
        let current = self
            .reconciled_position
            .or_else(|| state.signed_position())
            .context("cannot plan target while authoritative position is unknown")?;
        let desired = target.signed_contracts;
        let mut orders = VecDeque::new();
        let current_side = side_from_signed(current);
        let target_side = side_from_signed(desired);

        match (current_side, target_side) {
            (Some(current_side), Some(target_side)) if current_side != target_side => {
                orders.push_back(self.order_for_side_action(
                    &target,
                    state,
                    current_side,
                    OrderAction::Sell,
                    current.abs(),
                    true,
                    "paired flip: close completed side",
                )?);
                orders.push_back(self.order_for_side_action(
                    &target,
                    state,
                    target_side,
                    OrderAction::Buy,
                    desired.abs(),
                    false,
                    "paired flip: open opposite side",
                )?);
            }
            (Some(current_side), Some(target_side)) => {
                debug_assert_eq!(current_side, target_side);
                let current_magnitude = current.abs();
                let desired_magnitude = desired.abs();
                if desired_magnitude > current_magnitude {
                    orders.push_back(self.order_for_side_action(
                        &target,
                        state,
                        target_side,
                        OrderAction::Buy,
                        desired_magnitude - current_magnitude,
                        false,
                        "same-side add or re-entry",
                    )?);
                } else if current_magnitude > desired_magnitude {
                    orders.push_back(self.order_for_side_action(
                        &target,
                        state,
                        current_side,
                        OrderAction::Sell,
                        current_magnitude - desired_magnitude,
                        true,
                        "same-side reduction",
                    )?);
                }
            }
            (None, Some(target_side)) => {
                orders.push_back(self.order_for_side_action(
                    &target,
                    state,
                    target_side,
                    OrderAction::Buy,
                    desired.abs(),
                    false,
                    "open target side from flat transition state",
                )?);
            }
            (Some(current_side), None) => {
                orders.push_back(self.order_for_side_action(
                    &target,
                    state,
                    current_side,
                    OrderAction::Sell,
                    current.abs(),
                    true,
                    "flatten reconciled position",
                )?);
            }
            (None, None) => {}
        }

        let state_kind = if orders.len() > 1 {
            TransitionState::ClosingPriorSide
        } else if current_side == target_side {
            TransitionState::AdjustingSameSide
        } else {
            TransitionState::Planned
        };

        Ok(TransitionPlan {
            transition_id: Uuid::new_v4(),
            target,
            state: state_kind,
            queued_orders: orders,
            submitted_order_ids: Vec::new(),
            last_error: None,
        })
    }

    fn order_for_side_action(
        &self,
        target: &SignedTarget,
        state: &BotState,
        contract_side: ContractSide,
        action: OrderAction,
        raw_quantity: Decimal,
        reduce_only: bool,
        rationale: &str,
    ) -> Result<OrderIntent> {
        let quantity = round_quantity_down(raw_quantity, self.config.quantity_increment);
        anyhow::ensure!(quantity > Decimal::ZERO, "rounded order quantity is zero");
        let liquidity_intent = if target.urgency >= self.config.taker_urgency_threshold {
            LiquidityIntent::TakerCap
        } else {
            LiquidityIntent::PostOnly
        };
        let price = if matches!(
            liquidity_intent,
            LiquidityIntent::ImmediateOrCancel | LiquidityIntent::TakerCap
        ) {
            if let Some(paths) = state.kalshi_executable.executable_paths.as_ref() {
                let quote = paths
                    .quote(
                        executable_path(contract_side, action),
                        ExecutionTier::Quantity(quantity),
                    )
                    .context("could not walk the executable Kalshi curve")?;
                anyhow::ensure!(
                    quote.sufficient,
                    "executable Kalshi depth is insufficient for the complete order"
                );
                quote
                    .worst_price
                    .context("executable Kalshi curve contained no price")?
            } else {
                executable_price(state, contract_side, action, liquidity_intent)
                    .context("required executable Kalshi price is unavailable")?
            }
        } else {
            executable_price(state, contract_side, action, liquidity_intent)
                .context("required executable Kalshi price is unavailable")?
        };
        let rounded_price = if let Some(grid) = state.contract_generation.price_grid.as_ref() {
            round_order_price(grid, price, action, liquidity_intent)
                .context("order price cannot be represented on the current market grid")?
        } else {
            round_price_fallback(
                price,
                self.config.price_increment_dollars,
                action,
                liquidity_intent,
            )
        };

        Ok(OrderIntent {
            client_order_id: format!("{}-{}", target.leg_id, Uuid::new_v4()),
            market_ticker: target.market_ticker.clone(),
            contract_side,
            action,
            quantity,
            limit_price_dollars: rounded_price,
            liquidity_intent,
            reduce_only,
            target_leg_id: target.leg_id,
            parent_evidence: target.evidence_ids.clone(),
            rationale: rationale.to_owned(),
        })
    }

    async fn drive(&mut self, state: &BotState) -> Result<()> {
        loop {
            let Some(plan) = &mut self.active_plan else {
                return Ok(());
            };
            if matches!(
                plan.state,
                TransitionState::Frozen | TransitionState::Failed | TransitionState::Complete
            ) {
                return Ok(());
            }
            let Some(intent) = plan.queued_orders.pop_front() else {
                plan.state = TransitionState::AwaitingAuthoritativePosition;
                return Ok(());
            };
            let authorization = state.account_truth.authorize(AccountAction::Place {
                contract_side: intent.contract_side,
                action: intent.action,
                quantity: intent.quantity,
            });
            if let ActionAuthorization::Denied(reason) = authorization {
                plan.state = TransitionState::Frozen;
                plan.last_error = Some(reason);
                return Ok(());
            }
            let update = self.gateway.submit(&intent).await?;
            plan.submitted_order_ids.push(update.order_id);
            if update.status == OrderStatus::Filled {
                plan.state = if plan.queued_orders.is_empty() {
                    TransitionState::AwaitingAuthoritativePosition
                } else {
                    TransitionState::OpeningNewSide
                };
                // Paper gateways may fill immediately. Continue through the
                // paired transition. Live gateways normally return an
                // acknowledgement and stop here until a private order update.
                continue;
            }
            plan.state = if plan.queued_orders.is_empty() {
                TransitionState::AwaitingAuthoritativePosition
            } else {
                TransitionState::OpeningNewSide
            };
            return Ok(());
        }
    }
}

fn side_from_signed(value: Decimal) -> Option<ContractSide> {
    if value > Decimal::ZERO {
        Some(ContractSide::Yes)
    } else if value < Decimal::ZERO {
        Some(ContractSide::No)
    } else {
        None
    }
}

fn executable_price(
    state: &BotState,
    side: ContractSide,
    action: OrderAction,
    liquidity: LiquidityIntent,
) -> Option<Decimal> {
    if let Some(book) = state.kalshi_executable.four_sided_book.as_ref() {
        let (bids, asks) = match side {
            ContractSide::Yes => (&book.yes_bids, &book.yes_asks),
            ContractSide::No => (&book.no_bids, &book.no_asks),
        };
        return match (action, liquidity) {
            (OrderAction::Buy, LiquidityIntent::PostOnly | LiquidityIntent::RestingLimit) => {
                bids.first().map(|level| level.price)
            }
            (OrderAction::Buy, LiquidityIntent::ImmediateOrCancel | LiquidityIntent::TakerCap) => {
                asks.first().map(|level| level.price)
            }
            (OrderAction::Sell, LiquidityIntent::PostOnly | LiquidityIntent::RestingLimit) => {
                asks.first().map(|level| level.price)
            }
            (OrderAction::Sell, LiquidityIntent::ImmediateOrCancel | LiquidityIntent::TakerCap) => {
                bids.first().map(|level| level.price)
            }
        };
    }
    let yes_bid = state.kalshi_executable.yes_book.best_bid()?.price;
    let yes_ask = state.kalshi_executable.yes_book.best_ask()?.price;
    match (side, action, liquidity) {
        (
            ContractSide::Yes,
            OrderAction::Buy,
            LiquidityIntent::PostOnly | LiquidityIntent::RestingLimit,
        ) => Some(yes_bid),
        (
            ContractSide::Yes,
            OrderAction::Buy,
            LiquidityIntent::ImmediateOrCancel | LiquidityIntent::TakerCap,
        ) => Some(yes_ask),
        (
            ContractSide::Yes,
            OrderAction::Sell,
            LiquidityIntent::PostOnly | LiquidityIntent::RestingLimit,
        ) => Some(yes_ask),
        (
            ContractSide::Yes,
            OrderAction::Sell,
            LiquidityIntent::ImmediateOrCancel | LiquidityIntent::TakerCap,
        ) => Some(yes_bid),
        (
            ContractSide::No,
            OrderAction::Buy,
            LiquidityIntent::PostOnly | LiquidityIntent::RestingLimit,
        ) => Some(Decimal::ONE - yes_ask),
        (
            ContractSide::No,
            OrderAction::Buy,
            LiquidityIntent::ImmediateOrCancel | LiquidityIntent::TakerCap,
        ) => Some(Decimal::ONE - yes_bid),
        (
            ContractSide::No,
            OrderAction::Sell,
            LiquidityIntent::PostOnly | LiquidityIntent::RestingLimit,
        ) => Some(Decimal::ONE - yes_bid),
        (
            ContractSide::No,
            OrderAction::Sell,
            LiquidityIntent::ImmediateOrCancel | LiquidityIntent::TakerCap,
        ) => Some(Decimal::ONE - yes_ask),
    }
}

fn executable_path(side: ContractSide, action: OrderAction) -> ExecutablePath {
    match (side, action) {
        (ContractSide::Yes, OrderAction::Buy) => ExecutablePath::YesBuy,
        (ContractSide::Yes, OrderAction::Sell) => ExecutablePath::YesSell,
        (ContractSide::No, OrderAction::Buy) => ExecutablePath::NoBuy,
        (ContractSide::No, OrderAction::Sell) => ExecutablePath::NoSell,
    }
}

fn round_price_fallback(
    value: Decimal,
    increment: Decimal,
    action: OrderAction,
    liquidity: LiquidityIntent,
) -> Decimal {
    if increment <= Decimal::ZERO {
        return value;
    }
    let round_up = matches!(
        (action, liquidity),
        (
            OrderAction::Buy,
            LiquidityIntent::ImmediateOrCancel | LiquidityIntent::TakerCap
        ) | (
            OrderAction::Sell,
            LiquidityIntent::PostOnly | LiquidityIntent::RestingLimit
        )
    );
    if round_up {
        (value / increment).ceil() * increment
    } else {
        (value / increment).floor() * increment
    }
}
