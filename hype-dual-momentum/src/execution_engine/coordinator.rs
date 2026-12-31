use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    account::QuadraticFeeModel,
    intent_contract::TargetTransition,
    target_engine::{TargetDecision, TargetEngineError},
};

use super::{
    lifecycle::{LifecycleError, TransitionLifecycle},
    planner::TargetSnapshot,
    portfolio::{ExecutionPortfolio, PortfolioError},
    VenueEvent,
};

#[derive(Debug, Clone)]
pub struct ExecutionTargetEnvelope {
    pub market_ticker: String,
    pub market_generation: String,
    pub decision: TargetDecision,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveEconomicTransition {
    pub transition_id: String,
    pub target: TargetSnapshot,
    pub lifecycle: TransitionLifecycle,
    pub order_ids: BTreeSet<String>,
    pub started_monotonic_ns: u64,
    pub last_replanned_monotonic_ns: u64,
    pub stop_flip: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionMetrics {
    pub supersessions: u64,
    pub stop_flips: u64,
    pub reconciliation_requests: u64,
    pub rejection_replans: u64,
    pub flat_started_monotonic_ns: Option<u64>,
    pub avoidable_flat_time_ns: u64,
    pub incomplete_flip_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationExecution {
    pub portfolio: ExecutionPortfolio,
    pub latest_target: Option<TargetSnapshot>,
    pub active_transition: Option<LiveEconomicTransition>,
    pub disarmed: bool,
    pub metrics: ExecutionMetrics,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CoordinatorAction {
    Plan(TargetSnapshot),
    CancelStale { order_ids: Vec<String> },
    Reconcile { market_generation: String },
    VerifiedReductionOnly { market_generation: String },
    NoExpression { reason: String },
}

#[derive(Debug, Default)]
pub struct ExecutionCoordinator {
    generations: BTreeMap<String, GenerationExecution>,
}

impl ExecutionCoordinator {
    pub fn register_generation(
        &mut self,
        market_ticker: impl Into<String>,
        market_generation: impl Into<String>,
    ) -> Result<(), CoordinatorError> {
        let market_ticker = market_ticker.into();
        let market_generation = market_generation.into();
        if market_ticker.trim().is_empty() || market_generation.trim().is_empty() {
            return Err(CoordinatorError::InvalidIdentity);
        }
        self.generations
            .entry(market_generation.clone())
            .or_insert_with(|| GenerationExecution {
                portfolio: ExecutionPortfolio::new(market_ticker, market_generation),
                latest_target: None,
                active_transition: None,
                disarmed: false,
                metrics: ExecutionMetrics::default(),
            });
        Ok(())
    }

    pub fn generation(&self, market_generation: &str) -> Option<&GenerationExecution> {
        self.generations.get(market_generation)
    }

    pub fn generation_mut(&mut self, market_generation: &str) -> Option<&mut GenerationExecution> {
        self.generations.get_mut(market_generation)
    }

    pub fn accept_target(
        &mut self,
        envelope: ExecutionTargetEnvelope,
        now_monotonic_ns: u64,
    ) -> Result<Vec<CoordinatorAction>, CoordinatorError> {
        let generation = self
            .generations
            .get_mut(&envelope.market_generation)
            .ok_or(CoordinatorError::UnknownGeneration)?;
        if generation.portfolio.ledger.market_ticker != envelope.market_ticker {
            return Err(CoordinatorError::InvalidIdentity);
        }
        match envelope.decision {
            TargetDecision::Uninitialized { .. } => Ok(vec![CoordinatorAction::NoExpression {
                reason: "target leg is uninitialized".into(),
            }]),
            TargetDecision::Frozen { reason, .. } => {
                generation.disarmed = true;
                if let Some(transition) = generation.active_transition.as_mut() {
                    if transition.lifecycle.permits(TransitionLifecycle::Disarmed) {
                        transition
                            .lifecycle
                            .advance(TransitionLifecycle::Disarmed)?;
                    }
                }
                generation.metrics.reconciliation_requests =
                    generation.metrics.reconciliation_requests.saturating_add(1);
                Ok(vec![
                    CoordinatorAction::CancelStale {
                        order_ids: unresolved_order_ids(&generation.portfolio),
                    },
                    CoordinatorAction::Reconcile {
                        market_generation: envelope.market_generation,
                    },
                    CoordinatorAction::NoExpression { reason },
                ])
            }
            TargetDecision::Killed { reason, .. } => {
                generation.disarmed = true;
                if !generation.portfolio.fully_authoritative() {
                    generation.metrics.reconciliation_requests =
                        generation.metrics.reconciliation_requests.saturating_add(1);
                    return Ok(vec![
                        CoordinatorAction::CancelStale {
                            order_ids: unresolved_order_ids(&generation.portfolio),
                        },
                        CoordinatorAction::Reconcile {
                            market_generation: envelope.market_generation,
                        },
                        CoordinatorAction::NoExpression {
                            reason: format!("kill awaits authoritative truth: {reason}"),
                        },
                    ]);
                }
                let version = generation
                    .latest_target
                    .as_ref()
                    .map_or(1, |target| target.version.saturating_add(1));
                let flatten = TargetSnapshot {
                    market_ticker: envelope.market_ticker,
                    market_generation: envelope.market_generation,
                    version,
                    supersedes_version: generation
                        .latest_target
                        .as_ref()
                        .map(|target| target.version),
                    owner_scale_id: "operator-kill".into(),
                    owner_leg_id: "operator-kill".into(),
                    signed_contracts: Decimal::ZERO,
                    urgency: Decimal::ONE,
                    transition: TargetTransition::AdjustMagnitude,
                    generated_monotonic_ns: now_monotonic_ns,
                    control_snapshot_deadline_ns: u64::MAX,
                };
                let stale_orders = unresolved_order_ids(&generation.portfolio);
                let mut actions = Vec::new();
                if let Some(active) = generation.active_transition.as_mut() {
                    if active.lifecycle.permits(TransitionLifecycle::Superseded) {
                        active.lifecycle.advance(TransitionLifecycle::Superseded)?;
                    }
                    generation.metrics.supersessions =
                        generation.metrics.supersessions.saturating_add(1);
                }
                if !stale_orders.is_empty() {
                    actions.push(CoordinatorAction::CancelStale {
                        order_ids: stale_orders,
                    });
                }
                generation.active_transition = Some(LiveEconomicTransition {
                    transition_id: format!(
                        "{}:{}:operator-kill",
                        flatten.market_generation, flatten.version
                    ),
                    target: flatten.clone(),
                    lifecycle: TransitionLifecycle::Planned,
                    order_ids: BTreeSet::new(),
                    started_monotonic_ns: now_monotonic_ns,
                    last_replanned_monotonic_ns: now_monotonic_ns,
                    stop_flip: false,
                });
                generation.latest_target = Some(flatten.clone());
                actions.push(CoordinatorAction::Plan(flatten));
                Ok(actions)
            }
            TargetDecision::Active(published) => {
                if published.market_generation != envelope.market_generation {
                    return Err(CoordinatorError::InvalidIdentity);
                }
                let target = TargetSnapshot::from_published(envelope.market_ticker, &published);
                if let Some(prior) = generation.latest_target.as_ref() {
                    if target.version <= prior.version {
                        return Err(CoordinatorError::StaleTargetVersion);
                    }
                    if target.supersedes_version != Some(prior.version) {
                        return Err(CoordinatorError::InvalidSupersession);
                    }
                }
                if now_monotonic_ns > target.control_snapshot_deadline_ns
                    && would_add_risk(&generation.portfolio, target.signed_contracts)
                {
                    return Ok(vec![CoordinatorAction::VerifiedReductionOnly {
                        market_generation: target.market_generation,
                    }]);
                }
                let stale_orders = unresolved_order_ids(&generation.portfolio);
                let mut actions = Vec::new();
                if let Some(active) = generation.active_transition.as_mut() {
                    if active.lifecycle != TransitionLifecycle::Complete
                        && matches!(
                            active.target.transition,
                            TargetTransition::PairedFlip | TargetTransition::StopFlip
                        )
                    {
                        generation.metrics.incomplete_flip_count =
                            generation.metrics.incomplete_flip_count.saturating_add(1);
                    }
                    active.lifecycle.advance(TransitionLifecycle::Superseded)?;
                    generation.metrics.supersessions =
                        generation.metrics.supersessions.saturating_add(1);
                    if !stale_orders.is_empty() {
                        actions.push(CoordinatorAction::CancelStale {
                            order_ids: stale_orders,
                        });
                    }
                }
                let stop_flip = target.transition == TargetTransition::StopFlip;
                if stop_flip {
                    generation.metrics.stop_flips = generation.metrics.stop_flips.saturating_add(1);
                }
                let transition_id = format!(
                    "{}:{}:{}",
                    target.market_generation, target.version, target.owner_leg_id
                );
                generation.active_transition = Some(LiveEconomicTransition {
                    transition_id,
                    target: target.clone(),
                    lifecycle: TransitionLifecycle::Planned,
                    order_ids: BTreeSet::new(),
                    started_monotonic_ns: now_monotonic_ns,
                    last_replanned_monotonic_ns: now_monotonic_ns,
                    stop_flip,
                });
                generation.latest_target = Some(target.clone());
                generation.disarmed = false;
                actions.push(CoordinatorAction::Plan(target));
                Ok(actions)
            }
        }
    }

    pub fn note_unknown(
        &mut self,
        market_generation: &str,
        order_id: &str,
    ) -> Result<Vec<CoordinatorAction>, CoordinatorError> {
        let mut generation = self
            .generations
            .get(market_generation)
            .cloned()
            .ok_or(CoordinatorError::UnknownGeneration)?;
        generation.portfolio.mark_unknown(order_id)?;
        if let Some(active) = generation.active_transition.as_mut() {
            if active.lifecycle != TransitionLifecycle::ReconciliationRequired {
                active
                    .lifecycle
                    .advance(TransitionLifecycle::ReconciliationRequired)?;
            }
        }
        generation.metrics.reconciliation_requests =
            generation.metrics.reconciliation_requests.saturating_add(1);
        self.generations
            .insert(market_generation.to_owned(), generation);
        Ok(vec![
            CoordinatorAction::Reconcile {
                market_generation: market_generation.to_owned(),
            },
            CoordinatorAction::VerifiedReductionOnly {
                market_generation: market_generation.to_owned(),
            },
        ])
    }

    pub fn mark_expressing(&mut self, market_generation: &str) -> Result<(), CoordinatorError> {
        let active = self
            .generations
            .get_mut(market_generation)
            .ok_or(CoordinatorError::UnknownGeneration)?
            .active_transition
            .as_mut()
            .ok_or(CoordinatorError::NoActiveTransition)?;
        active.lifecycle.advance(TransitionLifecycle::Expressing)?;
        Ok(())
    }

    pub fn mark_reconciled(&mut self, market_generation: &str) -> Result<(), CoordinatorError> {
        let active = self
            .generations
            .get_mut(market_generation)
            .ok_or(CoordinatorError::UnknownGeneration)?
            .active_transition
            .as_mut()
            .ok_or(CoordinatorError::NoActiveTransition)?;
        active.lifecycle.advance(TransitionLifecycle::Reconciled)?;
        Ok(())
    }

    pub fn note_rejection(
        &mut self,
        market_generation: &str,
        now_monotonic_ns: u64,
    ) -> Result<Vec<CoordinatorAction>, CoordinatorError> {
        let generation = self
            .generations
            .get_mut(market_generation)
            .ok_or(CoordinatorError::UnknownGeneration)?;
        let active = generation
            .active_transition
            .as_mut()
            .ok_or(CoordinatorError::NoActiveTransition)?;
        active
            .lifecycle
            .advance(TransitionLifecycle::RejectedReplanning)?;
        active.last_replanned_monotonic_ns = now_monotonic_ns;
        generation.metrics.rejection_replans =
            generation.metrics.rejection_replans.saturating_add(1);
        Ok(vec![CoordinatorAction::Plan(active.target.clone())])
    }

    pub fn on_venue_event(
        &mut self,
        market_generation: &str,
        event: &VenueEvent,
        fee_model: &QuadraticFeeModel,
    ) -> Result<Vec<CoordinatorAction>, CoordinatorError> {
        let mut generation = self
            .generations
            .get(market_generation)
            .cloned()
            .ok_or(CoordinatorError::UnknownGeneration)?;
        match event {
            VenueEvent::Acknowledged { order_id, .. } => generation
                .portfolio
                .advance_order(order_id, super::lifecycle::OrderLifecycle::Acknowledged)?,
            VenueEvent::Resting { order_id, .. } => generation
                .portfolio
                .advance_order(order_id, super::lifecycle::OrderLifecycle::Resting)?,
            VenueEvent::Fill {
                fill_id,
                order_id,
                price,
                quantity,
                liquidity,
                exact_fee,
                observed_monotonic_ns,
            } => {
                let applied = generation.portfolio.apply_fill(
                    fill_id.clone(),
                    order_id,
                    *price,
                    *quantity,
                    *liquidity,
                    fee_model,
                )?;
                let recorded = generation
                    .portfolio
                    .ledger
                    .fills_by_id
                    .get(fill_id)
                    .expect("new or idempotent fill is retained by the exact ledger");
                if recorded.fees.net_fee != *exact_fee {
                    return Err(CoordinatorError::ReportedFeeMismatch);
                }
                if applied {
                    if generation.portfolio.ledger.net_directional.is_zero()
                        && generation
                            .active_transition
                            .as_ref()
                            .is_some_and(|active| !active.target.signed_contracts.is_zero())
                    {
                        generation
                            .metrics
                            .flat_started_monotonic_ns
                            .get_or_insert(*observed_monotonic_ns);
                    } else if let Some(started) =
                        generation.metrics.flat_started_monotonic_ns.take()
                    {
                        generation.metrics.avoidable_flat_time_ns = generation
                            .metrics
                            .avoidable_flat_time_ns
                            .saturating_add(observed_monotonic_ns.saturating_sub(started));
                    }
                }
            }
            VenueEvent::CancelAcknowledged { order_id, .. } => generation.portfolio.advance_order(
                order_id,
                super::lifecycle::OrderLifecycle::CancelAcknowledged,
            )?,
            VenueEvent::Rejected { order_id, .. } => {
                if let Some(order_id) = order_id {
                    generation
                        .portfolio
                        .advance_order(order_id, super::lifecycle::OrderLifecycle::Rejected)?;
                }
                let active = generation
                    .active_transition
                    .as_mut()
                    .ok_or(CoordinatorError::NoActiveTransition)?;
                active
                    .lifecycle
                    .advance(TransitionLifecycle::RejectedReplanning)?;
                generation.metrics.rejection_replans =
                    generation.metrics.rejection_replans.saturating_add(1);
                let actions = vec![CoordinatorAction::Plan(active.target.clone())];
                self.generations
                    .insert(market_generation.to_owned(), generation);
                return Ok(actions);
            }
            VenueEvent::Expired { order_id, .. } => generation
                .portfolio
                .advance_order(order_id, super::lifecycle::OrderLifecycle::Expired)?,
            VenueEvent::UnknownDisposition { order_id, .. } => {
                generation.portfolio.mark_unknown(order_id)?;
                if let Some(active) = generation.active_transition.as_mut() {
                    if active.lifecycle != TransitionLifecycle::ReconciliationRequired {
                        active
                            .lifecycle
                            .advance(TransitionLifecycle::ReconciliationRequired)?;
                    }
                }
                generation.metrics.reconciliation_requests =
                    generation.metrics.reconciliation_requests.saturating_add(1);
                let actions = vec![
                    CoordinatorAction::Reconcile {
                        market_generation: market_generation.to_owned(),
                    },
                    CoordinatorAction::VerifiedReductionOnly {
                        market_generation: market_generation.to_owned(),
                    },
                ];
                self.generations
                    .insert(market_generation.to_owned(), generation);
                return Ok(actions);
            }
            VenueEvent::MarketClosed { order_id, .. } => {
                if let Some(order_id) = order_id {
                    generation
                        .portfolio
                        .advance_order(order_id, super::lifecycle::OrderLifecycle::MarketClosed)?;
                }
                if let Some(active) = generation.active_transition.as_mut() {
                    active
                        .lifecycle
                        .advance(TransitionLifecycle::MarketClosed)?;
                }
            }
            VenueEvent::Replaced {
                original_order_id,
                replacement_order_id,
                ..
            } => generation
                .portfolio
                .acknowledge_replacement(original_order_id, replacement_order_id)?,
            VenueEvent::NonFill { .. } => {}
        }
        self.generations
            .insert(market_generation.to_owned(), generation);
        Ok(Vec::new())
    }

    pub fn complete_transition(&mut self, market_generation: &str) -> Result<(), CoordinatorError> {
        let generation = self
            .generations
            .get_mut(market_generation)
            .ok_or(CoordinatorError::UnknownGeneration)?;
        if !generation.portfolio.fully_authoritative() {
            return Err(LifecycleError::CrossGrainCompletionBlocked.into());
        }
        let active = generation
            .active_transition
            .as_mut()
            .ok_or(CoordinatorError::NoActiveTransition)?;
        if generation.portfolio.ledger.net_directional != active.target.signed_contracts {
            return Err(CoordinatorError::TargetNotReached);
        }
        active.lifecycle.advance(TransitionLifecycle::Complete)?;
        Ok(())
    }

    pub fn retire_generation(&mut self, market_generation: &str) -> Result<(), CoordinatorError> {
        let generation = self
            .generations
            .get(market_generation)
            .ok_or(CoordinatorError::UnknownGeneration)?;
        if !generation.portfolio.can_retire() {
            return Err(CoordinatorError::PredecessorStillLive);
        }
        self.generations.remove(market_generation);
        Ok(())
    }
}

fn unresolved_order_ids(portfolio: &ExecutionPortfolio) -> Vec<String> {
    portfolio
        .orders
        .values()
        .filter(|order| order.lifecycle.has_unresolved_remainder() || order.possible_late_fill)
        .map(|order| order.order_id.clone())
        .collect()
}

fn would_add_risk(portfolio: &ExecutionPortfolio, target: Decimal) -> bool {
    let current = portfolio.ledger.net_directional;
    if target.is_zero() || target == current {
        return false;
    }
    if current.is_zero() {
        return true;
    }
    let changes_sign = (current > Decimal::ZERO && target < Decimal::ZERO)
        || (current < Decimal::ZERO && target > Decimal::ZERO);
    changes_sign || target.abs() > current.abs()
}

#[derive(Debug, Error)]
pub enum CoordinatorError {
    #[error("market or generation identity is invalid")]
    InvalidIdentity,
    #[error("market generation is not registered")]
    UnknownGeneration,
    #[error("target version does not supersede the latest accepted version")]
    StaleTargetVersion,
    #[error("target supersedes_version does not match the latest accepted target")]
    InvalidSupersession,
    #[error("no active transition exists")]
    NoActiveTransition,
    #[error("authoritative position has not reached the active target")]
    TargetNotReached,
    #[error("predecessor has position, orders, cancels, unknowns, or incomplete reconciliation")]
    PredecessorStillLive,
    #[error("reported fill fee does not match the exact Phase 4 fee ledger")]
    ReportedFeeMismatch,
    #[error(transparent)]
    Lifecycle(#[from] LifecycleError),
    #[error(transparent)]
    Portfolio(#[from] PortfolioError),
    #[error(transparent)]
    Target(#[from] TargetEngineError),
}
