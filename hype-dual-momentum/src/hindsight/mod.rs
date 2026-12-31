//! Offline-only hindsight labeling, executable-oracle, and evaluation pipeline.
//!
//! This module may consume immutable recorded execution snapshots. Live state,
//! feature, controller, and execution modules must never import it. The Phase 5
//! dependency test enforces that one-way boundary from source text.

use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    account::{FeeAccumulatorBook, LiquidityRole, QuadraticFeeModel},
    domain::ContractSide,
    order_book::{ExecutableMarketState, ExecutablePath, ExecutionTier},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HindsightFrame {
    pub market_ticker: String,
    pub market_day: String,
    pub settlement_observation_start_ns: u64,
    pub settlement_observation_end_ns: u64,
    pub monotonic_ns: u64,
    pub normalized_event_id: String,
    pub market: ExecutableMarketState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScaleRule {
    pub scale_id: String,
    pub radius_frames: usize,
    pub min_prominence: Decimal,
    pub min_dwell_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FirstPassageRule {
    pub horizon_frames: usize,
    pub excursion: Decimal,
    pub pause_band: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Phase5Manifest {
    pub label_version: String,
    pub scale_version: String,
    pub persistence_version: String,
    pub execution_tier_version: String,
    pub fee_assumption_version: String,
    pub dataset_sha256: String,
    pub scales: Vec<ScaleRule>,
    pub min_persistence_scales: usize,
    pub execution_tier: ExecutionTier,
    pub first_passage: FirstPassageRule,
    pub fee_model: QuadraticFeeModel,
}

impl Phase5Manifest {
    pub fn artifact_sha256(&self) -> String {
        canonical_sha256(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GeometricExtremumKind {
    Low,
    High,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtremumNode {
    pub stable_id: String,
    pub market_ticker: String,
    pub scale_id: String,
    pub kind: GeometricExtremumKind,
    pub point_index: usize,
    pub monotonic_ns: u64,
    pub price: Decimal,
    pub raw_cent_prominence: Decimal,
    pub dwell_ns: u64,
    pub persistence_scales: usize,
    pub basin_start_index: usize,
    pub basin_end_index: usize,
    pub parent_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LegDirection {
    Up,
    Down,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeometricLeg {
    pub stable_id: String,
    pub market_ticker: String,
    pub scale_id: String,
    pub parent_leg_id: Option<String>,
    pub start_extremum_id: String,
    pub end_extremum_id: Option<String>,
    pub start_index: usize,
    pub end_index: usize,
    pub direction: LegDirection,
    pub raw_cent_variation: Decimal,
    pub terminal_censored: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtremumTree {
    pub manifest_sha256: String,
    pub nodes: Vec<ExtremumNode>,
    pub legs: Vec<GeometricLeg>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EconomicOpportunity {
    pub geometric_leg_id: String,
    pub entry_index: usize,
    pub exit_index: usize,
    pub side: ContractSide,
    pub quantity: Decimal,
    pub gross_value: Decimal,
    pub fee_cost: Decimal,
    pub net_value: Decimal,
    pub executable: bool,
    pub oracle_eligible: bool,
    pub reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectLabelKind {
    TurnUpOnset,
    TurnDownOnset,
    ContinuationUp,
    ContinuationDown,
    ExhaustionUp,
    ExhaustionDown,
    Pause,
    FalsePauseUp,
    FalsePauseDown,
    ResumedUp,
    ResumedDown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectLabel {
    pub kind: DirectLabelKind,
    pub onset_index: usize,
    pub onset_monotonic_ns: u64,
    pub horizon_end_index: usize,
    pub horizon_end_monotonic_ns: u64,
    pub up_first_passage_index: Option<usize>,
    pub down_first_passage_index: Option<usize>,
    pub reversal_attempt_index: Option<usize>,
}

pub fn build_extremum_tree(
    frames: &[HindsightFrame],
    manifest: &Phase5Manifest,
) -> Result<ExtremumTree, HindsightError> {
    validate_frames(frames)?;
    if manifest.scales.is_empty() {
        return Err(HindsightError::NoScales);
    }
    let prices = reference_prices(frames, &manifest.execution_tier)?;
    let manifest_hash = manifest.artifact_sha256();
    let mut candidates = Vec::new();
    for rule in &manifest.scales {
        if rule.radius_frames == 0 || rule.min_prominence <= Decimal::ZERO {
            return Err(HindsightError::InvalidScale(rule.scale_id.clone()));
        }
        let radius = rule.radius_frames;
        if prices.len() <= radius.saturating_mul(2) {
            continue;
        }
        for index in radius..prices.len() - radius {
            let left = &prices[index - radius..index];
            let right = &prices[index + 1..=index + radius];
            let price = prices[index];
            let left_min = *left.iter().min().expect("nonempty scale window");
            let right_min = *right.iter().min().expect("nonempty scale window");
            let left_max = *left.iter().max().expect("nonempty scale window");
            let right_max = *right.iter().max().expect("nonempty scale window");
            let low_prominence = left_min.min(right_min) - price;
            let high_prominence = price - left_max.max(right_max);
            let dwell_ns = frames[index + radius]
                .monotonic_ns
                .saturating_sub(frames[index - radius].monotonic_ns);
            let kind_and_prominence =
                if price < left_min && price < right_min && low_prominence >= rule.min_prominence {
                    Some((GeometricExtremumKind::Low, low_prominence))
                } else if price > left_max
                    && price > right_max
                    && high_prominence >= rule.min_prominence
                {
                    Some((GeometricExtremumKind::High, high_prominence))
                } else {
                    None
                };
            if let Some((kind, prominence)) = kind_and_prominence {
                if dwell_ns >= rule.min_dwell_ns {
                    candidates.push(ExtremumNode {
                        stable_id: stable_id(&[
                            &manifest_hash,
                            &frames[index].market_ticker,
                            &rule.scale_id,
                            match kind {
                                GeometricExtremumKind::Low => "low",
                                GeometricExtremumKind::High => "high",
                            },
                            &frames[index].monotonic_ns.to_string(),
                            &price.normalize().to_string(),
                        ]),
                        market_ticker: frames[index].market_ticker.clone(),
                        scale_id: rule.scale_id.clone(),
                        kind,
                        point_index: index,
                        monotonic_ns: frames[index].monotonic_ns,
                        price,
                        raw_cent_prominence: prominence,
                        dwell_ns,
                        persistence_scales: 1,
                        basin_start_index: index - radius,
                        basin_end_index: index + radius,
                        parent_id: None,
                    });
                }
            }
        }
    }

    let snapshot = candidates.clone();
    for node in &mut candidates {
        node.persistence_scales = snapshot
            .iter()
            .filter(|other| {
                other.kind == node.kind
                    && other.market_ticker == node.market_ticker
                    && other.point_index >= node.basin_start_index
                    && other.point_index <= node.basin_end_index
            })
            .map(|other| other.scale_id.as_str())
            .collect::<BTreeSet<_>>()
            .len();
        node.parent_id = snapshot
            .iter()
            .filter(|parent| {
                parent.scale_id != node.scale_id
                    && parent.kind == node.kind
                    && parent.basin_start_index <= node.basin_start_index
                    && parent.basin_end_index >= node.basin_end_index
            })
            .max_by_key(|parent| parent.basin_end_index - parent.basin_start_index)
            .map(|parent| parent.stable_id.clone());
    }
    candidates.retain(|node| node.persistence_scales >= manifest.min_persistence_scales.max(1));
    let retained = candidates.clone();
    for node in &mut candidates {
        node.parent_id = retained
            .iter()
            .filter(|parent| {
                parent.stable_id != node.stable_id
                    && parent.scale_id != node.scale_id
                    && parent.kind == node.kind
                    && parent.basin_start_index <= node.basin_start_index
                    && parent.basin_end_index >= node.basin_end_index
            })
            .max_by_key(|parent| parent.basin_end_index - parent.basin_start_index)
            .map(|parent| parent.stable_id.clone());
    }
    candidates.sort_by_key(|node| {
        (
            node.point_index,
            scale_rank(&manifest.scales, &node.scale_id),
        )
    });

    let mut legs = Vec::new();
    for rule in &manifest.scales {
        let nodes: Vec<_> = candidates
            .iter()
            .filter(|node| node.scale_id == rule.scale_id)
            .collect();
        for pair in nodes.windows(2) {
            if pair[0].kind == pair[1].kind {
                continue;
            }
            legs.push(make_leg(
                &manifest_hash,
                pair[0],
                Some(pair[1]),
                prices[pair[1].point_index],
                pair[1].point_index,
                false,
            ));
        }
        if let Some(last) = nodes.last() {
            if last.point_index + 1 < frames.len() {
                legs.push(make_leg(
                    &manifest_hash,
                    last,
                    None,
                    *prices.last().expect("validated frames are nonempty"),
                    prices.len() - 1,
                    true,
                ));
            }
        }
    }
    let leg_snapshot = legs.clone();
    for leg in &mut legs {
        leg.parent_leg_id = leg_snapshot
            .iter()
            .filter(|parent| {
                parent.scale_id != leg.scale_id
                    && parent.start_index <= leg.start_index
                    && parent.end_index >= leg.end_index
            })
            .max_by_key(|parent| parent.end_index - parent.start_index)
            .map(|parent| parent.stable_id.clone());
    }
    Ok(ExtremumTree {
        manifest_sha256: manifest_hash,
        nodes: candidates,
        legs,
    })
}

pub fn label_economic_opportunities(
    frames: &[HindsightFrame],
    tree: &ExtremumTree,
    manifest: &Phase5Manifest,
) -> Result<Vec<EconomicOpportunity>, HindsightError> {
    validate_frames(frames)?;
    let quantity = tier_quantity(&manifest.execution_tier)?;
    let mut opportunities = Vec::new();
    for leg in tree.legs.iter().filter(|leg| !leg.terminal_censored) {
        let side = match leg.direction {
            LegDirection::Up => ContractSide::Yes,
            LegDirection::Down => ContractSide::No,
        };
        let (buy_path, sell_path) = paths_for_side(side);
        let entry = quote_cash(
            &frames[leg.start_index],
            buy_path,
            quantity,
            &manifest.fee_model,
            &format!("{}-entry", leg.stable_id),
        );
        let exit = quote_cash(
            &frames[leg.end_index],
            sell_path,
            quantity,
            &manifest.fee_model,
            &format!("{}-exit", leg.stable_id),
        );
        let (gross_value, fee_cost, net_value, executable, reason) = match (entry, exit) {
            (Ok(entry), Ok(exit)) => (
                exit.gross_cash - entry.gross_cash,
                entry.fee_cost + exit.fee_cost,
                entry.net_cash + exit.net_cash,
                true,
                "exact chronological entry and exit depth available".into(),
            ),
            (Err(error), _) | (_, Err(error)) => (
                Decimal::ZERO,
                Decimal::ZERO,
                Decimal::ZERO,
                false,
                error.to_string(),
            ),
        };
        opportunities.push(EconomicOpportunity {
            geometric_leg_id: leg.stable_id.clone(),
            entry_index: leg.start_index,
            exit_index: leg.end_index,
            side,
            quantity,
            gross_value,
            fee_cost,
            net_value,
            executable,
            oracle_eligible: executable && net_value > Decimal::ZERO,
            reason,
        });
    }
    Ok(opportunities)
}

pub fn label_direct_states(
    frames: &[HindsightFrame],
    tier: &ExecutionTier,
    rule: &FirstPassageRule,
) -> Result<Vec<DirectLabel>, HindsightError> {
    validate_frames(frames)?;
    if rule.horizon_frames == 0
        || rule.excursion <= Decimal::ZERO
        || rule.pause_band < Decimal::ZERO
    {
        return Err(HindsightError::InvalidFirstPassageRule);
    }
    let prices = reference_prices(frames, tier)?;
    let mut labels = Vec::with_capacity(prices.len().saturating_sub(1));
    let mut active_direction: Option<LegDirection> = None;
    let mut reversal_attempt: Option<(LegDirection, usize)> = None;
    for index in 0..prices.len().saturating_sub(1) {
        let horizon_end = (index + rule.horizon_frames).min(prices.len() - 1);
        let up = first_passage(&prices, index, horizon_end, rule.excursion);
        let down = first_passage(&prices, index, horizon_end, -rule.excursion);
        let next_delta = prices[index + 1] - prices[index];
        let first = passage_order(up, down);
        let mut attempt_index = reversal_attempt.map(|(_, attempt)| attempt);
        let kind = if next_delta.abs() <= rule.pause_band {
            match (active_direction, first) {
                (Some(LegDirection::Up), Some(LegDirection::Up)) => DirectLabelKind::FalsePauseUp,
                (Some(LegDirection::Down), Some(LegDirection::Down)) => {
                    DirectLabelKind::FalsePauseDown
                }
                _ => DirectLabelKind::Pause,
            }
        } else {
            match (active_direction, first) {
                (None, Some(LegDirection::Up)) => {
                    active_direction = Some(LegDirection::Up);
                    DirectLabelKind::TurnUpOnset
                }
                (None, Some(LegDirection::Down)) => {
                    active_direction = Some(LegDirection::Down);
                    DirectLabelKind::TurnDownOnset
                }
                (Some(LegDirection::Up), Some(LegDirection::Up)) => {
                    if reversal_attempt
                        .is_some_and(|(direction, _)| direction == LegDirection::Down)
                    {
                        let result = DirectLabelKind::ResumedUp;
                        reversal_attempt = None;
                        result
                    } else {
                        DirectLabelKind::ContinuationUp
                    }
                }
                (Some(LegDirection::Down), Some(LegDirection::Down)) => {
                    if reversal_attempt.is_some_and(|(direction, _)| direction == LegDirection::Up)
                    {
                        let result = DirectLabelKind::ResumedDown;
                        reversal_attempt = None;
                        result
                    } else {
                        DirectLabelKind::ContinuationDown
                    }
                }
                (Some(LegDirection::Up), Some(LegDirection::Down)) => {
                    if reversal_attempt
                        .is_some_and(|(direction, _)| direction == LegDirection::Down)
                    {
                        active_direction = Some(LegDirection::Down);
                        let result = DirectLabelKind::TurnDownOnset;
                        reversal_attempt = None;
                        result
                    } else {
                        reversal_attempt = Some((LegDirection::Down, index));
                        attempt_index = Some(index);
                        DirectLabelKind::ExhaustionUp
                    }
                }
                (Some(LegDirection::Down), Some(LegDirection::Up)) => {
                    if reversal_attempt.is_some_and(|(direction, _)| direction == LegDirection::Up)
                    {
                        active_direction = Some(LegDirection::Up);
                        let result = DirectLabelKind::TurnUpOnset;
                        reversal_attempt = None;
                        result
                    } else {
                        reversal_attempt = Some((LegDirection::Up, index));
                        attempt_index = Some(index);
                        DirectLabelKind::ExhaustionDown
                    }
                }
                (_, None) => DirectLabelKind::Pause,
            }
        };
        labels.push(DirectLabel {
            kind,
            onset_index: index,
            onset_monotonic_ns: frames[index].monotonic_ns,
            horizon_end_index: horizon_end,
            horizon_end_monotonic_ns: frames[horizon_end].monotonic_ns,
            up_first_passage_index: up,
            down_first_passage_index: down,
            reversal_attempt_index: attempt_index,
        });
    }
    Ok(labels)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OracleState {
    Flat,
    Yes,
    No,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OracleAction {
    pub frame_index: usize,
    pub from: OracleState,
    pub to: OracleState,
    pub cash_change: Decimal,
    pub fee_cost: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OracleResult {
    pub quantity: Decimal,
    pub pnl: Decimal,
    pub actions: Vec<OracleAction>,
    pub state_path: Vec<OracleState>,
}

pub fn executable_oracle(
    frames: &[HindsightFrame],
    manifest: &Phase5Manifest,
    allowed_transition_indices: Option<&BTreeSet<usize>>,
) -> Result<OracleResult, HindsightError> {
    validate_frames(frames)?;
    let quantity = tier_quantity(&manifest.execution_tier)?;
    let mut frontier = BTreeMap::from([(
        OracleState::Flat,
        OracleNode {
            cash: Decimal::ZERO,
            actions: Vec::new(),
            path: vec![OracleState::Flat],
        },
    )]);
    for (index, frame) in frames.iter().enumerate() {
        let mut next = BTreeMap::new();
        for (from, node) in &frontier {
            for to in [OracleState::Flat, OracleState::Yes, OracleState::No] {
                if to != *from
                    && allowed_transition_indices.is_some_and(|allowed| {
                        !allowed.contains(&index) && index + 1 < frames.len()
                    })
                {
                    continue;
                }
                let transition =
                    transition_cash(frame, *from, to, quantity, &manifest.fee_model, index);
                let Ok((cash_change, fee_cost)) = transition else {
                    continue;
                };
                let mut candidate = node.clone();
                candidate.cash += cash_change;
                candidate.path.push(to);
                if to != *from {
                    candidate.actions.push(OracleAction {
                        frame_index: index,
                        from: *from,
                        to,
                        cash_change,
                        fee_cost,
                    });
                }
                let replace = next
                    .get(&to)
                    .map(|existing: &OracleNode| candidate.cash > existing.cash)
                    .unwrap_or(true);
                if replace {
                    next.insert(to, candidate);
                }
            }
        }
        frontier = next;
    }
    let best = frontier
        .remove(&OracleState::Flat)
        .ok_or(HindsightError::NoExecutableOraclePath)?;
    Ok(OracleResult {
        quantity,
        pnl: best.cash,
        actions: best.actions,
        state_path: best.path,
    })
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvaluationReport {
    pub realized_pnl: Decimal,
    pub marked_pnl: Decimal,
    pub geometric_variation: Decimal,
    pub oracle_pnl: Decimal,
    pub matched_capture: Decimal,
    pub false_turn_loss: Decimal,
    pub missed_opportunity: Decimal,
    pub delay_ns: u64,
    pub nonfills: u64,
    pub partials: u64,
    pub incomplete_flips: u64,
    pub slippage: Decimal,
    pub fees: Decimal,
    pub queue_loss: Decimal,
    pub adverse_selection: Decimal,
    pub flat_time_ns: u64,
    pub churn: u64,
    pub same_side_reentries: u64,
    pub recovery_capture: Decimal,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyTrace {
    pub realized_pnl: Decimal,
    pub marked_pnl: Decimal,
    pub matched_leg_ids: BTreeSet<String>,
    pub false_turn_losses: Vec<Decimal>,
    pub decision_delays_ns: Vec<u64>,
    pub nonfills: u64,
    pub partials: u64,
    pub incomplete_flips: u64,
    pub slippage: Decimal,
    pub fees: Decimal,
    pub queue_loss: Decimal,
    pub adverse_selection: Decimal,
    pub flat_time_ns: u64,
    pub churn: u64,
    pub same_side_reentries: u64,
    pub recovery_capture: Decimal,
}

pub fn evaluate_strategy(
    tree: &ExtremumTree,
    opportunities: &[EconomicOpportunity],
    oracle: &OracleResult,
    trace: &StrategyTrace,
) -> EvaluationReport {
    let matched_capture = opportunities
        .iter()
        .filter(|opportunity| {
            opportunity.oracle_eligible
                && trace
                    .matched_leg_ids
                    .contains(&opportunity.geometric_leg_id)
        })
        .map(|opportunity| opportunity.net_value)
        .sum();
    let missed_opportunity = opportunities
        .iter()
        .filter(|opportunity| {
            opportunity.oracle_eligible
                && !trace
                    .matched_leg_ids
                    .contains(&opportunity.geometric_leg_id)
        })
        .map(|opportunity| opportunity.net_value)
        .sum();
    EvaluationReport {
        realized_pnl: trace.realized_pnl,
        marked_pnl: trace.marked_pnl,
        geometric_variation: tree.legs.iter().map(|leg| leg.raw_cent_variation).sum(),
        oracle_pnl: oracle.pnl,
        matched_capture,
        false_turn_loss: trace.false_turn_losses.iter().copied().sum(),
        missed_opportunity,
        delay_ns: trace.decision_delays_ns.iter().copied().sum(),
        nonfills: trace.nonfills,
        partials: trace.partials,
        incomplete_flips: trace.incomplete_flips,
        slippage: trace.slippage,
        fees: trace.fees,
        queue_loss: trace.queue_loss,
        adverse_selection: trace.adverse_selection,
        flat_time_ns: trace.flat_time_ns,
        churn: trace.churn,
        same_side_reentries: trace.same_side_reentries,
        recovery_capture: trace.recovery_capture,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketPartitionInput {
    pub market_ticker: String,
    pub market_day: String,
    pub first_event_ns: u64,
    pub last_event_ns: u64,
    pub settlement_observation_start_ns: u64,
    pub settlement_observation_end_ns: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Partition {
    Train,
    Calibration,
    Test,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionAssignment {
    pub group_id: String,
    pub market_tickers: Vec<String>,
    pub partition: Partition,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FittedArtifactBinding {
    pub artifact_id: String,
    pub artifact_kind: String,
    pub fitted_market_tickers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitAudit {
    pub event_crossings: Vec<String>,
    pub fitted_artifact_crossings: Vec<String>,
    pub settlement_overlap_crossings: Vec<(String, String)>,
    pub valid: bool,
}

pub fn grouped_chronological_split(
    markets: &[MarketPartitionInput],
) -> Result<Vec<PartitionAssignment>, HindsightError> {
    if markets.is_empty() {
        return Err(HindsightError::NoMarkets);
    }
    let mut sorted = markets.to_vec();
    sorted.sort_by_key(|market| (market.first_event_ns, market.market_ticker.clone()));
    let mut groups: Vec<Vec<MarketPartitionInput>> = Vec::new();
    for market in sorted {
        if market.first_event_ns > market.last_event_ns
            || market.settlement_observation_start_ns > market.settlement_observation_end_ns
        {
            return Err(HindsightError::InvalidMarketInterval(market.market_ticker));
        }
        let matching: Vec<_> = groups
            .iter()
            .enumerate()
            .filter(|(_, group)| {
                group.iter().any(|member| {
                    member.market_day == market.market_day
                        || intervals_overlap(
                            member.settlement_observation_start_ns,
                            member.settlement_observation_end_ns,
                            market.settlement_observation_start_ns,
                            market.settlement_observation_end_ns,
                        )
                })
            })
            .map(|(index, _)| index)
            .collect();
        if let Some(first) = matching.first().copied() {
            groups[first].push(market);
            for index in matching.into_iter().skip(1).rev() {
                let merged = groups.remove(index);
                groups[first].extend(merged);
            }
        } else {
            groups.push(vec![market]);
        }
    }
    groups.sort_by_key(|group| group.iter().map(|market| market.first_event_ns).min());
    let count = groups.len();
    let train_end = count.saturating_mul(6).checked_div(10).unwrap_or(0).max(1);
    let calibration_end = count
        .saturating_mul(8)
        .checked_div(10)
        .unwrap_or(0)
        .max(train_end);
    Ok(groups
        .into_iter()
        .enumerate()
        .map(|(index, group)| {
            let partition = if index < train_end {
                Partition::Train
            } else if index < calibration_end {
                Partition::Calibration
            } else {
                Partition::Test
            };
            let mut market_tickers: Vec<_> = group
                .iter()
                .map(|market| market.market_ticker.clone())
                .collect();
            market_tickers.sort();
            PartitionAssignment {
                group_id: stable_id(
                    &market_tickers
                        .iter()
                        .map(String::as_str)
                        .collect::<Vec<_>>(),
                ),
                market_tickers,
                partition,
            }
        })
        .collect())
}

pub fn audit_grouped_split(
    markets: &[MarketPartitionInput],
    assignments: &[PartitionAssignment],
    fitted_artifacts: &[FittedArtifactBinding],
) -> SplitAudit {
    let partition_by_market: BTreeMap<_, _> = assignments
        .iter()
        .flat_map(|assignment| {
            assignment
                .market_tickers
                .iter()
                .map(move |ticker| (ticker.as_str(), assignment.partition))
        })
        .collect();
    let event_crossings: Vec<_> = markets
        .iter()
        .filter(|market| !partition_by_market.contains_key(market.market_ticker.as_str()))
        .map(|market| market.market_ticker.clone())
        .collect();
    let fitted_artifact_crossings: Vec<_> = fitted_artifacts
        .iter()
        .filter_map(|artifact| {
            let partitions: BTreeSet<_> = artifact
                .fitted_market_tickers
                .iter()
                .filter_map(|ticker| partition_by_market.get(ticker.as_str()).copied())
                .collect();
            (partitions.len() > 1).then(|| artifact.artifact_id.clone())
        })
        .collect();
    let mut settlement_overlap_crossings = Vec::new();
    for (index, left) in markets.iter().enumerate() {
        for right in markets.iter().skip(index + 1) {
            let left_partition = partition_by_market.get(left.market_ticker.as_str());
            let right_partition = partition_by_market.get(right.market_ticker.as_str());
            if left_partition != right_partition
                && intervals_overlap(
                    left.settlement_observation_start_ns,
                    left.settlement_observation_end_ns,
                    right.settlement_observation_start_ns,
                    right.settlement_observation_end_ns,
                )
            {
                settlement_overlap_crossings
                    .push((left.market_ticker.clone(), right.market_ticker.clone()));
            }
        }
    }
    let valid = event_crossings.is_empty()
        && fitted_artifact_crossings.is_empty()
        && settlement_overlap_crossings.is_empty();
    SplitAudit {
        event_crossings,
        fitted_artifact_crossings,
        settlement_overlap_crossings,
        valid,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayChecksums {
    pub normalized_events: String,
    pub state: String,
    pub labels: String,
    pub targets: String,
    pub simulated_orders: String,
    pub fills: String,
    pub ledger: String,
    pub report: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineReplayResult {
    pub checksums: ReplayChecksums,
    pub tree: ExtremumTree,
    pub opportunities: Vec<EconomicOpportunity>,
    pub oracle: OracleResult,
    pub report: EvaluationReport,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawReplayFixture {
    pub frames: Vec<HindsightFrame>,
    pub target_trace: StrategyTrace,
    pub normalized_event_ids: Vec<String>,
    pub target_versions: Vec<u64>,
    pub simulated_order_ids: Vec<String>,
    pub fill_ids: Vec<String>,
    pub ledger_rows: Vec<String>,
}

pub fn replay_raw_fixture(
    raw_json_frames: &[Vec<u8>],
    manifest: &Phase5Manifest,
) -> Result<OfflineReplayResult, HindsightError> {
    let fixture: RawReplayFixture = raw_json_frames
        .iter()
        .map(|raw| serde_json::from_slice::<RawReplayFixture>(raw))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .next()
        .ok_or(HindsightError::EmptyRawReplay)?;
    let tree = build_extremum_tree(&fixture.frames, manifest)?;
    let opportunities = label_economic_opportunities(&fixture.frames, &tree, manifest)?;
    let allowed: BTreeSet<_> = opportunities
        .iter()
        .filter(|opportunity| opportunity.oracle_eligible)
        .flat_map(|opportunity| [opportunity.entry_index, opportunity.exit_index])
        .chain([fixture.frames.len() - 1])
        .collect();
    let oracle = executable_oracle(&fixture.frames, manifest, Some(&allowed))?;
    let report = evaluate_strategy(&tree, &opportunities, &oracle, &fixture.target_trace);
    let checksums = ReplayChecksums {
        normalized_events: canonical_sha256(&fixture.normalized_event_ids),
        state: canonical_sha256(&fixture.frames),
        labels: canonical_sha256(&(&tree, &opportunities)),
        targets: canonical_sha256(&fixture.target_versions),
        simulated_orders: canonical_sha256(&fixture.simulated_order_ids),
        fills: canonical_sha256(&fixture.fill_ids),
        ledger: canonical_sha256(&fixture.ledger_rows),
        report: canonical_sha256(&report),
    };
    Ok(OfflineReplayResult {
        checksums,
        tree,
        opportunities,
        oracle,
        report,
    })
}

#[derive(Debug, thiserror::Error)]
pub enum HindsightError {
    #[error("hindsight input is empty")]
    EmptyFrames,
    #[error("raw replay contains no fixture")]
    EmptyRawReplay,
    #[error("hindsight frames contain mixed market identities")]
    MixedMarketIdentity,
    #[error("hindsight frame time is not strictly increasing")]
    NonMonotonicFrames,
    #[error("no scale rules were supplied")]
    NoScales,
    #[error("scale rule {0} is invalid")]
    InvalidScale(String),
    #[error("first-passage rule is invalid")]
    InvalidFirstPassageRule,
    #[error("this Phase 5 operation requires a quantity execution tier")]
    QuantityTierRequired,
    #[error("no complete executable oracle path reaches flat")]
    NoExecutableOraclePath,
    #[error("no markets were supplied for splitting")]
    NoMarkets,
    #[error("market {0} has an invalid interval")]
    InvalidMarketInterval(String),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Book(#[from] crate::order_book::ExecutableBookError),
    #[error(transparent)]
    Fee(#[from] crate::account::FeeError),
}

#[derive(Debug, Clone)]
struct OracleNode {
    cash: Decimal,
    actions: Vec<OracleAction>,
    path: Vec<OracleState>,
}

#[derive(Debug, Clone)]
struct QuoteCash {
    gross_cash: Decimal,
    fee_cost: Decimal,
    net_cash: Decimal,
}

fn validate_frames(frames: &[HindsightFrame]) -> Result<(), HindsightError> {
    let Some(first) = frames.first() else {
        return Err(HindsightError::EmptyFrames);
    };
    if frames
        .iter()
        .any(|frame| frame.market_ticker != first.market_ticker)
    {
        return Err(HindsightError::MixedMarketIdentity);
    }
    if frames
        .windows(2)
        .any(|pair| pair[0].monotonic_ns >= pair[1].monotonic_ns)
    {
        return Err(HindsightError::NonMonotonicFrames);
    }
    Ok(())
}

fn reference_prices(
    frames: &[HindsightFrame],
    tier: &ExecutionTier,
) -> Result<Vec<Decimal>, HindsightError> {
    let quantity = tier_quantity(tier)?;
    frames
        .iter()
        .map(|frame| {
            let buy = frame
                .market
                .quote(ExecutablePath::YesBuy, ExecutionTier::Quantity(quantity))?;
            let sell = frame
                .market
                .quote(ExecutablePath::YesSell, ExecutionTier::Quantity(quantity))?;
            if !buy.sufficient || !sell.sufficient {
                return Err(crate::order_book::ExecutableBookError::Unsynchronized.into());
            }
            Ok((buy.average_price.expect("positive quantity quote")
                + sell.average_price.expect("positive quantity quote"))
                / Decimal::from(2u32))
        })
        .collect()
}

fn tier_quantity(tier: &ExecutionTier) -> Result<Decimal, HindsightError> {
    match tier {
        ExecutionTier::Quantity(quantity) => Ok(*quantity),
        ExecutionTier::Debit(_) => Err(HindsightError::QuantityTierRequired),
    }
}

fn make_leg(
    manifest_hash: &str,
    start: &ExtremumNode,
    end: Option<&ExtremumNode>,
    end_price: Decimal,
    end_index: usize,
    terminal_censored: bool,
) -> GeometricLeg {
    let direction = if end_price >= start.price {
        LegDirection::Up
    } else {
        LegDirection::Down
    };
    GeometricLeg {
        stable_id: stable_id(&[
            manifest_hash,
            &start.stable_id,
            end.map(|node| node.stable_id.as_str())
                .unwrap_or("terminal"),
        ]),
        market_ticker: start.market_ticker.clone(),
        scale_id: start.scale_id.clone(),
        parent_leg_id: None,
        start_extremum_id: start.stable_id.clone(),
        end_extremum_id: end.map(|node| node.stable_id.clone()),
        start_index: start.point_index,
        end_index,
        direction,
        raw_cent_variation: (end_price - start.price).abs(),
        terminal_censored,
    }
}

fn scale_rank(scales: &[ScaleRule], scale_id: &str) -> usize {
    scales
        .iter()
        .position(|scale| scale.scale_id == scale_id)
        .unwrap_or(usize::MAX)
}

fn first_passage(
    prices: &[Decimal],
    start: usize,
    end: usize,
    excursion: Decimal,
) -> Option<usize> {
    let origin = prices[start];
    (start + 1..=end).find(|index| {
        let change = prices[*index] - origin;
        if excursion > Decimal::ZERO {
            change >= excursion
        } else {
            change <= excursion
        }
    })
}

fn passage_order(up: Option<usize>, down: Option<usize>) -> Option<LegDirection> {
    match (up, down) {
        (Some(up), Some(down)) if up < down => Some(LegDirection::Up),
        (Some(_), Some(_)) => Some(LegDirection::Down),
        (Some(_), None) => Some(LegDirection::Up),
        (None, Some(_)) => Some(LegDirection::Down),
        (None, None) => None,
    }
}

fn paths_for_side(side: ContractSide) -> (ExecutablePath, ExecutablePath) {
    match side {
        ContractSide::Yes => (ExecutablePath::YesBuy, ExecutablePath::YesSell),
        ContractSide::No => (ExecutablePath::NoBuy, ExecutablePath::NoSell),
    }
}

fn quote_cash(
    frame: &HindsightFrame,
    path: ExecutablePath,
    quantity: Decimal,
    fee_model: &QuadraticFeeModel,
    order_id: &str,
) -> Result<QuoteCash, HindsightError> {
    let quote = frame
        .market
        .quote(path, ExecutionTier::Quantity(quantity))?;
    if !quote.sufficient {
        return Err(crate::order_book::ExecutableBookError::Unsynchronized.into());
    }
    let mut fees = FeeAccumulatorBook::default();
    let mut net_cash = Decimal::ZERO;
    let mut fee_cost = Decimal::ZERO;
    for fill in quote.fills {
        let breakdown = fees.apply_fill(
            fee_model,
            order_id,
            path.action(),
            fill.price,
            fill.quantity,
            LiquidityRole::Taker,
        )?;
        net_cash += breakdown.net_cash_change;
        fee_cost += breakdown.net_fee;
    }
    Ok(QuoteCash {
        gross_cash: quote.gross_debit + quote.gross_proceeds,
        fee_cost,
        net_cash,
    })
}

fn transition_cash(
    frame: &HindsightFrame,
    from: OracleState,
    to: OracleState,
    quantity: Decimal,
    fee_model: &QuadraticFeeModel,
    index: usize,
) -> Result<(Decimal, Decimal), HindsightError> {
    if from == to {
        return Ok((Decimal::ZERO, Decimal::ZERO));
    }
    let mut cash = Decimal::ZERO;
    let mut fees = Decimal::ZERO;
    if from != OracleState::Flat {
        let path = match from {
            OracleState::Yes => ExecutablePath::YesSell,
            OracleState::No => ExecutablePath::NoSell,
            OracleState::Flat => unreachable!(),
        };
        let quote = quote_cash(
            frame,
            path,
            quantity,
            fee_model,
            &format!("oracle-{index}-{from:?}-close"),
        )?;
        cash += quote.net_cash;
        fees += quote.fee_cost;
    }
    if to != OracleState::Flat {
        let path = match to {
            OracleState::Yes => ExecutablePath::YesBuy,
            OracleState::No => ExecutablePath::NoBuy,
            OracleState::Flat => unreachable!(),
        };
        let quote = quote_cash(
            frame,
            path,
            quantity,
            fee_model,
            &format!("oracle-{index}-{to:?}-open"),
        )?;
        cash += quote.net_cash;
        fees += quote.fee_cost;
    }
    Ok((cash, fees))
}

fn intervals_overlap(left_start: u64, left_end: u64, right_start: u64, right_end: u64) -> bool {
    left_start <= right_end && right_start <= left_end
}

fn stable_id(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part.len().to_le_bytes());
        hasher.update(part.as_bytes());
    }
    format!("{:x}", hasher.finalize())
}

fn canonical_sha256<T: Serialize>(value: &T) -> String {
    let bytes = serde_json::to_vec(value).expect("serializable Phase 5 artifact");
    format!("{:x}", Sha256::digest(bytes))
}
