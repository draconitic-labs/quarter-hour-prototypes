use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::allocation::{AllocationMode, QuantityRounding};
use crate::fixed::{MoneyMicros, PercentMicros, PriceMicros, QuantityCenticontracts};
use crate::market::{Asset, ExecutableBook, Outcome};
use crate::order::{OwnedLifecycle, OwnedOrder, TargetDecision, TargetSide};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceFamily {
    Kalshi,
    Spot,
    OfficialReference,
    Derivative,
    Oracle,
    SolanaRpc,
    Route,
    Flow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceStatus {
    Connecting,
    Ready,
    Stale,
    Degraded,
    Faulted,
}

/// Aggressor direction retained from an external venue trade print.  This is
/// deliberately distinct from price movement: a quote moving upward is not a
/// fabricated buy trade, and a trade with unknown direction stays unknown.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TradeAggressor {
    Buy,
    Sell,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum SourceValue {
    Spot {
        price: f64,
        bid: Option<f64>,
        ask: Option<f64>,
        signed_flow: f64,
    },
    /// A measured external quote. Quantities remain optional because some
    /// providers publish a truthful BBO without size; absence is preferable to
    /// the old synthetic 1.0/1.0 depth.
    ExternalBook {
        price: f64,
        bid: Option<f64>,
        ask: Option<f64>,
        bid_quantity: Option<f64>,
        ask_quantity: Option<f64>,
    },
    /// One causally ordered external trade print.
    ExternalTrade {
        trade_id: String,
        price: f64,
        quantity: f64,
        aggressor: TradeAggressor,
    },
    /// One causally ordered Kalshi trade in the exact wire outcome coordinate.
    KalshiTrade {
        trade_id: String,
        outcome: Outcome,
        /// Whether the taker lifted this outcome's ask or hit its bid. The
        /// outcome coordinate alone is not signed flow: selling YES is
        /// economically directional toward NO, and vice versa.
        #[serde(default)]
        aggressor: TradeAggressor,
        price: PriceMicros,
        quantity: QuantityCenticontracts,
        sequence: Option<u64>,
    },
    /// One reconciled public order-book delta plus the exact post-delta
    /// executable ladder. Keeping the post-state on the ordered event prevents
    /// several changes received in one evaluator poll from collapsing into the
    /// final ladder before path features see them.
    KalshiBookDelta {
        outcome: Outcome,
        price: PriceMicros,
        quantity_delta: i64,
        sequence: u64,
        book: ExecutableBook,
    },
    /// Explicit boundary between invalid/gapped Kalshi book epochs. A later
    /// snapshot may be compared only with states from the recovered epoch.
    KalshiBookReset,
    Reference {
        value: f64,
        official: bool,
        /// Official running average for the active final 60-second settlement
        /// window, when supplied by the reference channel.
        window_average: Option<f64>,
        /// Number of official seconds represented by `window_average`.
        window_count: Option<u32>,
    },
    KalshiBook {
        book: ExecutableBook,
    },
    Rpc {
        processed_slot: u64,
        confirmed_slot: u64,
        finalized_slot: u64,
        commitment: f64,
        fork_epoch: u64,
    },
    Route {
        best_margin: f64,
        capacity: f64,
        defect: f64,
    },
    Flow {
        signed_intensity: f64,
        impact_efficiency: f64,
    },
    Heartbeat,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceSnapshot {
    pub source_id: String,
    pub asset: Asset,
    pub family: SourceFamily,
    pub source_time_ms: Option<i64>,
    pub received_at_ns: u64,
    pub version: u64,
    pub status: SourceStatus,
    pub value: SourceValue,
}

impl SourceSnapshot {
    #[must_use]
    pub fn age_ms(&self, now_ns: u64) -> u64 {
        now_ns.saturating_sub(self.received_at_ns) / 1_000_000
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct AccountSnapshot {
    pub available_balance: MoneyMicros,
    pub portfolio_value: MoneyMicros,
    pub yes_position: QuantityCenticontracts,
    pub no_position: QuantityCenticontracts,
    pub owned_orders: Vec<OwnedOrder>,
    pub last_fill: Option<String>,
    pub reconciled_at_ns: u64,
    pub unowned_position_conflict: bool,
    pub owned_lifecycle: Option<OwnedLifecycle>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CausalMarketState {
    pub asset: Asset,
    pub active_ticker: Option<String>,
    /// Market open instant converted into this process's monotonic millisecond
    /// domain at discovery.
    #[serde(default)]
    pub open_time_ms: Option<i64>,
    /// Monotonic-process deadline in milliseconds. Exchange wall-clock close
    /// times are converted at ingress so NTP/wall-clock changes cannot extend
    /// or shorten an already installed market interval.
    pub close_time_ms: Option<i64>,
    pub strike: Option<f64>,
    pub settlement_decimals: u32,
    pub equality_resolves_yes: bool,
    pub quantity_step: QuantityCenticontracts,
    pub fractional_trading_enabled: bool,
    pub kalshi_book: ExecutableBook,
    pub account: AccountSnapshot,
    pub reference_value: Option<f64>,
    pub reference_official: bool,
    pub reference_window_average: Option<f64>,
    pub reference_window_count: Option<u32>,
    pub sources: BTreeMap<String, SourceSnapshot>,
    /// Time each typed source observation became visible to the evaluator.
    /// This is distinct from the source event and transport receive clocks.
    pub source_publication_ns: BTreeMap<String, u64>,
    pub version: u64,
    pub now_ns: u64,
    pub wall_time_ms: i64,
}

impl CausalMarketState {
    #[must_use]
    pub fn empty(asset: Asset, now_ns: u64) -> Self {
        Self {
            asset,
            active_ticker: None,
            open_time_ms: None,
            close_time_ms: None,
            strike: None,
            settlement_decimals: 4,
            equality_resolves_yes: true,
            quantity_step: QuantityCenticontracts::from_raw(1),
            fractional_trading_enabled: true,
            kalshi_book: ExecutableBook::default(),
            account: AccountSnapshot::default(),
            reference_value: None,
            reference_official: false,
            reference_window_average: None,
            reference_window_count: None,
            sources: BTreeMap::new(),
            source_publication_ns: BTreeMap::new(),
            version: 0,
            now_ns,
            wall_time_ms: 0,
        }
    }

    pub fn publish(&mut self, mut snapshot: SourceSnapshot) {
        if snapshot.asset != self.asset {
            return;
        }
        if let Some(previous) = self.sources.get(&snapshot.source_id) {
            let status_only_projection = snapshot.status != previous.status
                && snapshot.family == previous.family
                && snapshot.source_time_ms == previous.source_time_ms
                && snapshot.received_at_ns == previous.received_at_ns
                && snapshot.version == previous.version
                && snapshot.value == previous.value;
            if status_only_projection {
                self.version = self.version.saturating_add(1);
                if let Some(retained) = self.sources.get_mut(&snapshot.source_id) {
                    retained.status = snapshot.status;
                }
                return;
            }
            let incoming_heartbeat = matches!(&snapshot.value, SourceValue::Heartbeat);
            let previous_heartbeat = matches!(&previous.value, SourceValue::Heartbeat);
            let fresh_typed_recovery = !incoming_heartbeat
                && !previous_heartbeat
                && previous.status != SourceStatus::Ready
                && snapshot.status == SourceStatus::Ready
                && snapshot.received_at_ns > previous.received_at_ns;
            if !fresh_typed_recovery
                && !incoming_heartbeat
                && !previous_heartbeat
                && (snapshot.version < previous.version
                    || snapshot.received_at_ns < previous.received_at_ns)
            {
                return;
            }
        }
        if matches!(&snapshot.value, SourceValue::Heartbeat) {
            self.source_publication_ns.insert(
                snapshot.source_id.clone(),
                self.now_ns.max(snapshot.received_at_ns),
            );
            if let Some(previous) = self.sources.get_mut(&snapshot.source_id) {
                if matches!(previous.value, SourceValue::Heartbeat) {
                    // A liveness-only source (the private account projection)
                    // has no separate data observation to preserve.
                    previous.received_at_ns = snapshot.received_at_ns;
                    if snapshot.source_time_ms.is_some() {
                        previous.source_time_ms = snapshot.source_time_ms;
                    }
                    previous.version = snapshot.version;
                }
                previous.status = snapshot.status;
                return;
            }
            self.sources.insert(snapshot.source_id.clone(), snapshot);
            return;
        }
        if matches!(
            &snapshot.value,
            SourceValue::Reference {
                official: false,
                ..
            }
        ) && self.reference_official
        {
            return;
        }
        self.source_publication_ns.insert(
            snapshot.source_id.clone(),
            self.now_ns.max(snapshot.received_at_ns),
        );
        if self.reference_official
            && let SourceValue::Reference {
                official: true,
                window_average,
                window_count,
                ..
            } = &mut snapshot.value
            && self.reference_window_count.is_some_and(|current_count| {
                window_count.is_none_or(|incoming_count| incoming_count < current_count)
            })
        {
            *window_average = self.reference_window_average;
            *window_count = self.reference_window_count;
        }
        self.version = self.version.max(snapshot.version).saturating_add(1);
        match &snapshot.value {
            SourceValue::KalshiBook { book } => self.kalshi_book = book.clone(),
            SourceValue::Reference {
                value,
                official,
                window_average,
                window_count,
            } => {
                self.reference_value = Some(*value);
                self.reference_official = *official;
                self.reference_window_average = *window_average;
                self.reference_window_count = *window_count;
            }
            _ => {}
        }
        self.sources.insert(snapshot.source_id.clone(), snapshot);
    }
}

#[cfg(test)]
mod tests {
    use super::{CausalMarketState, SourceFamily, SourceSnapshot, SourceStatus, SourceValue};
    use crate::Asset;

    fn reference(value: f64, official: bool, version: u64) -> SourceSnapshot {
        SourceSnapshot {
            source_id: "settlement-reference-state".to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::OfficialReference,
            source_time_ms: None,
            received_at_ns: version,
            version,
            status: SourceStatus::Ready,
            value: SourceValue::Reference {
                value,
                official,
                window_average: official.then_some(value),
                window_count: official.then_some(1),
            },
        }
    }

    #[test]
    fn provisional_reference_cannot_clobber_official_interval_state() {
        let mut state = CausalMarketState::empty(Asset::Btc, 0);
        state.publish(reference(100.0, false, 1));
        state.publish(reference(101.0, true, 2));
        state.publish(reference(99.0, false, 3));
        assert_eq!(state.reference_value, Some(101.0));
        assert!(state.reference_official);
        assert_eq!(state.reference_window_average, Some(101.0));
        assert_eq!(state.sources["settlement-reference-state"].version, 2);
    }

    #[test]
    fn official_reference_value_can_advance_without_regressing_final_window() {
        let mut state = CausalMarketState::empty(Asset::Btc, 0);
        state.publish(reference(101.0, true, 1));
        state.publish(SourceSnapshot {
            source_id: "settlement-reference-state".to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::OfficialReference,
            source_time_ms: None,
            received_at_ns: 2,
            version: 2,
            status: SourceStatus::Ready,
            value: SourceValue::Reference {
                value: 102.0,
                official: true,
                window_average: None,
                window_count: None,
            },
        });
        assert_eq!(state.reference_value, Some(102.0));
        assert_eq!(state.reference_window_average, Some(101.0));
        assert_eq!(state.reference_window_count, Some(1));
    }

    #[test]
    fn cross_asset_snapshot_is_rejected() {
        let mut state = CausalMarketState::empty(Asset::Btc, 0);
        let mut wrong = reference(150.0, true, 1);
        wrong.asset = Asset::Sol;
        state.publish(wrong);
        assert!(state.sources.is_empty());
        assert_eq!(state.reference_value, None);
    }

    #[test]
    fn transport_heartbeat_cannot_launder_typed_data_age_or_version() {
        let mut state = CausalMarketState::empty(Asset::Btc, 1_000_000_000);
        let mut spot = reference(100.0, false, 7);
        spot.source_id = "coinbase-spot".to_owned();
        spot.family = SourceFamily::Spot;
        spot.source_time_ms = Some(123);
        spot.received_at_ns = 1_000_000_000;
        spot.value = SourceValue::Spot {
            price: 100.0,
            bid: Some(99.0),
            ask: Some(101.0),
            signed_flow: 0.5,
        };
        state.publish(spot);
        state.publish(SourceSnapshot {
            source_id: "coinbase-spot".to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: None,
            received_at_ns: 2_000_000_000,
            version: 7,
            status: SourceStatus::Ready,
            value: SourceValue::Heartbeat,
        });
        let retained = &state.sources["coinbase-spot"];
        assert_eq!(retained.version, 7);
        assert_eq!(retained.source_time_ms, Some(123));
        assert_eq!(retained.received_at_ns, 1_000_000_000);
        assert!(matches!(retained.value, SourceValue::Spot { .. }));
    }

    #[test]
    fn older_local_typed_snapshot_cannot_regress_the_causal_right_endpoint() {
        let mut state = CausalMarketState::empty(Asset::Btc, 2_000_000_000);
        let mut newest = reference(101.0, false, 7);
        newest.source_id = "coinbase-spot".to_owned();
        newest.family = SourceFamily::Spot;
        newest.source_time_ms = Some(2_000);
        newest.received_at_ns = 2_000_000_000;
        newest.value = SourceValue::Spot {
            price: 101.0,
            bid: None,
            ask: None,
            signed_flow: 0.0,
        };
        state.publish(newest);

        let mut late = state.sources["coinbase-spot"].clone();
        late.version = 6;
        late.received_at_ns = 2_100_000_000;
        late.source_time_ms = Some(1_999);
        late.value = SourceValue::Spot {
            price: 99.0,
            bid: None,
            ask: None,
            signed_flow: 0.0,
        };
        state.publish(late);

        let retained = &state.sources["coinbase-spot"];
        assert_eq!(retained.version, 7);
        assert_eq!(retained.source_time_ms, Some(2_000));
        assert!(matches!(
            &retained.value,
            SourceValue::Spot { price: 101.0, .. }
        ));

        let mut causally_new_late_event = retained.clone();
        causally_new_late_event.version = 8;
        causally_new_late_event.received_at_ns = 2_100_000_000;
        causally_new_late_event.source_time_ms = Some(1_999);
        causally_new_late_event.value = SourceValue::Spot {
            price: 102.0,
            bid: None,
            ask: None,
            signed_flow: 0.0,
        };
        state.publish(causally_new_late_event);
        assert_eq!(state.sources["coinbase-spot"].version, 8);
        assert_eq!(state.sources["coinbase-spot"].source_time_ms, Some(1_999));
    }

    #[test]
    fn typed_status_projection_does_not_refresh_the_data_publication_clock() {
        let mut state = CausalMarketState::empty(Asset::Btc, 10);
        state.publish(SourceSnapshot {
            source_id: "coinbase-spot".to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: Some(1_000),
            received_at_ns: 5,
            version: 7,
            status: SourceStatus::Ready,
            value: SourceValue::Spot {
                price: 100.0,
                bid: Some(99.0),
                ask: Some(101.0),
                signed_flow: 0.0,
            },
        });
        let publication_ns = state.source_publication_ns["coinbase-spot"];
        let version = state.version;
        state.now_ns = 20;
        let mut projection = state.sources["coinbase-spot"].clone();
        projection.status = SourceStatus::Faulted;
        state.publish(projection);

        let retained = &state.sources["coinbase-spot"];
        assert_eq!(retained.status, SourceStatus::Faulted);
        assert_eq!(retained.version, 7);
        assert_eq!(retained.received_at_ns, 5);
        assert_eq!(state.source_publication_ns["coinbase-spot"], publication_ns);
        assert_eq!(state.version, version.saturating_add(1));

        state.now_ns = 30;
        state.publish(SourceSnapshot {
            source_id: "coinbase-spot".to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: Some(1_001),
            received_at_ns: 25,
            version: 1,
            status: SourceStatus::Ready,
            value: SourceValue::Spot {
                price: 102.0,
                bid: Some(101.0),
                ask: Some(103.0),
                signed_flow: 0.0,
            },
        });
        let recovered = &state.sources["coinbase-spot"];
        assert_eq!(recovered.status, SourceStatus::Ready);
        assert_eq!(recovered.version, 1);
        assert_eq!(recovered.received_at_ns, 25);
        assert!(state.source_publication_ns["coinbase-spot"] > publication_ns);
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[allow(clippy::struct_excessive_bools)]
pub struct UiSnapshot {
    pub runtime: String,
    pub profile_id: String,
    pub strategy_id: String,
    pub mechanism_name: String,
    pub mechanism_form: String,
    pub mechanism_description: String,
    pub display_name: String,
    pub asset: Asset,
    pub environment: String,
    pub active_ticker: Option<String>,
    pub contract_generation: u64,
    pub market_clock_ms: i64,
    pub causal_cut_ns: u64,
    pub time_to_close_ms: Option<i64>,
    pub strike: Option<f64>,
    pub settlement_decimals: u32,
    pub equality_resolves_yes: bool,
    pub enabled: bool,
    pub allocation_mode: AllocationMode,
    pub preferred_funds: MoneyMicros,
    pub preferred_percent: PercentMicros,
    pub quantity_rounding: QuantityRounding,
    pub effective_allocation: MoneyMicros,
    pub minimum_executable_debit: Option<MoneyMicros>,
    pub computed_quantity: Option<QuantityCenticontracts>,
    pub computed_notional: Option<MoneyMicros>,
    pub computed_fee: Option<MoneyMicros>,
    pub computed_debit: Option<MoneyMicros>,
    pub allocation_overage: Option<MoneyMicros>,
    pub venue_minimum_promoted: bool,
    pub sizing_balance_constrained: bool,
    pub sizing_capacity_constrained: bool,
    pub quantity_step: QuantityCenticontracts,
    pub fractional_trading_enabled: bool,
    pub available_balance: MoneyMicros,
    pub portfolio_value: MoneyMicros,
    pub yes_position: QuantityCenticontracts,
    pub no_position: QuantityCenticontracts,
    pub owned_lifecycle_kind: Option<crate::order::LifecycleKind>,
    pub owned_lifecycle_exit_basis: Option<crate::order::LifecycleExitBasis>,
    pub owned_lifecycle_candidate_id: Option<String>,
    pub owned_lifecycle_deadline_ms: Option<i64>,
    pub owned_lifecycle_side: Option<TargetSide>,
    pub owned_lifecycle_quantity: Option<QuantityCenticontracts>,
    pub desired_side: TargetSide,
    pub strength: f64,
    pub gross_edge: f64,
    pub expected_net: MoneyMicros,
    pub lifecycle_kind: Option<crate::order::LifecycleKind>,
    pub lifecycle_exit_basis: Option<crate::order::LifecycleExitBasis>,
    pub lifecycle_candidate_id: Option<String>,
    pub lifecycle_deadline_ms: Option<i64>,
    pub lifecycle_entry_average_price: Option<PriceMicros>,
    pub predicted_exit_average_price: Option<PriceMicros>,
    pub lifecycle_entry_fee: Option<MoneyMicros>,
    pub lifecycle_entry_balance_rounding_cost: Option<MoneyMicros>,
    pub lifecycle_exit_fee: Option<MoneyMicros>,
    pub lifecycle_exit_balance_rounding_cost: Option<MoneyMicros>,
    pub lifecycle_uncertainty_cost: Option<MoneyMicros>,
    pub lifecycle_economic_margin_cost: Option<MoneyMicros>,
    pub preferred_price: Option<PriceMicros>,
    pub decision_version: u64,
    pub decision_horizon_ms: u64,
    pub strategy_reason: String,
    pub mandatory_source_ages_ms: BTreeMap<String, u64>,
    pub source_statuses: BTreeMap<String, SourceStatus>,
    pub source_versions: BTreeMap<String, u64>,
    /// Compact typed public values consumed by the evaluator. These contain
    /// market observations only, never credentials or transport payloads.
    #[serde(default)]
    pub source_values: BTreeMap<String, SourceValue>,
    pub owned_orders: Vec<OwnedOrder>,
    pub latest_events: Vec<String>,
    pub fault: Option<String>,
    #[serde(default)]
    pub continuity_degraded: bool,
    #[serde(default)]
    pub continuity_detail: Option<String>,
    /// True when the profile's required public observations are present and
    /// fresh, independently of whether the current executable book geometry
    /// permits a new entry.
    #[serde(default)]
    pub mandatory_public_data_ready: bool,
    pub source_ready: bool,
    pub private_stream_ready: bool,
    pub evaluator_p99_us: u64,
    #[serde(default)]
    pub source_admission_p99_us: u64,
    #[serde(default)]
    pub source_admission_max_us: u64,
    #[serde(default)]
    pub poll_path_p99_us: u64,
    #[serde(default)]
    pub poll_path_max_us: u64,
    #[serde(default)]
    pub owner_apply_p99_us: u64,
    #[serde(default)]
    pub owner_apply_max_us: u64,
    #[serde(default)]
    pub gateway_mutation_p99_us: u64,
    #[serde(default)]
    pub gateway_mutation_max_us: u64,
    #[serde(default)]
    pub ordered_public_events_admitted: u64,
    #[serde(default)]
    pub ordered_public_queue_peak: u64,
    pub state_version: u64,
    pub last_decision_age_ms: Option<u64>,
    pub last_fill: Option<String>,
    pub reference_price: Option<f64>,
    pub reference_official: bool,
    pub reference_window_average: Option<f64>,
    pub reference_window_count: Option<u32>,
    pub market_yes_bid: Option<PriceMicros>,
    pub market_yes_ask: Option<PriceMicros>,
    pub market_yes_bid_quantity: Option<QuantityCenticontracts>,
    pub market_yes_ask_quantity: Option<QuantityCenticontracts>,
    pub market_book_version: u64,
    pub can_enable: bool,
    pub unowned_position_conflict: bool,
    pub ownership_ambiguity: crate::order::Ambiguity,
    pub rollover_pending_enable: bool,
}

impl Default for UiSnapshot {
    fn default() -> Self {
        Self {
            runtime: "Booting".to_owned(),
            profile_id: String::new(),
            strategy_id: String::new(),
            mechanism_name: String::new(),
            mechanism_form: String::new(),
            mechanism_description: String::new(),
            display_name: String::new(),
            asset: Asset::Btc,
            environment: "production".to_owned(),
            active_ticker: None,
            contract_generation: 1,
            market_clock_ms: 0,
            causal_cut_ns: 0,
            time_to_close_ms: None,
            strike: None,
            settlement_decimals: 4,
            equality_resolves_yes: true,
            enabled: false,
            allocation_mode: AllocationMode::Fixed,
            preferred_funds: MoneyMicros::from_raw(100_000),
            preferred_percent: PercentMicros::from_raw(1_000_000),
            quantity_rounding: QuantityRounding::Nearest,
            effective_allocation: MoneyMicros::from_raw(100_000),
            minimum_executable_debit: None,
            computed_quantity: None,
            computed_notional: None,
            computed_fee: None,
            computed_debit: None,
            allocation_overage: None,
            venue_minimum_promoted: false,
            sizing_balance_constrained: false,
            sizing_capacity_constrained: false,
            quantity_step: QuantityCenticontracts::from_raw(1),
            fractional_trading_enabled: true,
            available_balance: MoneyMicros::ZERO,
            portfolio_value: MoneyMicros::ZERO,
            yes_position: QuantityCenticontracts::ZERO,
            no_position: QuantityCenticontracts::ZERO,
            owned_lifecycle_kind: None,
            owned_lifecycle_exit_basis: None,
            owned_lifecycle_candidate_id: None,
            owned_lifecycle_deadline_ms: None,
            owned_lifecycle_side: None,
            owned_lifecycle_quantity: None,
            desired_side: TargetSide::Flat,
            strength: 0.0,
            gross_edge: 0.0,
            expected_net: MoneyMicros::ZERO,
            lifecycle_kind: None,
            lifecycle_exit_basis: None,
            lifecycle_candidate_id: None,
            lifecycle_deadline_ms: None,
            lifecycle_entry_average_price: None,
            predicted_exit_average_price: None,
            lifecycle_entry_fee: None,
            lifecycle_entry_balance_rounding_cost: None,
            lifecycle_exit_fee: None,
            lifecycle_exit_balance_rounding_cost: None,
            lifecycle_uncertainty_cost: None,
            lifecycle_economic_margin_cost: None,
            preferred_price: None,
            decision_version: 0,
            decision_horizon_ms: 0,
            strategy_reason: "waiting for market data".to_owned(),
            mandatory_source_ages_ms: BTreeMap::new(),
            source_statuses: BTreeMap::new(),
            source_versions: BTreeMap::new(),
            source_values: BTreeMap::new(),
            owned_orders: Vec::new(),
            latest_events: Vec::new(),
            fault: None,
            continuity_degraded: false,
            continuity_detail: None,
            mandatory_public_data_ready: false,
            source_ready: false,
            private_stream_ready: false,
            evaluator_p99_us: 0,
            source_admission_p99_us: 0,
            source_admission_max_us: 0,
            poll_path_p99_us: 0,
            poll_path_max_us: 0,
            owner_apply_p99_us: 0,
            owner_apply_max_us: 0,
            gateway_mutation_p99_us: 0,
            gateway_mutation_max_us: 0,
            ordered_public_events_admitted: 0,
            ordered_public_queue_peak: 0,
            state_version: 0,
            last_decision_age_ms: None,
            last_fill: None,
            reference_price: None,
            reference_official: false,
            reference_window_average: None,
            reference_window_count: None,
            market_yes_bid: None,
            market_yes_ask: None,
            market_yes_bid_quantity: None,
            market_yes_ask_quantity: None,
            market_book_version: 0,
            can_enable: false,
            unowned_position_conflict: false,
            ownership_ambiguity: crate::order::Ambiguity::None,
            rollover_pending_enable: false,
        }
    }
}

impl From<&TargetDecision> for (TargetSide, f64, f64, MoneyMicros, String) {
    fn from(decision: &TargetDecision) -> Self {
        (
            decision.side,
            decision.strength,
            decision.gross_edge,
            decision.expected_net,
            decision.reason.clone(),
        )
    }
}

#[allow(dead_code)]
fn _outcome_from_positions(side: TargetSide) -> Option<Outcome> {
    side.outcome()
}
