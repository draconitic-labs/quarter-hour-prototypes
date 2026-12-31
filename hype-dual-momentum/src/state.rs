use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    account::{AccountOrder, AccountTruth},
    causal_event::ContinuityState as CausalContinuity,
    circular_history::CircularHistory,
    domain::{
        AccountPosition, BenchmarkObservation, BookDelta, BookSide, BookSnapshot, ContractSide,
        FillUpdate, KalshiBookState, KalshiMarketDefinition, MarketLifecycleState, NativeMetric,
        NormalizedEvent, NormalizedEventKind, OrderAction, OrderStatus, PriceLevel,
        SourceHealthEvent, SourceHealthState, SourceRole,
    },
    ingest::{IngestPayload, Level, QuantitySemantics},
    order_book::{ExecutableMarketState, PriceBook},
    settlement::FinalMinuteAccumulator,
};

const PATH_HISTORY_CAPACITY: usize = 20_000;
const PROVENANCE_CAPACITY: usize = 4_096;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimedPoint {
    pub monotonic_ns: u64,
    pub value: Decimal,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimedMetric {
    pub monotonic_ns: u64,
    pub value: Decimal,
    pub unit: String,
    pub dimensions: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ContractGenerationState {
    pub definition: Option<KalshiMarketDefinition>,
    pub series_ticker: Option<String>,
    pub event_ticker: Option<String>,
    pub market_ticker: Option<String>,
    pub rule_text: Option<String>,
    pub open_time: Option<DateTime<Utc>>,
    pub close_time: Option<DateTime<Utc>>,
    pub lifecycle: Option<MarketLifecycleState>,
    pub price_grid: Option<crate::contract_registry::PriceGrid>,
    pub quantity_increment: Option<Decimal>,
    pub generation: u64,
    pub source_event_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KalshiExecutableState {
    pub market_ticker: Option<String>,
    pub yes_book: PriceBook,
    pub four_sided_book: Option<KalshiBookState>,
    pub executable_paths: Option<ExecutableMarketState>,
    pub executable_path_error: Option<String>,
    pub synchronized: bool,
    pub probability_history: CircularHistory<TimedPoint>,
    pub last_event_id: Option<String>,
}

impl Default for KalshiExecutableState {
    fn default() -> Self {
        Self {
            market_ticker: None,
            yes_book: PriceBook::default(),
            four_sided_book: None,
            executable_paths: None,
            executable_path_error: None,
            synchronized: false,
            probability_history: CircularHistory::with_capacity(PATH_HISTORY_CAPACITY),
            last_event_id: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OfficialBenchmarkState {
    pub latest: Option<BenchmarkObservation>,
    pub raw_history: CircularHistory<TimedPoint>,
    pub final_minute: FinalMinuteAccumulator,
    pub last_event_id: Option<String>,
}

impl Default for OfficialBenchmarkState {
    fn default() -> Self {
        Self {
            latest: None,
            raw_history: CircularHistory::with_capacity(PATH_HISTORY_CAPACITY),
            final_minute: FinalMinuteAccumulator::new(60),
            last_event_id: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchmarkReplicaState {
    pub latest: Option<Decimal>,
    pub history: CircularHistory<TimedPoint>,
    pub parent_event_ids: Vec<String>,
    pub last_event_id: Option<String>,
}

impl Default for BenchmarkReplicaState {
    fn default() -> Self {
        Self {
            latest: None,
            history: CircularHistory::with_capacity(PATH_HISTORY_CAPACITY),
            parent_event_ids: Vec::new(),
            last_event_id: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NamedBookState {
    pub source_id: String,
    pub instrument: String,
    pub book: PriceBook,
    pub trade_history: CircularHistory<TimedPoint>,
    pub synchronized: bool,
    pub last_event_id: Option<String>,
}

impl NamedBookState {
    fn new(source_id: String, instrument: String) -> Self {
        Self {
            source_id,
            instrument,
            book: PriceBook::default(),
            trade_history: CircularHistory::with_capacity(PATH_HISTORY_CAPACITY),
            synchronized: false,
            last_event_id: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativePerpetualState {
    pub path: NamedBookState,
    pub mark: Option<Decimal>,
    pub oracle: Option<Decimal>,
    pub funding: Option<Decimal>,
    pub open_interest: Option<Decimal>,
    pub premium: Option<Decimal>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OptionalProbabilityState {
    pub source_id: Option<String>,
    pub instrument: Option<String>,
    pub book: PriceBook,
    pub history: CircularHistory<TimedPoint>,
    pub last_event_id: Option<String>,
}

impl Default for OptionalProbabilityState {
    fn default() -> Self {
        Self {
            source_id: None,
            instrument: None,
            book: PriceBook::default(),
            history: CircularHistory::with_capacity(PATH_HISTORY_CAPACITY),
            last_event_id: None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SlowerRegimeState {
    pub metrics: BTreeMap<String, TimedMetric>,
    pub last_event_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SourceHealthRegistry {
    pub by_source: BTreeMap<String, SourceHealthEvent>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ClockState {
    pub seconds_remaining: Option<Decimal>,
    pub last_event_monotonic_ns: u64,
    pub last_event_receive_time: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateProvenance {
    pub state_version: u64,
    pub normalized_event_id: String,
    pub causal_event_id: Option<String>,
    pub source_id: String,
    pub monotonic_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotState {
    pub contract_generation: ContractGenerationState,
    pub kalshi_executable: KalshiExecutableState,
    pub account_truth: AccountTruth,
    pub predecessor_account_truth: BTreeMap<String, AccountTruth>,
    pub official_benchmark: OfficialBenchmarkState,
    pub benchmark_replica: BenchmarkReplicaState,
    pub constituents: BTreeMap<String, NamedBookState>,
    pub native_spot: Option<NamedBookState>,
    pub native_perpetual: Option<NativePerpetualState>,
    pub optional_probability: OptionalProbabilityState,
    pub slower_regime: SlowerRegimeState,
    pub source_health: SourceHealthRegistry,
    pub clock: ClockState,
    pub state_version: u64,
    pub provenance: CircularHistory<StateProvenance>,
}

impl Default for BotState {
    fn default() -> Self {
        Self {
            contract_generation: ContractGenerationState::default(),
            kalshi_executable: KalshiExecutableState::default(),
            account_truth: AccountTruth::default(),
            predecessor_account_truth: BTreeMap::new(),
            official_benchmark: OfficialBenchmarkState::default(),
            benchmark_replica: BenchmarkReplicaState::default(),
            constituents: BTreeMap::new(),
            native_spot: None,
            native_perpetual: None,
            optional_probability: OptionalProbabilityState::default(),
            slower_regime: SlowerRegimeState::default(),
            source_health: SourceHealthRegistry::default(),
            clock: ClockState::default(),
            state_version: 0,
            provenance: CircularHistory::with_capacity(PROVENANCE_CAPACITY),
        }
    }
}

impl BotState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply(&mut self, event: &NormalizedEvent) {
        self.clock.last_event_monotonic_ns = event.metadata.monotonic_ns;
        self.clock.last_event_receive_time = Some(event.metadata.receive_time);
        match &event.kind {
            NormalizedEventKind::CausalIngress(envelope) => {
                self.apply_causal(event, envelope);
            }
            NormalizedEventKind::ContractGeneration(contract) => {
                self.apply_contract_record(contract, event)
            }
            NormalizedEventKind::KalshiMarket(market) => {
                self.apply_market_definition(market, event)
            }
            NormalizedEventKind::KalshiBook(book) => self.apply_four_sided_book(book, event),
            NormalizedEventKind::BookSnapshot(snapshot) => {
                self.apply_legacy_snapshot(snapshot, event)
            }
            NormalizedEventKind::BookDelta(delta) => self.apply_legacy_delta(delta, event),
            NormalizedEventKind::Trade(_) => {}
            NormalizedEventKind::Benchmark(observation) => self.apply_official_observation(
                observation,
                event_id(event),
                event.metadata.monotonic_ns,
                &event.metadata.source_id,
            ),
            NormalizedEventKind::BenchmarkReplica(observation) => {
                self.benchmark_replica.latest = Some(observation.value);
                self.benchmark_replica.history.push(TimedPoint {
                    monotonic_ns: event.metadata.monotonic_ns,
                    value: observation.value,
                    source: event.metadata.source_id.clone(),
                });
                self.benchmark_replica.parent_event_ids = observation.parent_event_ids.clone();
                self.benchmark_replica.last_event_id = Some(event_id(event));
            }
            NormalizedEventKind::AccountPosition(position) => self
                .account_for_market_mut(&position.market_ticker)
                .apply_position(position, &event_id(event)),
            NormalizedEventKind::OwnOrder(order) => self.apply_owned_order(order, event),
            NormalizedEventKind::Fill(fill) => self
                .account_for_market_mut(&fill.market_ticker)
                .apply_fill(fill, &event_id(event)),
            NormalizedEventKind::AccountTarget(target) => self
                .account_for_market_mut(&target.market_ticker)
                .apply_target(target, &event_id(event)),
            NormalizedEventKind::CancelRequested(cancel) => self
                .account_for_market_mut(&cancel.market_ticker)
                .apply_cancel_requested(cancel, &event_id(event)),
            NormalizedEventKind::NativeMetric(metric) => self.apply_slower_metric(metric, event),
            NormalizedEventKind::SourceHealth(health) => {
                self.source_health
                    .by_source
                    .insert(health.source_id.clone(), health.clone());
            }
            NormalizedEventKind::MarketLifecycle(lifecycle) => {
                self.contract_generation.lifecycle = Some(lifecycle.state)
            }
            NormalizedEventKind::Timer(timer) => {
                self.clock.seconds_remaining = timer.seconds_remaining
            }
            NormalizedEventKind::RecoveryMarker(_) | NormalizedEventKind::OpaqueJson(_) => {}
        }
        self.publish_provenance(event);
    }

    pub fn current_market_ticker(&self) -> Option<&str> {
        self.contract_generation.market_ticker.as_deref()
    }

    pub fn market_definition(&self) -> Option<&KalshiMarketDefinition> {
        self.contract_generation.definition.as_ref()
    }

    pub fn signed_position(&self) -> Option<Decimal> {
        self.account_truth.signed_position()
    }

    pub fn official_benchmark_level(&self) -> Option<Decimal> {
        self.official_benchmark
            .latest
            .as_ref()
            .map(|value| value.value)
    }

    pub fn benchmark_replica_level(&self) -> Option<Decimal> {
        self.benchmark_replica.latest
    }

    pub fn kalshi_level(&self) -> Option<Decimal> {
        self.kalshi_executable
            .four_sided_book
            .as_ref()
            .and_then(kalshi_executable_center)
            .or_else(|| self.kalshi_executable.yes_book.midpoint())
    }

    pub fn source_is_usable(&self, source_id: &str) -> bool {
        self.source_health
            .by_source
            .get(source_id)
            .map(|health| {
                matches!(
                    health.state,
                    SourceHealthState::Healthy | SourceHealthState::Quiet
                )
            })
            .unwrap_or(false)
    }

    fn apply_market_definition(
        &mut self,
        market: &KalshiMarketDefinition,
        event: &NormalizedEvent,
    ) {
        let changed = self
            .contract_generation
            .market_ticker
            .as_deref()
            .map(|current| current != market.market_ticker)
            .unwrap_or(true);
        if changed {
            self.archive_predecessor_account(&market.market_ticker);
            self.contract_generation.generation =
                self.contract_generation.generation.saturating_add(1);
            self.kalshi_executable = KalshiExecutableState::default();
            self.official_benchmark.final_minute =
                FinalMinuteAccumulator::for_market(market.close_time);
            self.clock.seconds_remaining = None;
        }
        self.contract_generation.definition = Some(market.clone());
        self.contract_generation.series_ticker = Some(market.series_ticker.clone());
        self.contract_generation.event_ticker = Some(market.event_ticker.clone());
        self.contract_generation.market_ticker = Some(market.market_ticker.clone());
        self.contract_generation.rule_text = Some(market.settlement_source_text.clone());
        self.contract_generation.open_time = Some(market.open_time);
        self.contract_generation.close_time = Some(market.close_time);
        self.contract_generation.price_grid = Some(uniform_price_grid(market.price_increment));
        self.contract_generation.quantity_increment = Some(market.quantity_increment);
        self.contract_generation.source_event_id = Some(event_id(event));
    }

    fn apply_contract_record(
        &mut self,
        contract: &crate::contract_registry::ContractRecord,
        event: &NormalizedEvent,
    ) {
        let market = KalshiMarketDefinition {
            series_ticker: contract.series_ticker.clone(),
            event_ticker: contract.event_ticker.clone(),
            market_ticker: contract.market_ticker.clone(),
            yes_predicate_hash: contract.rule.sha256.clone(),
            open_time: contract.lifecycle.open_time,
            close_time: contract.lifecycle.close_time,
            settlement_source_text: contract.rule.exact_text.clone(),
            benchmark_product_id: contract.settlement_source.identifier.clone(),
            strike: contract.opening_reference.value(),
            price_increment: contract.price_grid.increment,
            quantity_increment: contract.quantity_increment,
            rule_hash: contract.rule.sha256.clone(),
            tradable: matches!(contract.lifecycle.status.as_str(), "open" | "active")
                && matches!(contract.exchange.market_status.as_str(), "open" | "active"),
        };
        self.apply_market_definition(&market, event);
        self.contract_generation.price_grid = Some(contract.price_grid.clone());
        self.contract_generation.quantity_increment = Some(contract.quantity_increment);
        self.contract_generation.lifecycle = match contract.lifecycle.status.as_str() {
            "open" | "active" => Some(MarketLifecycleState::Open),
            "closed" => Some(MarketLifecycleState::Closed),
            "settled" => Some(MarketLifecycleState::Settled),
            "voided" => Some(MarketLifecycleState::Voided),
            _ => Some(MarketLifecycleState::Discovered),
        };
    }

    fn apply_four_sided_book(&mut self, book: &KalshiBookState, event: &NormalizedEvent) {
        self.kalshi_executable.market_ticker = Some(book.market_ticker.clone());
        self.kalshi_executable.synchronized = book.synchronized;
        self.kalshi_executable.four_sided_book = Some(book.clone());
        self.kalshi_executable.last_event_id = Some(event_id(event));
        if let (Some(grid), Some(quantity_increment)) = (
            self.contract_generation.price_grid.as_ref(),
            self.contract_generation.quantity_increment,
        ) {
            let result = if let Some(paths) = self.kalshi_executable.executable_paths.as_mut() {
                paths.update(book, grid, event_id(event), event.metadata.monotonic_ns)
            } else {
                ExecutableMarketState::from_binary_book(
                    book,
                    grid,
                    quantity_increment,
                    event_id(event),
                    event.metadata.monotonic_ns,
                )
                .map(|paths| self.kalshi_executable.executable_paths = Some(paths))
            };
            match result {
                Ok(()) => self.kalshi_executable.executable_path_error = None,
                Err(error) => {
                    self.kalshi_executable.executable_paths = None;
                    self.kalshi_executable.executable_path_error = Some(error.to_string());
                }
            }
        }
        if let Some(center) = kalshi_executable_center(book) {
            self.kalshi_executable.probability_history.push(TimedPoint {
                monotonic_ns: event.metadata.monotonic_ns,
                value: center,
                source: event.metadata.source_id.clone(),
            });
        }
    }

    fn apply_legacy_snapshot(&mut self, snapshot: &BookSnapshot, event: &NormalizedEvent) {
        if event.metadata.roles.contains(&SourceRole::ConstituentBook) {
            let path = self
                .constituents
                .entry(event.metadata.source_id.clone())
                .or_insert_with(|| {
                    NamedBookState::new(
                        event.metadata.source_id.clone(),
                        snapshot.instrument.clone(),
                    )
                });
            path.book.apply_snapshot(snapshot, event.metadata.sequence);
            path.synchronized = true;
            path.last_event_id = Some(event_id(event));
        }
    }

    fn apply_legacy_delta(&mut self, delta: &BookDelta, event: &NormalizedEvent) {
        if let Some(path) = self.constituents.get_mut(&event.metadata.source_id) {
            path.book.apply_delta(delta, event.metadata.sequence);
            path.last_event_id = Some(event_id(event));
        }
    }

    fn apply_causal(
        &mut self,
        event: &NormalizedEvent,
        envelope: &crate::causal_event::CausalEnvelope<IngestPayload>,
    ) {
        // A provider duplicate advances only the global receipt/provenance
        // clock. It cannot alter, invalidate, or double-count the named path.
        if envelope.continuity.state == CausalContinuity::Duplicate {
            return;
        }
        let causal_id = envelope.event_id.clone();
        match &envelope.payload {
            IngestPayload::MarketDiscovery {
                series_ticker,
                event_ticker,
                market_ticker,
                rule_text,
                open_time,
                close_time,
            } => {
                let changed = self.contract_generation.market_ticker.as_deref()
                    != Some(market_ticker.as_str());
                if changed {
                    self.archive_predecessor_account(market_ticker);
                    self.contract_generation.generation =
                        self.contract_generation.generation.saturating_add(1);
                    self.contract_generation.definition = None;
                    self.contract_generation.lifecycle = None;
                    self.kalshi_executable = KalshiExecutableState::default();
                    self.clock.seconds_remaining = None;
                }
                self.contract_generation.series_ticker = Some(series_ticker.clone());
                self.contract_generation.event_ticker = Some(event_ticker.clone());
                self.contract_generation.market_ticker = Some(market_ticker.clone());
                self.contract_generation.rule_text = Some(rule_text.clone());
                self.contract_generation.open_time = parse_time(open_time);
                self.contract_generation.close_time = parse_time(close_time);
                if let Some(close) = self.contract_generation.close_time {
                    self.official_benchmark.final_minute =
                        FinalMinuteAccumulator::for_market(close);
                }
                self.contract_generation.source_event_id = Some(causal_id);
            }
            IngestPayload::Lifecycle { state, .. } => {
                self.contract_generation.lifecycle = parse_lifecycle(state)
            }
            IngestPayload::BookSnapshot {
                instrument,
                bids,
                asks,
                checksum,
            } => self.apply_causal_book_snapshot(event, envelope, instrument, bids, asks, checksum),
            IngestPayload::BookDelta {
                instrument,
                side,
                price,
                quantity,
                semantics,
                checksum,
            } => self.apply_causal_book_delta(
                event, envelope, instrument, side, *price, *quantity, *semantics, checksum,
            ),
            IngestPayload::Ticker {
                instrument,
                bid,
                ask,
                last,
            } => {
                let center = (*bid + *ask) / Decimal::from(2u32);
                self.push_role_point(event, envelope, instrument, center, Some(*last));
            }
            IngestPayload::Trade {
                instrument, price, ..
            } => self.push_role_point(event, envelope, instrument, *price, None),
            IngestPayload::Benchmark {
                product_id,
                raw_value,
                trailing_average,
                trailing_count,
                ..
            } => {
                if event
                    .metadata
                    .roles
                    .contains(&SourceRole::OfficialBenchmark)
                {
                    let observation = BenchmarkObservation {
                        product_id: product_id.clone(),
                        value: *raw_value,
                        upstream_timestamp: envelope.provider_time,
                        sequence: envelope.sequence,
                        running_average: Some(*trailing_average),
                        running_count: Some(*trailing_count),
                    };
                    self.apply_official_observation(
                        &observation,
                        envelope.event_id.clone(),
                        envelope.local_receive_monotonic_ns,
                        &envelope.source_id,
                    );
                }
            }
            IngestPayload::OwnOrder {
                market_ticker,
                order_id,
                client_order_id,
                status,
                side,
                action,
                price,
                original_quantity,
                filled_quantity,
                remaining_quantity,
            } => {
                if let (Some(contract_side), Some(status)) =
                    (parse_contract_side(side), parse_order_status(status))
                {
                    self.account_for_market_mut(market_ticker)
                        .apply_order_fields(
                            AccountOrder {
                                order_id: order_id.clone(),
                                client_order_id: client_order_id.clone(),
                                transition_id: None,
                                target_version: None,
                                market_ticker: market_ticker.clone(),
                                contract_side,
                                action: action.as_deref().and_then(parse_order_action),
                                price_dollars: *price,
                                original_quantity: *original_quantity,
                                filled_quantity: *filled_quantity,
                                remaining_quantity: *remaining_quantity,
                                status,
                            },
                            &envelope.event_id,
                        );
                }
            }
            IngestPayload::Fill {
                market_ticker,
                fill_id,
                order_id,
                side,
                action,
                price,
                quantity,
                post_position,
            } => {
                if let (Some(contract_side), Some(action)) =
                    (parse_contract_side(side), parse_order_action(action))
                {
                    let fill = FillUpdate {
                        fill_id: fill_id.clone(),
                        order_id: order_id.clone(),
                        market_ticker: market_ticker.clone(),
                        contract_side,
                        action,
                        price_dollars: *price,
                        quantity: *quantity,
                        fee_dollars: Decimal::ZERO,
                    };
                    self.account_for_market_mut(market_ticker)
                        .apply_fill(&fill, &envelope.event_id);
                    let realized_pnl_dollars = self
                        .account_for_market_mut(market_ticker)
                        .realized_pnl_dollars;
                    let position = AccountPosition {
                        market_ticker: market_ticker.clone(),
                        signed_contracts: *post_position,
                        realized_pnl_dollars,
                    };
                    self.account_for_market_mut(market_ticker)
                        .apply_position(&position, &envelope.event_id);
                }
            }
            IngestPayload::Position {
                market_ticker,
                position,
                realized_pnl_dollars,
                fees_paid_dollars,
                ..
            } => {
                let account = self.account_for_market_mut(market_ticker);
                let realized = realized_pnl_dollars.unwrap_or(account.realized_pnl_dollars);
                account.apply_reconciliation_totals(*realized_pnl_dollars, *fees_paid_dollars);
                account.apply_position(
                    &AccountPosition {
                        market_ticker: market_ticker.clone(),
                        signed_contracts: *position,
                        realized_pnl_dollars: realized,
                    },
                    &envelope.event_id,
                );
            }
            IngestPayload::NativeContext {
                instrument,
                mark,
                oracle,
                funding,
                open_interest,
                premium,
            } => {
                let path = self
                    .native_perpetual
                    .get_or_insert_with(|| NativePerpetualState {
                        path: NamedBookState::new(envelope.source_id.clone(), instrument.clone()),
                        mark: None,
                        oracle: None,
                        funding: None,
                        open_interest: None,
                        premium: None,
                    });
                path.mark = Some(*mark);
                path.oracle = *oracle;
                path.funding = *funding;
                path.open_interest = *open_interest;
                path.premium = *premium;
                path.path.last_event_id = Some(envelope.event_id.clone());
            }
            IngestPayload::InstrumentMapping {
                market_kind,
                instrument,
                ..
            } => match market_kind.as_str() {
                "spot" => {
                    self.native_spot = Some(NamedBookState::new(
                        envelope.source_id.clone(),
                        instrument.clone(),
                    ))
                }
                "perpetual" => {
                    self.native_perpetual = Some(NativePerpetualState {
                        path: NamedBookState::new(envelope.source_id.clone(), instrument.clone()),
                        mark: None,
                        oracle: None,
                        funding: None,
                        open_interest: None,
                        premium: None,
                    })
                }
                _ => {}
            },
        }
    }

    fn apply_causal_book_snapshot(
        &mut self,
        event: &NormalizedEvent,
        envelope: &crate::causal_event::CausalEnvelope<IngestPayload>,
        instrument: &str,
        bids: &[Level],
        asks: &[Level],
        checksum: &Option<String>,
    ) {
        let snapshot = BookSnapshot {
            instrument: instrument.to_owned(),
            bids: domain_levels(bids),
            asks: domain_levels(asks),
            checksum: checksum.clone(),
        };
        let synchronized = envelope.continuity.state == CausalContinuity::Continuous;
        if event.metadata.roles.contains(&SourceRole::KalshiMarket) {
            self.kalshi_executable
                .yes_book
                .apply_snapshot(&snapshot, envelope.sequence);
            self.kalshi_executable.market_ticker = Some(instrument.to_owned());
            self.kalshi_executable.synchronized = synchronized;
            self.kalshi_executable.last_event_id = Some(envelope.event_id.clone());
            if let Some(mid) = self.kalshi_executable.yes_book.midpoint() {
                self.kalshi_executable
                    .probability_history
                    .push(point(envelope, mid));
            }
        } else if event.metadata.roles.contains(&SourceRole::ConstituentBook) {
            let path = self
                .constituents
                .entry(envelope.source_id.clone())
                .or_insert_with(|| {
                    NamedBookState::new(envelope.source_id.clone(), instrument.to_owned())
                });
            path.book.apply_snapshot(&snapshot, envelope.sequence);
            path.synchronized = synchronized;
            path.last_event_id = Some(envelope.event_id.clone());
        } else if event.metadata.roles.contains(&SourceRole::Derivatives) {
            let path = self
                .native_perpetual
                .get_or_insert_with(|| NativePerpetualState {
                    path: NamedBookState::new(envelope.source_id.clone(), instrument.to_owned()),
                    mark: None,
                    oracle: None,
                    funding: None,
                    open_interest: None,
                    premium: None,
                });
            path.path.book.apply_snapshot(&snapshot, envelope.sequence);
            path.path.synchronized = synchronized;
            path.path.last_event_id = Some(envelope.event_id.clone());
        } else if event.metadata.roles.contains(&SourceRole::NativeProtocol) {
            let path = self.native_spot.get_or_insert_with(|| {
                NamedBookState::new(envelope.source_id.clone(), instrument.to_owned())
            });
            path.book.apply_snapshot(&snapshot, envelope.sequence);
            path.synchronized = synchronized;
            path.last_event_id = Some(envelope.event_id.clone());
        } else if event
            .metadata
            .roles
            .contains(&SourceRole::IndependentProbability)
        {
            self.optional_probability.source_id = Some(envelope.source_id.clone());
            self.optional_probability.instrument = Some(instrument.to_owned());
            self.optional_probability
                .book
                .apply_snapshot(&snapshot, envelope.sequence);
            self.optional_probability.last_event_id = Some(envelope.event_id.clone());
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_causal_book_delta(
        &mut self,
        event: &NormalizedEvent,
        envelope: &crate::causal_event::CausalEnvelope<IngestPayload>,
        _instrument: &str,
        side: &str,
        price: Decimal,
        quantity: Decimal,
        semantics: QuantitySemantics,
        checksum: &Option<String>,
    ) {
        if envelope.continuity.state != CausalContinuity::Continuous {
            self.mark_role_unsynchronized(event, &envelope.source_id);
            return;
        }
        if event.metadata.roles.contains(&SourceRole::KalshiMarket) {
            let (book_side, yes_price) = if side == "no" {
                (BookSide::Ask, Decimal::ONE - price)
            } else {
                (BookSide::Bid, price)
            };
            apply_quantity(
                &mut self.kalshi_executable.yes_book,
                book_side,
                yes_price,
                quantity,
                semantics,
                checksum,
                envelope.sequence,
            );
            self.kalshi_executable.last_event_id = Some(envelope.event_id.clone());
            if let Some(mid) = self.kalshi_executable.yes_book.midpoint() {
                self.kalshi_executable
                    .probability_history
                    .push(point(envelope, mid));
            }
            return;
        }
        let Some(book_side) = parse_book_side(side) else {
            return;
        };
        if event.metadata.roles.contains(&SourceRole::ConstituentBook) {
            if let Some(path) = self.constituents.get_mut(&envelope.source_id) {
                apply_quantity(
                    &mut path.book,
                    book_side,
                    price,
                    quantity,
                    semantics,
                    checksum,
                    envelope.sequence,
                );
                path.last_event_id = Some(envelope.event_id.clone());
            }
        } else if event.metadata.roles.contains(&SourceRole::Derivatives) {
            if let Some(path) = self.native_perpetual.as_mut() {
                apply_quantity(
                    &mut path.path.book,
                    book_side,
                    price,
                    quantity,
                    semantics,
                    checksum,
                    envelope.sequence,
                );
                path.path.last_event_id = Some(envelope.event_id.clone());
            }
        } else if event.metadata.roles.contains(&SourceRole::NativeProtocol) {
            if let Some(path) = self.native_spot.as_mut() {
                apply_quantity(
                    &mut path.book,
                    book_side,
                    price,
                    quantity,
                    semantics,
                    checksum,
                    envelope.sequence,
                );
                path.last_event_id = Some(envelope.event_id.clone());
            }
        } else if event
            .metadata
            .roles
            .contains(&SourceRole::IndependentProbability)
        {
            apply_quantity(
                &mut self.optional_probability.book,
                book_side,
                price,
                quantity,
                semantics,
                checksum,
                envelope.sequence,
            );
            self.optional_probability.last_event_id = Some(envelope.event_id.clone());
        }
    }

    fn push_role_point(
        &mut self,
        event: &NormalizedEvent,
        envelope: &crate::causal_event::CausalEnvelope<IngestPayload>,
        instrument: &str,
        value: Decimal,
        _last: Option<Decimal>,
    ) {
        if event.metadata.roles.contains(&SourceRole::KalshiMarket) {
            self.kalshi_executable
                .probability_history
                .push(point(envelope, value));
            self.kalshi_executable.last_event_id = Some(envelope.event_id.clone());
        } else if event.metadata.roles.contains(&SourceRole::ConstituentBook) {
            let path = self
                .constituents
                .entry(envelope.source_id.clone())
                .or_insert_with(|| {
                    NamedBookState::new(envelope.source_id.clone(), instrument.to_owned())
                });
            path.trade_history.push(point(envelope, value));
            path.last_event_id = Some(envelope.event_id.clone());
        } else if event.metadata.roles.contains(&SourceRole::Derivatives) {
            let path = self
                .native_perpetual
                .get_or_insert_with(|| NativePerpetualState {
                    path: NamedBookState::new(envelope.source_id.clone(), instrument.to_owned()),
                    mark: None,
                    oracle: None,
                    funding: None,
                    open_interest: None,
                    premium: None,
                });
            path.path.trade_history.push(point(envelope, value));
            path.path.last_event_id = Some(envelope.event_id.clone());
        } else if event.metadata.roles.contains(&SourceRole::NativeProtocol) {
            let path = self.native_spot.get_or_insert_with(|| {
                NamedBookState::new(envelope.source_id.clone(), instrument.to_owned())
            });
            path.trade_history.push(point(envelope, value));
            path.last_event_id = Some(envelope.event_id.clone());
        } else if event
            .metadata
            .roles
            .contains(&SourceRole::IndependentProbability)
        {
            self.optional_probability.source_id = Some(envelope.source_id.clone());
            self.optional_probability.instrument = Some(instrument.to_owned());
            self.optional_probability
                .history
                .push(point(envelope, value));
            self.optional_probability.last_event_id = Some(envelope.event_id.clone());
        }
    }

    fn mark_role_unsynchronized(&mut self, event: &NormalizedEvent, source_id: &str) {
        if event.metadata.roles.contains(&SourceRole::KalshiMarket) {
            self.kalshi_executable.synchronized = false;
        } else if event.metadata.roles.contains(&SourceRole::ConstituentBook) {
            if let Some(path) = self.constituents.get_mut(source_id) {
                path.synchronized = false;
            }
        } else if event.metadata.roles.contains(&SourceRole::Derivatives) {
            if let Some(path) = self.native_perpetual.as_mut() {
                path.path.synchronized = false;
            }
        } else if event.metadata.roles.contains(&SourceRole::NativeProtocol) {
            if let Some(path) = self.native_spot.as_mut() {
                path.synchronized = false;
            }
        }
    }

    fn apply_official_observation(
        &mut self,
        observation: &BenchmarkObservation,
        event_id: String,
        monotonic_ns: u64,
        source_id: &str,
    ) {
        self.official_benchmark.latest = Some(observation.clone());
        self.official_benchmark.raw_history.push(TimedPoint {
            monotonic_ns,
            value: observation.value,
            source: source_id.to_owned(),
        });
        self.official_benchmark.last_event_id = Some(event_id);
        let _ = self
            .official_benchmark
            .final_minute
            .apply_official_observation(observation);
    }

    fn apply_slower_metric(&mut self, metric: &NativeMetric, event: &NormalizedEvent) {
        self.slower_regime.metrics.insert(
            format!("{}:{}", metric.namespace, metric.name),
            TimedMetric {
                monotonic_ns: event.metadata.monotonic_ns,
                value: metric.value,
                unit: metric.unit.clone(),
                dimensions: metric.dimensions.clone(),
            },
        );
        self.slower_regime.last_event_id = Some(event_id(event));
    }

    fn publish_provenance(&mut self, event: &NormalizedEvent) {
        self.state_version = self.state_version.saturating_add(1);
        let causal_event_id = match &event.kind {
            NormalizedEventKind::CausalIngress(envelope) => Some(envelope.event_id.clone()),
            _ => None,
        };
        self.provenance.push(StateProvenance {
            state_version: self.state_version,
            normalized_event_id: event_id(event),
            causal_event_id,
            source_id: event.metadata.source_id.clone(),
            monotonic_ns: event.metadata.monotonic_ns,
        });
    }

    fn archive_predecessor_account(&mut self, next_market_ticker: &str) {
        let prior_market = self.account_truth.market_ticker.clone();
        if let Some(prior_market) = prior_market {
            if prior_market != next_market_ticker {
                let prior = std::mem::take(&mut self.account_truth);
                self.predecessor_account_truth.insert(prior_market, prior);
            }
        }
    }

    fn account_for_market_mut(&mut self, market_ticker: &str) -> &mut AccountTruth {
        if self.contract_generation.market_ticker.as_deref() == Some(market_ticker)
            || (self.contract_generation.market_ticker.is_none()
                && self
                    .account_truth
                    .market_ticker
                    .as_deref()
                    .map(|current| current == market_ticker)
                    .unwrap_or(true))
        {
            &mut self.account_truth
        } else {
            self.predecessor_account_truth
                .entry(market_ticker.to_owned())
                .or_default()
        }
    }

    fn apply_owned_order(
        &mut self,
        order: &crate::domain::OwnOrderUpdate,
        event: &NormalizedEvent,
    ) {
        self.account_for_market_mut(&order.market_ticker)
            .apply_order(order, &event_id(event));
        if self.kalshi_executable.market_ticker.as_deref() == Some(order.market_ticker.as_str()) {
            if let Some(paths) = self.kalshi_executable.executable_paths.as_mut() {
                paths.observe_own_order(order, event_id(event), event.metadata.monotonic_ns);
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct ControllerSnapshot {
    pub state_version: u64,
    pub provenance: StateProvenance,
    pub state: Arc<BotState>,
}

#[derive(Debug, Default)]
pub struct VersionedStateStore {
    inner: RwLock<BotState>,
}

impl VersionedStateStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply(&self, event: &NormalizedEvent) {
        self.inner
            .write()
            .expect("state lock poisoned")
            .apply(event);
    }

    pub fn snapshot(&self) -> Option<ControllerSnapshot> {
        let state = self.inner.read().expect("state lock poisoned").clone();
        let provenance = state.provenance.back()?.clone();
        debug_assert_eq!(state.state_version, provenance.state_version);
        Some(ControllerSnapshot {
            state_version: state.state_version,
            provenance,
            state: Arc::new(state),
        })
    }
}

fn point(
    envelope: &crate::causal_event::CausalEnvelope<IngestPayload>,
    value: Decimal,
) -> TimedPoint {
    TimedPoint {
        monotonic_ns: envelope.local_receive_monotonic_ns,
        value,
        source: envelope.source_id.clone(),
    }
}

fn event_id(event: &NormalizedEvent) -> String {
    event.metadata.event_id.to_string()
}

fn domain_levels(levels: &[Level]) -> Vec<PriceLevel> {
    levels
        .iter()
        .map(|level| PriceLevel {
            price: level.price,
            quantity: level.quantity,
        })
        .collect()
}

fn apply_quantity(
    book: &mut PriceBook,
    side: BookSide,
    price: Decimal,
    quantity: Decimal,
    semantics: QuantitySemantics,
    checksum: &Option<String>,
    sequence: Option<u64>,
) {
    let new_quantity = match semantics {
        QuantitySemantics::Replace => quantity,
        QuantitySemantics::Delta => {
            book.quantity_at(side, price).unwrap_or(Decimal::ZERO) + quantity
        }
    };
    book.apply_delta(
        &BookDelta {
            instrument: String::new(),
            side,
            price,
            new_quantity,
            checksum: checksum.clone(),
        },
        sequence,
    );
}

fn parse_time(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|value| value.with_timezone(&Utc))
}

fn parse_lifecycle(value: &str) -> Option<MarketLifecycleState> {
    match value {
        "discovered" => Some(MarketLifecycleState::Discovered),
        "open" => Some(MarketLifecycleState::Open),
        "closed" => Some(MarketLifecycleState::Closed),
        "settled" => Some(MarketLifecycleState::Settled),
        "voided" => Some(MarketLifecycleState::Voided),
        _ => None,
    }
}

fn parse_contract_side(value: &str) -> Option<ContractSide> {
    match value {
        "yes" => Some(ContractSide::Yes),
        "no" => Some(ContractSide::No),
        _ => None,
    }
}

fn parse_order_action(value: &str) -> Option<OrderAction> {
    match value {
        "buy" => Some(OrderAction::Buy),
        "sell" => Some(OrderAction::Sell),
        _ => None,
    }
}

fn parse_book_side(value: &str) -> Option<BookSide> {
    match value {
        "bid" | "buy" => Some(BookSide::Bid),
        "ask" | "sell" => Some(BookSide::Ask),
        _ => None,
    }
}

fn parse_order_status(value: &str) -> Option<OrderStatus> {
    match value {
        "pending" => Some(OrderStatus::Submitted),
        "acknowledged" => Some(OrderStatus::Acknowledged),
        "resting" => Some(OrderStatus::Resting),
        "partially_filled" => Some(OrderStatus::PartiallyFilled),
        "canceled" | "expired" => Some(OrderStatus::CancelAcknowledged),
        "replaced" => Some(OrderStatus::Replaced),
        "executed" => Some(OrderStatus::Filled),
        "rejected" => Some(OrderStatus::Rejected),
        "unknown_disposition" => Some(OrderStatus::UnknownDisposition),
        _ => None,
    }
}

fn kalshi_executable_center(book: &KalshiBookState) -> Option<Decimal> {
    let yes_bid = book.yes_bids.first()?.price;
    let yes_ask = book.yes_asks.first()?.price;
    Some((yes_bid + yes_ask) / Decimal::from(2u32))
}

fn uniform_price_grid(increment: Decimal) -> crate::contract_registry::PriceGrid {
    let minimum = increment;
    let maximum = Decimal::ONE - increment;
    let mut levels = Vec::new();
    if increment > Decimal::ZERO {
        let mut price = minimum;
        while price <= maximum {
            levels.push(price);
            price += increment;
        }
    }
    crate::contract_registry::PriceGrid {
        minimum,
        maximum,
        increment,
        levels,
        convention: crate::contract_registry::PriceConvention::Dollars,
    }
}
