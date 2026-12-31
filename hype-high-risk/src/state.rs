use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    domain::{
        AccountPosition, BenchmarkObservation, FillUpdate, KalshiBookState, KalshiMarketDefinition,
        MarketLifecycleState, NativeMetric, NormalizedEvent, NormalizedEventKind, OrderStatus,
        OwnOrderUpdate, SourceHealthEvent, SourceHealthState,
    },
    order_book::PriceBook,
    settlement::FinalMinuteAccumulator,
};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BotState {
    pub market: Option<KalshiMarketDefinition>,
    pub market_lifecycle: Option<MarketLifecycleState>,
    pub kalshi_book: Option<KalshiBookState>,
    pub external_books: HashMap<String, PriceBook>,
    pub official_benchmark: Option<BenchmarkObservation>,
    pub benchmark_history: Vec<TimedPoint>,
    pub kalshi_history: Vec<TimedPoint>,
    pub native_metrics: HashMap<String, TimedMetric>,
    pub source_health: HashMap<String, SourceHealthEvent>,
    pub position: Option<AccountPosition>,
    pub own_orders: HashMap<String, OwnOrderUpdate>,
    pub fills: Vec<FillUpdate>,
    pub final_minute: FinalMinuteAccumulator,
    pub seconds_remaining: Option<Decimal>,
    pub last_event_monotonic_ns: u64,
    pub last_event_receive_time: Option<DateTime<Utc>>,
}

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

impl BotState {
    pub fn new() -> Self {
        Self {
            final_minute: FinalMinuteAccumulator::new(60),
            ..Self::default()
        }
    }

    pub fn apply(&mut self, event: &NormalizedEvent) {
        self.last_event_monotonic_ns = event.metadata.monotonic_ns;
        self.last_event_receive_time = Some(event.metadata.receive_time);
        match &event.kind {
            NormalizedEventKind::KalshiMarket(market) => {
                let changed = self
                    .market
                    .as_ref()
                    .map(|current| current.market_ticker != market.market_ticker)
                    .unwrap_or(true);
                if changed {
                    // The underlying path remains continuous across quarter-hour
                    // markets, but the traded probability path, final-minute
                    // accumulator, account truth, and exact book identity do not.
                    self.kalshi_book = None;
                    self.kalshi_history.clear();
                    self.position = None;
                    self.own_orders.clear();
                    self.final_minute = FinalMinuteAccumulator::for_market(market.close_time);
                    self.seconds_remaining = None;
                }
                self.market = Some(market.clone());
            }
            NormalizedEventKind::KalshiBook(book) => {
                self.kalshi_book = Some(book.clone());
                if let Some(center) = kalshi_executable_center(book) {
                    self.push_kalshi_point(
                        event.metadata.monotonic_ns,
                        center,
                        &event.metadata.source_id,
                    );
                }
            }
            NormalizedEventKind::BookSnapshot(snapshot) => {
                let book = self
                    .external_books
                    .entry(snapshot.instrument.clone())
                    .or_default();
                book.apply_snapshot(snapshot, event.metadata.sequence);
                if let Some(composite) = median_latest_book_mid(&self.external_books) {
                    self.push_benchmark_proxy(
                        event.metadata.monotonic_ns,
                        composite,
                        "public_constituent_composite",
                    );
                }
            }
            NormalizedEventKind::BookDelta(delta) => {
                let book = self
                    .external_books
                    .entry(delta.instrument.clone())
                    .or_default();
                book.apply_delta(delta, event.metadata.sequence);
                if let Some(composite) = median_latest_book_mid(&self.external_books) {
                    self.push_benchmark_proxy(
                        event.metadata.monotonic_ns,
                        composite,
                        "public_constituent_composite",
                    );
                }
            }
            NormalizedEventKind::Benchmark(observation) => {
                self.official_benchmark = Some(observation.clone());
                self.benchmark_history.push(TimedPoint {
                    monotonic_ns: event.metadata.monotonic_ns,
                    value: observation.value,
                    source: event.metadata.source_id.clone(),
                });
                let _ = self.final_minute.apply_official_observation(observation);
            }
            NormalizedEventKind::AccountPosition(position) => {
                self.position = Some(position.clone())
            }
            NormalizedEventKind::OwnOrder(order) => {
                if order.status == OrderStatus::Filled {
                    self.own_orders.remove(&order.order_id);
                } else {
                    self.own_orders
                        .insert(order.order_id.clone(), order.clone());
                }
            }
            NormalizedEventKind::Fill(fill) => self.fills.push(fill.clone()),
            NormalizedEventKind::NativeMetric(metric) => {
                self.apply_native_metric(event.metadata.monotonic_ns, metric)
            }
            NormalizedEventKind::SourceHealth(health) => {
                self.source_health
                    .insert(health.source_id.clone(), health.clone());
            }
            NormalizedEventKind::MarketLifecycle(lifecycle) => {
                self.market_lifecycle = Some(lifecycle.state)
            }
            NormalizedEventKind::Timer(timer) => self.seconds_remaining = timer.seconds_remaining,
            NormalizedEventKind::CausalIngress(_)
            | NormalizedEventKind::RecoveryMarker(_)
            | NormalizedEventKind::Trade(_)
            | NormalizedEventKind::OpaqueJson(_) => {}
        }
        self.trim_histories();
    }

    pub fn current_market_ticker(&self) -> Option<&str> {
        self.market
            .as_ref()
            .map(|market| market.market_ticker.as_str())
    }

    pub fn signed_position(&self) -> Option<Decimal> {
        self.position
            .as_ref()
            .map(|position| position.signed_contracts)
    }

    pub fn underlying_level(&self) -> Option<Decimal> {
        self.official_benchmark
            .as_ref()
            .map(|observation| observation.value)
            .or_else(|| median_latest_book_mid(&self.external_books))
    }

    pub fn kalshi_level(&self) -> Option<Decimal> {
        self.kalshi_book.as_ref().and_then(kalshi_executable_center)
    }

    pub fn native_metric(&self, namespace: &str, name: &str) -> Option<Decimal> {
        self.native_metrics
            .get(&format!("{namespace}:{name}"))
            .map(|metric| metric.value)
    }

    pub fn source_is_usable(&self, source_id: &str) -> bool {
        self.source_health
            .get(source_id)
            .map(|health| {
                matches!(
                    health.state,
                    SourceHealthState::Healthy | SourceHealthState::Quiet
                )
            })
            .unwrap_or(false)
    }

    fn apply_native_metric(&mut self, monotonic_ns: u64, metric: &NativeMetric) {
        self.native_metrics.insert(
            format!("{}:{}", metric.namespace, metric.name),
            TimedMetric {
                monotonic_ns,
                value: metric.value,
                unit: metric.unit.clone(),
                dimensions: metric.dimensions.clone(),
            },
        );
    }

    fn push_benchmark_proxy(&mut self, monotonic_ns: u64, value: Decimal, source: &str) {
        self.benchmark_history.push(TimedPoint {
            monotonic_ns,
            value,
            source: source.to_owned(),
        });
    }

    fn push_kalshi_point(&mut self, monotonic_ns: u64, value: Decimal, source: &str) {
        self.kalshi_history.push(TimedPoint {
            monotonic_ns,
            value,
            source: source.to_owned(),
        });
    }

    fn trim_histories(&mut self) {
        const MAX_POINTS: usize = 20_000;
        if self.benchmark_history.len() > MAX_POINTS {
            self.benchmark_history
                .drain(..self.benchmark_history.len() - MAX_POINTS);
        }
        if self.kalshi_history.len() > MAX_POINTS {
            self.kalshi_history
                .drain(..self.kalshi_history.len() - MAX_POINTS);
        }
        if self.fills.len() > MAX_POINTS {
            self.fills.drain(..self.fills.len() - MAX_POINTS);
        }
    }
}

fn kalshi_executable_center(book: &KalshiBookState) -> Option<Decimal> {
    let yes_bid = book.yes_bids.first()?.price;
    let yes_ask = book.yes_asks.first()?.price;
    Some((yes_bid + yes_ask) / Decimal::from(2u32))
}

fn median_latest_book_mid(books: &HashMap<String, PriceBook>) -> Option<Decimal> {
    let mut mids: Vec<Decimal> = books.values().filter_map(PriceBook::midpoint).collect();
    if mids.is_empty() {
        return None;
    }
    mids.sort();
    Some(mids[mids.len() / 2])
}
