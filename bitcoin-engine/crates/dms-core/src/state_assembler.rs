//! Receive-ordered immutable market-state assembly.
//!
//! The assembler owns no transport and emits no orders. Source handlers feed already
//! raw-recorded normalized frames into it. Strategy events continue while the
//! executable book is unavailable; quotes are optional execution data.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use dms_domain::{CountMicros, LaneHealth, PriceMicros, Side, TimestampNs};
use dms_math::brti::{BookLevel as MathBookLevel, VenueBook};
use dms_math::settlement::SettlementComparison;
use dms_math::{AuthoritativeAccumulator, BookLadderLevel, Observation, PublicTradeDirection};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::adapters::{
    ConstituentBook, ConstituentBookFrame, ExactDecimal, OfficialBenchmarkFrame,
};
use crate::coordinator::ExecutableQuotes;
use crate::coordinator::{EngineEvent, EventMarketIdentity};
use crate::kalshi_stream::{KalshiOrderbookDelta, KalshiOrderbookSnapshot, KalshiStreamEvent};
use crate::leader_stream::LeaderQuoteFrame;
use crate::prediction_stream::PredictionBookFrame;
use crate::trade_stream::{PublicTradeFrame, ReportedTradeSide, TradeSideSemantics};

/// Depth levels per side forwarded to the mathematical engine. Enough for the
/// configured quantity grids to be genuinely quantity-specific without shipping
/// the entire book on every event.
const LADDER_DEPTH: usize = 16;

const NANOS_PER_MILLI: i64 = 1_000_000;

fn age_within(observed_at: TimestampNs, now: TimestampNs, maximum_age_ns: u64) -> bool {
    u64::try_from(now.raw().saturating_sub(observed_at.raw()))
        .is_ok_and(|age| age <= maximum_age_ns)
}

#[derive(Debug, Error)]
pub enum AssemblyError {
    #[error(
        "Kalshi orderbook sequence did not advance within subscription {subscription_id}: previous {previous}, got {actual}"
    )]
    KalshiSequenceNotIncreasing {
        subscription_id: u64,
        previous: u64,
        actual: u64,
    },
    #[error(
        "Kalshi orderbook subscription changed without a new snapshot: expected {expected}, got {actual}"
    )]
    KalshiSubscriptionChanged { expected: u64, actual: u64 },
    #[error("Kalshi orderbook delta arrived before a valid snapshot")]
    KalshiDeltaBeforeSnapshot,
    #[error("Kalshi orderbook quantity underflow at {side} {price}")]
    KalshiQuantityUnderflow { side: &'static str, price: i64 },
    #[error("Kalshi executable book is unsynchronized or crossed")]
    InvalidKalshiBook,
    #[error("constituent frame failed independent reconstruction: {0}")]
    Constituent(String),
    #[error("global receive sequence overflow")]
    SequenceOverflow,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "lane", rename_all = "snake_case")]
pub enum SuppressedObservationLane {
    ConstituentMesh,
    OfficialRelay,
    Leader { source_id: String },
    PublicTrade { source_id: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SuppressionTransition {
    Started,
    Advanced,
    Recovered,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationSuppressionInterval {
    pub lane: SuppressedObservationLane,
    pub count: u64,
    pub started_at: TimestampNs,
    pub last_suppressed_at: TimestampNs,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationSuppressionFact {
    pub transition: SuppressionTransition,
    pub observed_at: TimestampNs,
    pub interval: ObservationSuppressionInterval,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfficialRelayFrontier {
    pub observed_count: u64,
    pub final_count: u32,
    pub scheduled_through_ns: Option<i64>,
    pub observed_at: TimestampNs,
    pub monotonic: bool,
    pub within_schedule: bool,
    pub complete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssemblerJournalFact {
    ObservationSuppression(ObservationSuppressionFact),
    OfficialRelayFrontier(OfficialRelayFrontier),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssemblerSnapshot {
    pub market_ticker: String,
    pub receive_sequence: u64,
    pub received_at: TimestampNs,
    pub quotes: Option<ExecutableQuotes>,
    pub feature_values: Vec<(String, f64)>,
    pub synchronized_constituents: BTreeSet<String>,
    pub official_relay_present: bool,
    pub official_relay_frontier: Option<OfficialRelayFrontier>,
    pub active_observation_suppressions: Vec<ObservationSuppressionInterval>,
    pub last_kalshi_matching_engine_ts_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
struct OfficialRelaySchedule {
    end_ns: i64,
    averaging_ns: i64,
    final_count: u32,
}

#[derive(Debug, Clone)]
struct TimedFeature {
    value: f64,
    source_id: String,
    received_at: TimestampNs,
}

#[derive(Debug, Clone)]
struct KalshiBook {
    yes_bids: BTreeMap<PriceMicros, CountMicros>,
    no_bids: BTreeMap<PriceMicros, CountMicros>,
    subscription_id: Option<u64>,
    stream_sequence: Option<u64>,
    synchronized: bool,
    last_received_at: Option<TimestampNs>,
}

impl KalshiBook {
    fn new() -> Self {
        Self {
            yes_bids: BTreeMap::new(),
            no_bids: BTreeMap::new(),
            subscription_id: None,
            stream_sequence: None,
            synchronized: false,
            last_received_at: None,
        }
    }

    fn snapshot(&mut self, snapshot: &KalshiOrderbookSnapshot) {
        self.yes_bids = snapshot
            .yes_bids
            .iter()
            .map(|level| (level.price, level.quantity))
            .collect();
        self.no_bids = snapshot
            .no_bids
            .iter()
            .map(|level| (level.price, level.quantity))
            .collect();
        self.subscription_id = Some(snapshot.subscription_id);
        self.stream_sequence = Some(snapshot.stream_sequence);
        self.synchronized = true;
    }

    fn delta(&mut self, delta: &KalshiOrderbookDelta) -> Result<(), AssemblyError> {
        if !self.synchronized {
            return Err(AssemblyError::KalshiDeltaBeforeSnapshot);
        }
        if let Some(subscription_id) = self.subscription_id
            && delta.subscription_id != subscription_id
        {
            self.synchronized = false;
            return Err(AssemblyError::KalshiSubscriptionChanged {
                expected: subscription_id,
                actual: delta.subscription_id,
            });
        }
        if let Some(previous) = self.stream_sequence
            && delta.stream_sequence <= previous
        {
            self.synchronized = false;
            return Err(AssemblyError::KalshiSequenceNotIncreasing {
                subscription_id: delta.subscription_id,
                previous,
                actual: delta.stream_sequence,
            });
        }
        let (levels, side) = match delta.side {
            dms_domain::Side::Yes => (&mut self.yes_bids, "yes"),
            dms_domain::Side::No => (&mut self.no_bids, "no"),
        };
        let current = levels.get(&delta.price).map_or(0, |value| value.raw());
        let updated = current.checked_add(delta.quantity_delta_micros).ok_or(
            AssemblyError::KalshiQuantityUnderflow {
                side,
                price: delta.price.raw(),
            },
        )?;
        if updated < 0 {
            self.synchronized = false;
            return Err(AssemblyError::KalshiQuantityUnderflow {
                side,
                price: delta.price.raw(),
            });
        }
        if updated == 0 {
            levels.remove(&delta.price);
        } else {
            levels.insert(
                delta.price,
                CountMicros::new(updated).expect("positive exact count"),
            );
        }
        self.stream_sequence = Some(delta.stream_sequence);
        Ok(())
    }

    fn quotes(&self) -> Result<ExecutableQuotes, AssemblyError> {
        if !self.synchronized {
            return Err(AssemblyError::InvalidKalshiBook);
        }
        let yes_bid = self.yes_bids.last_key_value().map_or_else(
            || PriceMicros::new(0).expect("zero is a valid contract price"),
            |(price, _)| *price,
        );
        let no_bid = self.no_bids.last_key_value().map_or_else(
            || PriceMicros::new(0).expect("zero is a valid contract price"),
            |(price, _)| *price,
        );
        let yes_ask = no_bid
            .complement()
            .map_err(|_| AssemblyError::InvalidKalshiBook)?;
        let no_ask = yes_bid
            .complement()
            .map_err(|_| AssemblyError::InvalidKalshiBook)?;
        if yes_bid >= yes_ask || no_bid >= no_ask {
            return Err(AssemblyError::InvalidKalshiBook);
        }
        Ok(ExecutableQuotes {
            yes_bid,
            yes_ask,
            no_bid,
            no_ask,
        })
    }
}

pub struct MarketStateAssembler {
    strategy_id: String,
    market_ticker: String,
    series_ticker: String,
    source_manifest_id: String,
    global_receive_sequence: u64,
    kalshi: KalshiBook,
    constituents: BTreeMap<String, ConstituentBook>,
    official: Option<OfficialBenchmarkFrame>,
    lane_health: Vec<LaneHealth>,
    latest_features: BTreeMap<String, TimedFeature>,
    pending_math_observations: VecDeque<Observation>,
    last_kalshi_matching_engine_ts_ms: Option<i64>,
    latest_leader_sequence_by_source: BTreeMap<String, u64>,
    latest_prediction_sequence_by_instrument: BTreeMap<(String, String), u64>,
    latest_kalshi_pyth_source_ts_ms_by_underlying: BTreeMap<String, i64>,
    latest_kalshi_pyth_received_at_by_underlying: BTreeMap<String, TimestampNs>,
    source_age_limits_ns: BTreeMap<String, u64>,
    official_relay_maximum_age_ns: Option<u64>,
    official_relay_schedule: Option<OfficialRelaySchedule>,
    official_relay_frontier: Option<OfficialRelayFrontier>,
    official_relay_frontier_monotonic: bool,
    official_relay_frontier_within_schedule: bool,
    active_observation_suppressions:
        BTreeMap<SuppressedObservationLane, ObservationSuppressionInterval>,
    pending_journal_facts: VecDeque<AssemblerJournalFact>,
}

impl MarketStateAssembler {
    #[must_use]
    pub fn new(
        strategy_id: String,
        market_ticker: String,
        series_ticker: String,
        source_manifest_id: String,
    ) -> Self {
        Self {
            strategy_id,
            market_ticker,
            series_ticker,
            source_manifest_id,
            global_receive_sequence: 0,
            kalshi: KalshiBook::new(),
            constituents: BTreeMap::new(),
            official: None,
            lane_health: Vec::new(),
            latest_features: BTreeMap::new(),
            pending_math_observations: VecDeque::new(),
            last_kalshi_matching_engine_ts_ms: None,
            latest_leader_sequence_by_source: BTreeMap::new(),
            latest_prediction_sequence_by_instrument: BTreeMap::new(),
            latest_kalshi_pyth_source_ts_ms_by_underlying: BTreeMap::new(),
            latest_kalshi_pyth_received_at_by_underlying: BTreeMap::new(),
            source_age_limits_ns: BTreeMap::new(),
            official_relay_maximum_age_ns: None,
            official_relay_schedule: None,
            official_relay_frontier: None,
            official_relay_frontier_monotonic: true,
            official_relay_frontier_within_schedule: true,
            active_observation_suppressions: BTreeMap::new(),
            pending_journal_facts: VecDeque::new(),
        }
    }

    pub fn configure_freshness(
        &mut self,
        source_age_limits_ns: BTreeMap<String, u64>,
        official_relay_maximum_age_ns: u64,
    ) {
        self.source_age_limits_ns = source_age_limits_ns;
        self.official_relay_maximum_age_ns = Some(official_relay_maximum_age_ns);
    }

    pub fn queue_market_window(
        &mut self,
        end_ns: i64,
        averaging_ns: i64,
        target_micros: i64,
        final_observation_count: u32,
        comparison: SettlementComparison,
    ) {
        self.queue_market_lifecycle(
            None,
            end_ns,
            averaging_ns,
            None,
            None,
            None,
            None,
            target_micros,
            final_observation_count,
            comparison,
        );
    }

    pub fn queue_discovered_market_contract(
        &mut self,
        contract: &crate::kalshi::DiscoveredMarketContract,
    ) {
        self.queue_market_lifecycle(
            Some(contract.market_open_ns),
            contract.market_close_ns,
            contract.final_averaging_window_ns,
            contract.expected_determination_ns,
            contract.latest_determination_ns,
            contract.formal_expiration_ns,
            contract.settlement_timer_ns,
            contract.target_micros,
            contract.final_observation_count,
            contract.comparison,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn queue_market_lifecycle(
        &mut self,
        start_ns: Option<i64>,
        end_ns: i64,
        averaging_ns: i64,
        expected_determination_ns: Option<i64>,
        latest_determination_ns: Option<i64>,
        formal_expiration_ns: Option<i64>,
        settlement_timer_ns: Option<i64>,
        target_micros: i64,
        final_observation_count: u32,
        comparison: SettlementComparison,
    ) {
        self.official_relay_schedule = Some(OfficialRelaySchedule {
            end_ns,
            averaging_ns,
            final_count: final_observation_count,
        });
        self.official_relay_frontier = None;
        self.official_relay_frontier_monotonic = true;
        self.official_relay_frontier_within_schedule = true;
        self.pending_math_observations
            .push_back(Observation::MarketWindow {
                start_ns,
                end_ns,
                averaging_ns,
                expected_determination_ns,
                latest_determination_ns,
                formal_expiration_ns,
                settlement_timer_ns,
                target_micros,
                final_observation_count,
                comparison,
            });
    }

    pub fn set_lane_health(&mut self, lane_health: Vec<LaneHealth>) {
        self.lane_health = lane_health;
    }

    pub fn drain_journal_facts(&mut self) -> Vec<AssemblerJournalFact> {
        self.pending_journal_facts.drain(..).collect()
    }

    /// Queue the authoritative signed market position as a typed inventory
    /// observation for the mathematical engine.
    ///
    /// Without this, the engine's inventory valuation, holding peaks, and
    /// scale-in gating run blind in live mode: the exchange's position truth
    /// must reach the mathematics through the same typed observation contract
    /// replay uses.
    pub fn queue_inventory(&mut self, signed_position_micros: i64) {
        let yes = CountMicros::new(signed_position_micros.max(0))
            .expect("non-negative position is a valid count");
        let no = CountMicros::new(signed_position_micros.min(0).saturating_neg())
            .expect("non-negative position is a valid count");
        self.pending_math_observations
            .push_back(Observation::Inventory {
                inventory: dms_math::evidence::InventoryState { yes, no },
            });
    }

    pub fn invalidate_constituent(&mut self, _source_id: &str, received_at: TimestampNs) {
        // Preserve the last causal state. Transport health and age lower its
        // reliability downstream instead of deleting the source's voice.
        self.refresh_mesh_features(received_at);
    }

    pub fn invalidate_leader(&mut self, source_id: &str) {
        // Permit a reconnecting source sequence to restart while retaining its
        // last value for age-decayed fusion.
        self.latest_leader_sequence_by_source.remove(source_id);
    }

    pub fn invalidate_kalshi(&mut self) {
        self.kalshi = KalshiBook::new();
        self.last_kalshi_matching_engine_ts_ms = None;
    }

    fn set_feature(
        &mut self,
        name: impl Into<String>,
        source_id: impl Into<String>,
        value: f64,
        received_at: TimestampNs,
    ) {
        self.latest_features.insert(
            name.into(),
            TimedFeature {
                value,
                source_id: source_id.into(),
                received_at,
            },
        );
    }

    pub fn on_constituent(
        &mut self,
        frame: &ConstituentBookFrame,
        sequence_required: bool,
    ) -> Result<Option<EngineEvent>, AssemblyError> {
        self.ingest_constituent(frame, sequence_required, true)
    }

    /// Rebuild source state while its transport is still inside the configured
    /// consecutive-frame recovery gate. The frame is normalized and applied,
    /// but cannot publish an engine event until the lane is healthy.
    pub fn on_constituent_recovery(
        &mut self,
        frame: &ConstituentBookFrame,
        sequence_required: bool,
    ) -> Result<(), AssemblyError> {
        let _ = self.ingest_constituent(frame, sequence_required, false)?;
        Ok(())
    }

    fn ingest_constituent(
        &mut self,
        frame: &ConstituentBookFrame,
        sequence_required: bool,
        publish: bool,
    ) -> Result<Option<EngineEvent>, AssemblyError> {
        let book = self
            .constituents
            .entry(frame.source_id.clone())
            .or_insert_with(|| ConstituentBook::new(frame.protocol, frame.pair.clone()));
        book.apply(frame, sequence_required)
            .map_err(|error| AssemblyError::Constituent(error.to_string()))?;
        self.refresh_mesh_features(frame.received_at);
        if !publish {
            return Ok(None);
        }
        let observation = self.mesh_observation(frame.received_at);
        self.publish(
            frame.received_at,
            format!(
                "{}:{}:{}",
                self.strategy_id, frame.source_id, frame.receive_sequence
            ),
            observation,
        )
    }

    pub fn on_leader(
        &mut self,
        frame: &LeaderQuoteFrame,
    ) -> Result<Option<EngineEvent>, AssemblyError> {
        if let Some(source_sequence) = frame.source_sequence {
            let previous = self
                .latest_leader_sequence_by_source
                .get(&frame.source_id)
                .copied();
            if previous.is_some_and(|previous| source_sequence <= previous) {
                return Ok(None);
            }
            self.latest_leader_sequence_by_source
                .insert(frame.source_id.clone(), source_sequence);
        }
        self.set_feature(
            format!("leader_{}_mid", frame.source_id),
            frame.source_id.clone(),
            frame.mid_price_micros as f64 / 1_000_000.0,
            frame.received_at,
        );
        if let Some(bid) = frame.bid_price_micros {
            self.set_feature(
                format!("leader_{}_bid", frame.source_id),
                frame.source_id.clone(),
                bid as f64 / 1_000_000.0,
                frame.received_at,
            );
        }
        if let Some(ask) = frame.ask_price_micros {
            self.set_feature(
                format!("leader_{}_ask", frame.source_id),
                frame.source_id.clone(),
                ask as f64 / 1_000_000.0,
                frame.received_at,
            );
        }
        if let (Some(bid), Some(ask)) = (frame.bid_price_micros, frame.ask_price_micros) {
            self.set_feature(
                format!("leader_{}_spread", frame.source_id),
                frame.source_id.clone(),
                (ask - bid) as f64 / 1_000_000.0,
                frame.received_at,
            );
        }
        if let (Some(bid), Some(ask)) = (frame.bid_quantity_micros, frame.ask_quantity_micros) {
            let total = bid.saturating_add(ask);
            if total > 0 {
                self.set_feature(
                    format!("leader_{}_depth_imbalance", frame.source_id),
                    frame.source_id.clone(),
                    (bid - ask) as f64 / total as f64,
                    frame.received_at,
                );
            }
        }
        self.publish(
            frame.received_at,
            format!(
                "{}:{}:{}",
                self.strategy_id, frame.source_id, frame.receive_sequence
            ),
            Some(Observation::LeaderQuote {
                source: frame.source_id.clone(),
                received_at_ns: frame.received_at.raw(),
                source_time_ns: frame.source_time_ns,
                bid_price_micros: frame.bid_price_micros,
                ask_price_micros: frame.ask_price_micros,
                bid_quantity_micros: frame.bid_quantity_micros,
                ask_quantity_micros: frame.ask_quantity_micros,
                mid_price_micros: frame.mid_price_micros,
            }),
        )
    }

    pub fn on_public_trade(
        &mut self,
        frame: &PublicTradeFrame,
    ) -> Result<Option<EngineEvent>, AssemblyError> {
        if frame.price.mantissa <= 0 || frame.quantity.mantissa <= 0 {
            return Err(AssemblyError::Constituent(
                "public trade price and quantity must be positive".to_owned(),
            ));
        }
        let price_micros = exact_decimal_to_micros(frame.price)?;
        let quantity_micros = exact_decimal_to_micros(frame.quantity)?;
        if price_micros <= 0 {
            return Err(AssemblyError::Constituent(
                "public trade price is below the supported micro-unit resolution".to_owned(),
            ));
        }
        // Some venues report legitimate dust executions below one micro-BTC.
        // The exact positive frame remains in the normalized journal, but it
        // cannot be represented honestly in the integer-micro math domain.
        if quantity_micros == 0 {
            return Ok(None);
        }
        let direction = match (frame.reported_side, frame.side_semantics) {
            (Some(ReportedTradeSide::Buy), TradeSideSemantics::Taker)
            | (Some(ReportedTradeSide::Sell), TradeSideSemantics::Maker) => {
                PublicTradeDirection::Buy
            }
            (Some(ReportedTradeSide::Sell), TradeSideSemantics::Taker)
            | (Some(ReportedTradeSide::Buy), TradeSideSemantics::Maker) => {
                PublicTradeDirection::Sell
            }
            _ => PublicTradeDirection::Unknown,
        };
        self.set_feature(
            format!("public_trade_{}_price", frame.source_id),
            frame.source_id.clone(),
            price_micros as f64 / 1_000_000.0,
            frame.received_at,
        );
        self.publish(
            frame.received_at,
            format!(
                "{}:{}:{}:{}",
                self.strategy_id, frame.source_id, frame.connection_id, frame.trade_id
            ),
            Some(Observation::PublicTrade {
                source: frame.source_id.clone(),
                trade_id: frame.trade_id.clone(),
                received_at_ns: frame.received_at.raw(),
                price_micros,
                quantity_micros,
                direction,
                source_time_ns: frame.source_time_ns,
            }),
        )
    }

    pub fn on_prediction_market(
        &mut self,
        frame: &PredictionBookFrame,
    ) -> Result<Option<EngineEvent>, AssemblyError> {
        if let Some(source_sequence) = frame.source_sequence {
            let key = (frame.source_id.clone(), frame.instrument.clone());
            if self
                .latest_prediction_sequence_by_instrument
                .get(&key)
                .is_some_and(|previous| source_sequence <= *previous)
            {
                return Ok(None);
            }
            self.latest_prediction_sequence_by_instrument
                .insert(key, source_sequence);
        }
        if let Some(bid) = frame.bid_probability_micros {
            self.set_feature(
                format!("prediction_{}_{}_bid", frame.source_id, frame.instrument),
                frame.source_id.clone(),
                bid as f64 / 1_000_000.0,
                frame.received_at,
            );
        }
        if let Some(ask) = frame.ask_probability_micros {
            self.set_feature(
                format!("prediction_{}_{}_ask", frame.source_id, frame.instrument),
                frame.source_id.clone(),
                ask as f64 / 1_000_000.0,
                frame.received_at,
            );
        }
        self.publish(
            frame.received_at,
            format!(
                "{}:{}:{}",
                self.strategy_id, frame.source_id, frame.receive_sequence
            ),
            Some(Observation::PredictionMarketBook {
                source: frame.source_id.clone(),
                correlation_tag: frame.correlation_tag.clone(),
                instrument: frame.instrument.clone(),
                received_at_ns: frame.received_at.raw(),
                direction: frame.direction,
                horizon_ns: frame.horizon_ns,
                expiry_ns: frame.expiry_ns,
                strike_micros: frame.strike_micros,
                bid_probability_micros: frame.bid_probability_micros,
                ask_probability_micros: frame.ask_probability_micros,
                bid_quantity_micros: frame.bid_quantity_micros,
                ask_quantity_micros: frame.ask_quantity_micros,
                source_time_ns: frame.source_time_ns,
            }),
        )
    }

    /// Queue transport completeness as control truth. Unlike a trade tick it is
    /// retained across a temporarily unsynchronized Kalshi book.
    pub fn on_public_trade_status(
        &mut self,
        source: &str,
        complete: bool,
        received_at: TimestampNs,
    ) -> Result<Option<EngineEvent>, AssemblyError> {
        self.pending_math_observations
            .push_back(Observation::PublicTradeStatus {
                source: source.to_owned(),
                complete,
            });
        self.publish(
            received_at,
            format!(
                "{}:{}:public-trade-status:{complete}:{}",
                self.strategy_id,
                source,
                received_at.raw()
            ),
            None,
        )
    }

    /// Publish a strategy heartbeat after a private fill/order/position update.
    /// The coordinator refreshes authoritative position before planning, so a
    /// partially completed reversal immediately continues toward its residual.
    pub fn on_execution_update(
        &mut self,
        received_at: TimestampNs,
        update_id: &str,
    ) -> Result<Option<EngineEvent>, AssemblyError> {
        let mut event = self.publish(
            received_at,
            format!(
                "{}:execution:{}:{}",
                self.strategy_id,
                update_id,
                received_at.raw()
            ),
            None,
        )?;
        if let Some(event) = event.as_mut() {
            event.execution_update = true;
        }
        Ok(event)
    }

    pub fn on_kalshi(
        &mut self,
        event: &KalshiStreamEvent,
        received_at: TimestampNs,
    ) -> Result<Option<EngineEvent>, AssemblyError> {
        let observation = match event {
            KalshiStreamEvent::OrderbookSnapshot(snapshot)
                if snapshot.market_ticker == self.market_ticker =>
            {
                self.kalshi.snapshot(snapshot);
                self.kalshi.last_received_at = Some(received_at);
                self.last_kalshi_matching_engine_ts_ms = None;
                self.refresh_quote_features(received_at)?;
                Some(self.quote_observation()?)
            }
            KalshiStreamEvent::OrderbookDelta(delta)
                if delta.market_ticker == self.market_ticker =>
            {
                self.kalshi.delta(delta)?;
                self.kalshi.last_received_at = Some(received_at);
                self.last_kalshi_matching_engine_ts_ms = delta.matching_engine_ts_ms;
                self.refresh_quote_features(received_at)?;
                Some(self.quote_observation()?)
            }
            KalshiStreamEvent::PublicTrade(trade) if trade.market_ticker == self.market_ticker => {
                self.set_feature(
                    "public_trade_kalshi-public_price".to_owned(),
                    "kalshi-public",
                    trade.yes_price.raw() as f64 / 1_000_000.0,
                    received_at,
                );
                Some(Observation::PublicTrade {
                    source: "kalshi-public".to_owned(),
                    trade_id: trade.trade_id.clone(),
                    received_at_ns: received_at.raw(),
                    price_micros: trade.yes_price.raw(),
                    quantity_micros: trade.quantity.raw(),
                    direction: match trade.taker_outcome_side {
                        Some(Side::Yes) => PublicTradeDirection::Buy,
                        Some(Side::No) => PublicTradeDirection::Sell,
                        None => PublicTradeDirection::Unknown,
                    },
                    source_time_ns: trade
                        .matching_engine_ts_ms
                        .and_then(|timestamp| timestamp.checked_mul(NANOS_PER_MILLI)),
                })
            }
            KalshiStreamEvent::OfficialBenchmark(frame) => {
                self.set_feature(
                    "official_brti",
                    frame.source_id.clone(),
                    frame.raw_value,
                    received_at,
                );
                if let Some(average) = frame.average_60s {
                    self.set_feature(
                        "official_brti_average_60s",
                        frame.source_id.clone(),
                        average,
                        received_at,
                    );
                }
                if let Some(average) = frame.final_window_average {
                    self.set_feature(
                        "official_final_window_average",
                        frame.source_id.clone(),
                        average,
                        received_at,
                    );
                }
                if let Some(count) = frame.final_window_count {
                    self.set_feature(
                        "official_final_window_count",
                        frame.source_id.clone(),
                        count as f64,
                        received_at,
                    );
                }
                self.official = Some(frame.clone());
                self.update_official_relay_frontier(frame, received_at);
                // The authoritative accumulator travels typed: average, count,
                // and window boundaries, never a Boolean sample flag. A count
                // that does not fit u32 is out of contract for a one-minute
                // window and is dropped as unusable rather than truncated.
                let accumulator = match (frame.final_window_average, frame.final_window_count) {
                    (Some(average), Some(count)) => u32::try_from(count)
                        .ok()
                        .map(|count| -> Result<AuthoritativeAccumulator, AssemblyError> {
                            Ok(AuthoritativeAccumulator {
                                average_micros: decimal_level_to_micros(average)?,
                                count,
                                window_start_ns: frame
                                    .final_window_start_ms
                                    .and_then(|ms| ms.checked_mul(NANOS_PER_MILLI)),
                                window_end_ns: frame
                                    .final_window_end_ms
                                    .and_then(|ms| ms.checked_mul(NANOS_PER_MILLI)),
                            })
                        })
                        .transpose()?,
                    _ => None,
                };
                Some(Observation::OfficialRelay {
                    value_micros: decimal_level_to_micros(frame.raw_value)?,
                    effective_time_ns: frame
                        .effective_time_ms
                        .and_then(|ms| ms.checked_mul(NANOS_PER_MILLI)),
                    accumulator,
                })
            }
            KalshiStreamEvent::PythValue(frame) if frame.underlying_ticker == "Crypto.BTC/USD" => {
                if self
                    .latest_kalshi_pyth_source_ts_ms_by_underlying
                    .get(&frame.underlying_ticker)
                    .is_some_and(|previous| frame.source_ts_ms <= *previous)
                {
                    return Ok(None);
                }
                self.latest_kalshi_pyth_source_ts_ms_by_underlying
                    .insert(frame.underlying_ticker.clone(), frame.source_ts_ms);
                self.latest_kalshi_pyth_received_at_by_underlying
                    .insert(frame.underlying_ticker.clone(), received_at);
                let value_micros = exact_decimal_to_micros(frame.value_usd)?;
                self.set_feature(
                    "kalshi_pyth_btc_usd".to_owned(),
                    "kalshi-pyth:Crypto.BTC/USD",
                    value_micros as f64 / 1_000_000.0,
                    received_at,
                );
                Some(Observation::LeaderQuote {
                    source: "kalshi-pyth:Crypto.BTC/USD".to_owned(),
                    received_at_ns: received_at.raw(),
                    source_time_ns: frame.source_ts_ms.checked_mul(NANOS_PER_MILLI),
                    bid_price_micros: None,
                    ask_price_micros: None,
                    bid_quantity_micros: None,
                    ask_quantity_micros: None,
                    mid_price_micros: value_micros,
                })
            }
            KalshiStreamEvent::MarketLifecycle(value)
                if lifecycle_result_for_market(value, &self.market_ticker) =>
            {
                Some(Observation::MarketResult {
                    result_received_ns: received_at.raw(),
                })
            }
            _ => return Ok(None),
        };
        self.publish(
            received_at,
            format!(
                "{}:kalshi:{}",
                self.strategy_id, self.global_receive_sequence
            ),
            observation,
        )
    }

    fn update_official_relay_frontier(
        &mut self,
        frame: &OfficialBenchmarkFrame,
        received_at: TimestampNs,
    ) {
        let (Some(schedule), Some(observed_count)) =
            (self.official_relay_schedule, frame.final_window_count)
        else {
            return;
        };
        let previous_count = self
            .official_relay_frontier
            .as_ref()
            .map(|frontier| frontier.observed_count);
        self.official_relay_frontier_monotonic &=
            previous_count.is_none_or(|previous| observed_count >= previous);
        self.official_relay_frontier_within_schedule &=
            observed_count <= u64::from(schedule.final_count);
        let scheduled_through_ns = self.official_relay_frontier_within_schedule.then(|| {
            let window_start = i128::from(schedule.end_ns) - i128::from(schedule.averaging_ns);
            let offset = i128::from(schedule.averaging_ns) * i128::from(observed_count)
                / i128::from(schedule.final_count);
            i64::try_from(window_start + offset).unwrap_or_else(|_| {
                if window_start.is_negative() {
                    i64::MIN
                } else {
                    i64::MAX
                }
            })
        });
        let frontier = OfficialRelayFrontier {
            observed_count,
            final_count: schedule.final_count,
            scheduled_through_ns,
            observed_at: received_at,
            monotonic: self.official_relay_frontier_monotonic,
            within_schedule: self.official_relay_frontier_within_schedule,
            complete: self.official_relay_frontier_monotonic
                && self.official_relay_frontier_within_schedule
                && observed_count == u64::from(schedule.final_count),
        };
        let changed = self
            .official_relay_frontier
            .as_ref()
            .is_none_or(|previous| {
                previous.observed_count != frontier.observed_count
                    || previous.final_count != frontier.final_count
                    || previous.scheduled_through_ns != frontier.scheduled_through_ns
                    || previous.monotonic != frontier.monotonic
                    || previous.within_schedule != frontier.within_schedule
                    || previous.complete != frontier.complete
            });
        self.official_relay_frontier = Some(frontier.clone());
        if changed {
            self.pending_journal_facts
                .push_back(AssemblerJournalFact::OfficialRelayFrontier(frontier));
        }
    }

    pub fn snapshot(&self, received_at: TimestampNs) -> AssemblerSnapshot {
        AssemblerSnapshot {
            market_ticker: self.market_ticker.clone(),
            receive_sequence: self.global_receive_sequence,
            received_at,
            quotes: self.kalshi.quotes().ok(),
            feature_values: self.current_feature_values(received_at),
            synchronized_constituents: self
                .constituents
                .iter()
                .filter(|(source, book)| {
                    book.synchronized()
                        && self.source_is_fresh(source, book.last_received_at(), received_at)
                })
                .map(|(source, _)| source.clone())
                .collect(),
            official_relay_present: self.official.as_ref().is_some_and(|frame| {
                self.official_relay_maximum_age_ns
                    .is_none_or(|limit| age_within(frame.received_at, received_at, limit))
            }),
            official_relay_frontier: self.official_relay_frontier.clone(),
            active_observation_suppressions: self
                .active_observation_suppressions
                .values()
                .cloned()
                .collect(),
            last_kalshi_matching_engine_ts_ms: self.last_kalshi_matching_engine_ts_ms,
        }
    }

    fn recover_observation_suppressions(&mut self, received_at: TimestampNs) {
        let intervals = std::mem::take(&mut self.active_observation_suppressions);
        self.pending_journal_facts
            .extend(intervals.into_values().map(|interval| {
                AssemblerJournalFact::ObservationSuppression(ObservationSuppressionFact {
                    transition: SuppressionTransition::Recovered,
                    observed_at: received_at,
                    interval,
                })
            }));
    }

    fn publish(
        &mut self,
        received_at: TimestampNs,
        event_id: String,
        math_observation: Option<Observation>,
    ) -> Result<Option<EngineEvent>, AssemblyError> {
        let quotes = self.kalshi.quotes().ok();
        if quotes.is_some() {
            self.recover_observation_suppressions(received_at);
        }
        let mut observations = self.pending_math_observations.drain(..).collect::<Vec<_>>();
        if let Some(observation) = math_observation {
            observations.push(observation);
        }
        let math_observation = match observations.len() {
            0 => None,
            1 => observations.pop(),
            _ => Some(Observation::Batch { observations }),
        };
        let sequence = self.global_receive_sequence;
        self.global_receive_sequence = self
            .global_receive_sequence
            .checked_add(1)
            .ok_or(AssemblyError::SequenceOverflow)?;
        Ok(Some(EngineEvent {
            event_id,
            receive_sequence: sequence,
            received_at,
            execution_update: false,
            market_identity: Some(EventMarketIdentity {
                market_ticker: self.market_ticker.clone(),
                series_ticker: self.series_ticker.clone(),
            }),
            features: self.current_feature_values(received_at),
            math_observation,
            quotes,
            lane_health: self.lane_health.clone(),
            source_manifest_id: self.source_manifest_id.clone(),
        }))
    }

    fn refresh_quote_features(&mut self, received_at: TimestampNs) -> Result<(), AssemblyError> {
        let quotes = self.kalshi.quotes()?;
        for (name, value) in [
            ("kalshi_yes_bid", quotes.yes_bid.raw()),
            ("kalshi_yes_ask", quotes.yes_ask.raw()),
            ("kalshi_no_bid", quotes.no_bid.raw()),
            ("kalshi_no_ask", quotes.no_ask.raw()),
        ] {
            self.set_feature(name, "kalshi", value as f64, received_at);
        }
        Ok(())
    }

    fn current_feature_values(&self, received_at: TimestampNs) -> Vec<(String, f64)> {
        let mut values = self
            .latest_features
            .iter()
            .filter(|(name, feature)| {
                feature.source_id != "public-mesh"
                    && self
                        .source_age_limits_ns
                        .get(&feature.source_id)
                        .is_none_or(|limit| age_within(feature.received_at, received_at, *limit))
                    && (!name.starts_with("official_")
                        || self.official_relay_maximum_age_ns.is_none_or(|limit| {
                            age_within(feature.received_at, received_at, limit)
                        }))
            })
            .map(|(name, feature)| (name.clone(), feature.value))
            .collect::<BTreeMap<_, _>>();
        let fresh_mids = self
            .constituents
            .iter()
            .filter(|(source, book)| {
                book.synchronized()
                    && self.source_is_fresh(source, book.last_received_at(), received_at)
            })
            .filter_map(|(_, book)| Some((book.best_bid()?.price, book.best_ask()?.price)))
            .map(|(bid, ask)| bid.to_f64().midpoint(ask.to_f64()))
            .collect::<Vec<_>>();
        if !fresh_mids.is_empty() {
            values.insert(
                "public_mesh_simple_mid".to_owned(),
                fresh_mids.iter().sum::<f64>() / fresh_mids.len() as f64,
            );
            values.insert(
                "public_mesh_healthy_constituents".to_owned(),
                fresh_mids.len() as f64,
            );
        }
        values.into_iter().collect()
    }

    fn refresh_mesh_features(&mut self, received_at: TimestampNs) {
        let mids = self
            .constituents
            .iter()
            .filter(|(source, book)| {
                book.synchronized()
                    && self.source_is_fresh(source, book.last_received_at(), received_at)
            })
            .map(|(_, book)| book)
            .filter_map(|book| Some((book.best_bid()?.price, book.best_ask()?.price)))
            .map(|(bid, ask)| bid.to_f64().midpoint(ask.to_f64()))
            .collect::<Vec<_>>();
        if mids.is_empty() {
            self.latest_features.remove("public_mesh_simple_mid");
            self.latest_features
                .remove("public_mesh_healthy_constituents");
        } else {
            self.set_feature(
                "public_mesh_simple_mid",
                "public-mesh",
                mids.iter().sum::<f64>() / mids.len() as f64,
                received_at,
            );
            self.set_feature(
                "public_mesh_healthy_constituents",
                "public-mesh",
                mids.len() as f64,
                received_at,
            );
        }
    }

    fn source_is_fresh(
        &self,
        source_id: &str,
        last_received_at: Option<TimestampNs>,
        received_at: TimestampNs,
    ) -> bool {
        self.source_age_limits_ns
            .get(source_id)
            .is_none_or(|limit| {
                last_received_at.is_some_and(|last| age_within(last, received_at, *limit))
            })
    }

    /// The full executable ladders (top `LADDER_DEPTH` levels per side), so
    /// downstream opportunities are genuinely quantity-specific.
    fn quote_observation(&self) -> Result<Observation, AssemblyError> {
        // Validate synchronization and uncrossedness first.
        let _ = self.kalshi.quotes()?;
        let ladder = |levels: &BTreeMap<PriceMicros, CountMicros>| {
            levels
                .iter()
                .rev()
                .take(LADDER_DEPTH)
                .map(|(price, quantity)| BookLadderLevel {
                    price: *price,
                    quantity: *quantity,
                })
                .collect::<Vec<_>>()
        };
        Ok(Observation::KalshiBook {
            yes_bids: ladder(&self.kalshi.yes_bids),
            no_bids: ladder(&self.kalshi.no_bids),
            received_at_ns: self.kalshi.last_received_at.map(TimestampNs::raw),
            source_time_ns: self
                .last_kalshi_matching_engine_ts_ms
                .and_then(|milliseconds| milliseconds.checked_mul(1_000_000)),
        })
    }

    fn mesh_observation(&self, received_at: TimestampNs) -> Option<Observation> {
        let books = self
            .constituents
            .iter()
            .filter(|(_, book)| book.synchronized())
            .map(|(source, book)| {
                let (bids, asks) = book.depth();
                VenueBook {
                    venue: source.clone(),
                    age_ns: book
                        .last_source_time_ns()
                        .or_else(|| book.last_received_at().map(TimestampNs::raw))
                        .map_or(0, |at| received_at.raw().saturating_sub(at).max(0)),
                    received_at_ns: book.last_received_at().map(TimestampNs::raw),
                    source_time_ns: book.last_source_time_ns(),
                    bids: bids
                        .into_iter()
                        .map(|level| MathBookLevel {
                            price: level.price.to_f64(),
                            size: level.quantity.to_f64(),
                        })
                        .collect(),
                    asks: asks
                        .into_iter()
                        .map(|level| MathBookLevel {
                            price: level.price.to_f64(),
                            size: level.quantity.to_f64(),
                        })
                        .collect(),
                }
            })
            .collect::<Vec<_>>();
        (!books.is_empty()).then_some(Observation::ConstituentMesh { books })
    }
}

fn lifecycle_result_for_market(value: &serde_json::Value, selected_market: &str) -> bool {
    let message = value.get("msg").unwrap_or(value);
    let ticker = ["market_ticker", "ticker"]
        .into_iter()
        .find_map(|field| message.get(field).and_then(serde_json::Value::as_str))
        .or_else(|| {
            message
                .pointer("/market/ticker")
                .and_then(serde_json::Value::as_str)
        });
    if ticker != Some(selected_market) {
        return false;
    }
    let fields = [
        "event_type",
        "lifecycle_type",
        "market_lifecycle_type",
        "market_status",
        "status",
        "type",
    ];
    fields
        .into_iter()
        .filter_map(|field| {
            message
                .get(field)
                .and_then(serde_json::Value::as_str)
                .or_else(|| value.get(field).and_then(serde_json::Value::as_str))
        })
        .any(|kind| {
            let kind = kind.to_ascii_lowercase();
            kind == "determined"
                || kind == "settled"
                || kind == "market_determined"
                || kind == "market_settled"
        })
}

fn decimal_level_to_micros(value: f64) -> Result<i64, AssemblyError> {
    let micros = value * 1_000_000.0;
    if !micros.is_finite() || micros < i64::MIN as f64 || micros > i64::MAX as f64 {
        return Err(AssemblyError::Constituent(
            "official benchmark value cannot be represented as level micros".to_owned(),
        ));
    }
    Ok(micros.round() as i64)
}

fn exact_decimal_to_micros(value: ExactDecimal) -> Result<i64, AssemblyError> {
    let shift = i16::from(value.scale) - 6;
    let micros = if shift <= 0 {
        i128::from(value.mantissa)
            .checked_mul(10_i128.pow(u32::try_from(-shift).expect("non-negative shift")))
            .ok_or_else(|| {
                AssemblyError::Constituent(
                    "Kalshi Pyth value cannot be represented as level micros".to_owned(),
                )
            })?
    } else {
        let divisor = 10_i128.pow(u32::try_from(shift).expect("positive shift"));
        let mantissa = i128::from(value.mantissa);
        let quotient = mantissa / divisor;
        let remainder = mantissa % divisor;
        quotient + i128::from(remainder.saturating_mul(2) >= divisor)
    };
    i64::try_from(micros).map_err(|_| {
        AssemblyError::Constituent(
            "Kalshi Pyth value cannot be represented as level micros".to_owned(),
        )
    })
}

#[cfg(test)]
mod tests {
    use dms_domain::Side;

    use crate::adapters::{BookChange, BookLevel, BookSide, ExactDecimal, VenueProtocol};
    use crate::kalshi_stream::{
        KalshiBookLevel, KalshiOrderbookDelta, KalshiPublicTrade, KalshiPythValue,
        decode_kalshi_stream,
    };
    use crate::trade_stream::{PublicTradeFrame, ReportedTradeSide, TradeSideSemantics};

    use super::*;

    #[test]
    fn determined_lifecycle_event_advances_only_the_selected_market() {
        let selected = serde_json::json!({
            "type": "market_lifecycle_v2",
            "msg": {
                "market_ticker": "BTC-MARKET",
                "event_type": "determined"
            }
        });
        let other = serde_json::json!({
            "type": "market_lifecycle_v2",
            "msg": {
                "market_ticker": "OTHER",
                "event_type": "settled"
            }
        });
        assert!(lifecycle_result_for_market(&selected, "BTC-MARKET"));
        assert!(!lifecycle_result_for_market(&other, "BTC-MARKET"));
    }

    fn level(price: i64, quantity: i64) -> KalshiBookLevel {
        KalshiBookLevel {
            price: PriceMicros::new(price).unwrap(),
            quantity: CountMicros::new(quantity).unwrap(),
        }
    }

    fn assembler() -> MarketStateAssembler {
        MarketStateAssembler::new(
            "flagship".to_owned(),
            "BTC-MARKET".to_owned(),
            "KXBTC".to_owned(),
            "source-v1".to_owned(),
        )
    }

    fn trade(
        source: &str,
        reported_side: Option<ReportedTradeSide>,
        semantics: TradeSideSemantics,
        at_ns: i64,
    ) -> PublicTradeFrame {
        PublicTradeFrame {
            source_id: source.to_owned(),
            connection_id: "trade-connection".to_owned(),
            receive_sequence: 7,
            received_at: TimestampNs::new(at_ns).unwrap(),
            pair: "BTC-USD".to_owned(),
            trade_id: format!("{source}-{at_ns}"),
            source_sequence: Some(7),
            source_time_ns: Some(at_ns - 1),
            price: ExactDecimal::parse("100000.25").unwrap(),
            quantity: ExactDecimal::parse("0.125").unwrap(),
            reported_side,
            side_semantics: semantics,
            historical_snapshot: false,
        }
    }

    #[test]
    fn public_trade_observation_inverts_maker_side_and_never_enters_the_mesh() {
        let mut assembler = assembler();
        assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 1,
                    yes_bids: vec![level(480_000, 2_000_000)],
                    no_bids: vec![level(480_000, 2_000_000)],
                }),
                TimestampNs::new(1).unwrap(),
            )
            .unwrap();
        let event = assembler
            .on_public_trade(&trade(
                "coinbase-trades",
                Some(ReportedTradeSide::Sell),
                TradeSideSemantics::Maker,
                2,
            ))
            .unwrap()
            .expect("trade event");
        let Some(Observation::PublicTrade {
            source,
            price_micros,
            quantity_micros,
            direction,
            ..
        }) = event.math_observation
        else {
            panic!("typed trade observation");
        };
        assert_eq!(source, "coinbase-trades");
        assert_eq!(price_micros, 100_000_250_000);
        assert_eq!(quantity_micros, 125_000);
        assert_eq!(direction, PublicTradeDirection::Buy);
        assert!(
            event
                .features
                .iter()
                .any(|(name, _)| name == "public_trade_coinbase-trades_price")
        );
        assert!(
            !event
                .features
                .iter()
                .any(|(name, _)| name.starts_with("mesh_public_trade"))
        );
    }

    #[test]
    fn public_trade_publishes_immediately_without_a_kalshi_book() {
        let mut assembler = assembler();
        let trade_event = assembler
            .on_public_trade(&trade(
                "coinbase-trades",
                Some(ReportedTradeSide::Sell),
                TradeSideSemantics::Maker,
                2,
            ))
            .unwrap()
            .expect("trade remains an active strategy input");
        assert!(trade_event.quotes.is_none());
        assert!(matches!(
            trade_event.math_observation,
            Some(Observation::PublicTrade {
                received_at_ns: 2,
                ..
            })
        ));
        let book_event = assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 1,
                    yes_bids: vec![level(480_000, 2_000_000)],
                    no_bids: vec![level(480_000, 2_000_000)],
                }),
                TimestampNs::new(5).unwrap(),
            )
            .unwrap()
            .expect("book event");
        assert!(matches!(
            book_event.math_observation,
            Some(Observation::KalshiBook { .. })
        ));
        assert!(assembler.drain_journal_facts().is_empty());
    }

    #[test]
    fn positive_sub_micro_public_trade_is_ignored_without_quantization() {
        let mut assembler = assembler();
        let mut dust = trade(
            "paxos-trades",
            Some(ReportedTradeSide::Buy),
            TradeSideSemantics::Taker,
            2,
        );
        dust.quantity = ExactDecimal::parse("0.00000019").unwrap();

        assert!(assembler.on_public_trade(&dust).unwrap().is_none());
        assert!(
            !assembler
                .snapshot(TimestampNs::new(2).unwrap())
                .feature_values
                .iter()
                .any(|(name, _)| name == "public_trade_paxos-trades_price")
        );

        dust.quantity = ExactDecimal::parse("0").unwrap();
        assert!(matches!(
            assembler.on_public_trade(&dust),
            Err(AssemblyError::Constituent(_))
        ));
    }

    #[test]
    fn kalshi_public_trade_is_an_immediate_active_flow_observation() {
        let mut assembler = assembler();
        let event = assembler
            .on_kalshi(
                &KalshiStreamEvent::PublicTrade(KalshiPublicTrade {
                    trade_id: "kalshi-trade-1".to_owned(),
                    market_ticker: "BTC-MARKET".to_owned(),
                    yes_price: PriceMicros::new(410_000).unwrap(),
                    quantity: CountMicros::new(1_250_000).unwrap(),
                    taker_outcome_side: Some(Side::No),
                    matching_engine_ts_ms: Some(1_700_000_000_123),
                }),
                TimestampNs::new(1_700_000_000_123_456_789).unwrap(),
            )
            .unwrap()
            .expect("public trade must publish immediately");
        let Some(Observation::PublicTrade {
            source,
            trade_id,
            direction,
            source_time_ns,
            ..
        }) = event.math_observation
        else {
            panic!("typed public trade observation");
        };
        assert_eq!(source, "kalshi-public");
        assert_eq!(trade_id, "kalshi-trade-1");
        assert_eq!(direction, PublicTradeDirection::Sell);
        assert_eq!(source_time_ns, Some(1_700_000_000_123_000_000));
    }

    #[test]
    fn asymmetric_native_books_are_projected_to_side_symmetric_executable_quotes() {
        let mut assembler = assembler();
        let event = KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
            market_ticker: "BTC-MARKET".to_owned(),
            subscription_id: 1,
            stream_sequence: 10,
            yes_bids: vec![level(400_000, 2_000_000)],
            no_bids: vec![level(300_000, 3_000_000)],
        });
        let published = assembler
            .on_kalshi(&event, TimestampNs::new(1).unwrap())
            .unwrap()
            .unwrap();
        let quotes = published.quotes.expect("book is executable");
        assert_eq!(quotes.yes_bid.raw(), 400_000);
        assert_eq!(quotes.yes_ask.raw(), 700_000);
        assert_eq!(quotes.no_bid.raw(), 300_000);
        assert_eq!(quotes.no_ask.raw(), 600_000);
    }

    #[test]
    fn unified_wire_book_reaches_executable_quotes_without_double_complementing() {
        let at = TimestampNs::new(1).unwrap();
        let event = decode_kalshi_stream(
            1,
            at,
            br#"{
                "type":"orderbook_snapshot",
                "sid":1,
                "seq":10,
                "msg":{
                    "market_ticker":"BTC-MARKET",
                    "yes_dollars_fp":[["0.400000","2.000000"]],
                    "no_dollars_fp":[["0.700000","3.000000"]]
                }
            }"#,
        )
        .unwrap();
        let published = assembler().on_kalshi(&event, at).unwrap().unwrap();
        let quotes = published.quotes.expect("unified wire book is executable");
        assert_eq!(quotes.yes_bid.raw(), 400_000);
        assert_eq!(quotes.yes_ask.raw(), 700_000);
        assert_eq!(quotes.no_bid.raw(), 300_000);
        assert_eq!(quotes.no_ask.raw(), 600_000);
    }

    #[test]
    fn synchronized_one_sided_book_publishes_conservative_quotes_and_real_ladders() {
        let mut assembler = assembler();
        let published = assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 10,
                    yes_bids: vec![level(400_000, 2_000_000)],
                    no_bids: Vec::new(),
                }),
                TimestampNs::new(1).unwrap(),
            )
            .unwrap()
            .expect("one-sided synchronized book publishes");
        let quotes = published.quotes.as_ref().expect("book is executable");
        assert_eq!(quotes.yes_bid.raw(), 400_000);
        assert_eq!(quotes.yes_ask.raw(), 1_000_000);
        assert_eq!(quotes.no_bid.raw(), 0);
        assert_eq!(quotes.no_ask.raw(), 600_000);
        let Some(Observation::KalshiBook {
            yes_bids, no_bids, ..
        }) = published.math_observation
        else {
            panic!("one-sided ladders remain typed");
        };
        assert_eq!(yes_bids.len(), 1);
        assert!(no_bids.is_empty());
    }

    #[test]
    fn market_window_and_first_book_are_published_atomically() {
        let mut assembler = assembler();
        assembler.queue_market_window(
            1_000,
            100,
            50_000_000,
            10,
            SettlementComparison::GreaterOrEqual,
        );
        let first = assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 10,
                    yes_bids: vec![level(400_000, 2_000_000)],
                    no_bids: vec![level(500_000, 3_000_000)],
                }),
                TimestampNs::new(1).unwrap(),
            )
            .unwrap()
            .unwrap();
        let Some(Observation::Batch { observations }) = first.math_observation else {
            panic!("expected the queued window and current book together");
        };
        assert_eq!(observations.len(), 2);
        assert!(matches!(observations[0], Observation::MarketWindow { .. }));
        assert!(matches!(observations[1], Observation::KalshiBook { .. }));

        let second = assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookDelta(KalshiOrderbookDelta {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 11,
                    side: Side::Yes,
                    price: PriceMicros::new(400_000).unwrap(),
                    quantity_delta_micros: 1_000_000,
                    matching_engine_ts_ms: Some(1),
                }),
                TimestampNs::new(2).unwrap(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(second.received_at, TimestampNs::new(2).unwrap());
        let Some(Observation::KalshiBook {
            yes_bids, no_bids, ..
        }) = second.math_observation
        else {
            panic!("expected a full ladder observation");
        };
        // Depth is preserved, best price first, so opportunities downstream can
        // be quantity-specific rather than BBO-only.
        assert_eq!(yes_bids.first().unwrap().price.raw(), 400_000);
        assert_eq!(yes_bids.first().unwrap().quantity.raw(), 3_000_000);
        assert_eq!(no_bids.first().unwrap().price.raw(), 500_000);
    }

    #[test]
    fn unsynchronized_book_never_suppresses_other_source_events() {
        let mut assembler = assembler();
        let leader = |sequence, at| LeaderQuoteFrame {
            source_id: "pyth-pro".to_owned(),
            pair: "Crypto.BTC/USD".to_owned(),
            connection_id: "pyth-0".to_owned(),
            receive_sequence: sequence,
            received_at: TimestampNs::new(at).unwrap(),
            source_sequence: Some(sequence),
            source_time_ns: Some(at),
            bid_price_micros: Some(99_000_000),
            ask_price_micros: Some(101_000_000),
            bid_quantity_micros: None,
            ask_quantity_micros: None,
            mid_price_micros: 100_000_000,
        };
        let first = assembler
            .on_leader(&leader(1, 1))
            .unwrap()
            .expect("first leader event");
        let second = assembler
            .on_leader(&leader(2, 2))
            .unwrap()
            .expect("second leader event");
        assert!(first.quotes.is_none());
        assert!(second.quotes.is_none());
        assert!(matches!(
            first.math_observation,
            Some(Observation::LeaderQuote { .. })
        ));

        let snapshot = assembler.snapshot(TimestampNs::new(2).unwrap());
        assert!(snapshot.active_observation_suppressions.is_empty());
        assert!(assembler.drain_journal_facts().is_empty());

        assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 10,
                    yes_bids: vec![level(400_000, 2_000_000)],
                    no_bids: vec![level(500_000, 3_000_000)],
                }),
                TimestampNs::new(3).unwrap(),
            )
            .unwrap()
            .expect("book recovery publishes");
        assert!(
            assembler
                .snapshot(TimestampNs::new(3).unwrap())
                .active_observation_suppressions
                .is_empty()
        );
        assert!(assembler.drain_journal_facts().is_empty());
    }

    #[test]
    fn official_frontier_and_strategy_event_advance_without_a_book() {
        let mut assembler = assembler();
        assembler.queue_market_window(
            1_000,
            100,
            50_000_000,
            10,
            SettlementComparison::GreaterOrEqual,
        );
        let official = |sequence, at, count| {
            KalshiStreamEvent::OfficialBenchmark(OfficialBenchmarkFrame {
                source_id: "official".to_owned(),
                receive_sequence: sequence,
                received_at: TimestampNs::new(at).unwrap(),
                raw_value: 100_000.0,
                effective_time_ms: Some(0),
                average_60s: None,
                final_window_average: None,
                final_window_count: Some(count),
                final_window_start_ms: None,
                final_window_end_ms: None,
                raw_upstream: serde_json::Value::Null,
            })
        };
        let event = assembler
            .on_kalshi(&official(1, 1, 3), TimestampNs::new(1).unwrap())
            .unwrap()
            .expect("official event is active without a book");
        assert!(event.quotes.is_none());
        let frontier = assembler
            .snapshot(TimestampNs::new(1).unwrap())
            .official_relay_frontier
            .expect("frontier");
        assert_eq!(frontier.observed_count, 3);
        assert_eq!(frontier.final_count, 10);
        assert_eq!(frontier.scheduled_through_ns, Some(930));
        assert!(!frontier.complete);
        let facts = assembler.drain_journal_facts();
        assert!(facts.iter().any(|fact| matches!(
            fact,
            AssemblerJournalFact::OfficialRelayFrontier(frontier)
                if frontier.observed_count == 3
        )));
        assert!(
            facts
                .iter()
                .all(|fact| matches!(fact, AssemblerJournalFact::OfficialRelayFrontier(_)))
        );

        assert!(
            assembler
                .on_kalshi(&official(2, 2, 10), TimestampNs::new(2).unwrap())
                .unwrap()
                .is_some()
        );
        let complete = assembler
            .snapshot(TimestampNs::new(2).unwrap())
            .official_relay_frontier
            .expect("complete frontier");
        assert_eq!(complete.scheduled_through_ns, Some(1_000));
        assert!(complete.monotonic);
        assert!(complete.within_schedule);
        assert!(complete.complete);
    }

    #[test]
    fn official_frontier_cannot_recover_from_a_count_regression_or_overrun() {
        let mut regressed = assembler();
        regressed.queue_market_window(
            1_000,
            100,
            50_000_000,
            10,
            SettlementComparison::GreaterOrEqual,
        );
        let official = |sequence: u64, count: u64| {
            KalshiStreamEvent::OfficialBenchmark(OfficialBenchmarkFrame {
                source_id: "official".to_owned(),
                receive_sequence: sequence,
                received_at: TimestampNs::new(sequence.cast_signed()).unwrap(),
                raw_value: 100_000.0,
                effective_time_ms: Some(0),
                average_60s: None,
                final_window_average: None,
                final_window_count: Some(count),
                final_window_start_ms: None,
                final_window_end_ms: None,
                raw_upstream: serde_json::Value::Null,
            })
        };
        for (sequence, count) in [(1, 5), (2, 4), (3, 10)] {
            regressed
                .on_kalshi(
                    &official(sequence, count),
                    TimestampNs::new(sequence.cast_signed()).unwrap(),
                )
                .unwrap();
        }
        let frontier = regressed
            .snapshot(TimestampNs::new(3).unwrap())
            .official_relay_frontier
            .expect("regressed frontier");
        assert!(!frontier.monotonic);
        assert!(!frontier.complete);

        let mut overrun = assembler();
        overrun.queue_market_window(
            1_000,
            100,
            50_000_000,
            10,
            SettlementComparison::GreaterOrEqual,
        );
        for (sequence, count) in [(1, 11), (2, 10)] {
            overrun
                .on_kalshi(
                    &official(sequence, count),
                    TimestampNs::new(sequence.cast_signed()).unwrap(),
                )
                .unwrap();
        }
        let frontier = overrun
            .snapshot(TimestampNs::new(2).unwrap())
            .official_relay_frontier
            .expect("overrun frontier");
        assert!(!frontier.within_schedule);
        assert!(!frontier.complete);
    }

    #[test]
    fn queued_inventory_does_not_drop_the_simultaneous_official_observation() {
        let mut assembler = assembler();
        assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 10,
                    yes_bids: vec![level(400_000, 2_000_000)],
                    no_bids: vec![level(500_000, 3_000_000)],
                }),
                TimestampNs::new(1).unwrap(),
            )
            .unwrap()
            .expect("snapshot");
        assembler.queue_inventory(1_000_000);

        let official = OfficialBenchmarkFrame {
            source_id: "official".to_owned(),
            receive_sequence: 1,
            received_at: TimestampNs::new(2).unwrap(),
            raw_value: 100_000.0,
            effective_time_ms: Some(0),
            average_60s: None,
            final_window_average: None,
            final_window_count: None,
            final_window_start_ms: None,
            final_window_end_ms: None,
            raw_upstream: serde_json::Value::Null,
        };
        let published = assembler
            .on_kalshi(
                &KalshiStreamEvent::OfficialBenchmark(official),
                TimestampNs::new(2).unwrap(),
            )
            .unwrap()
            .expect("official");
        let Some(Observation::Batch { observations }) = published.math_observation else {
            panic!("inventory and official truth must share the decision event");
        };
        assert_eq!(observations.len(), 2);
        assert!(matches!(observations[0], Observation::Inventory { .. }));
        assert!(matches!(observations[1], Observation::OfficialRelay { .. }));
        assert!(assembler.pending_math_observations.is_empty());
    }

    #[test]
    fn an_unrepresentable_authoritative_average_is_never_rewritten_as_zero() {
        let mut assembler = assembler();
        let official = OfficialBenchmarkFrame {
            source_id: "official".to_owned(),
            receive_sequence: 1,
            received_at: TimestampNs::new(2).unwrap(),
            raw_value: 100_000.0,
            effective_time_ms: Some(0),
            average_60s: None,
            final_window_average: Some(1.0e20),
            final_window_count: Some(5),
            final_window_start_ms: Some(840_000),
            final_window_end_ms: Some(900_000),
            raw_upstream: serde_json::Value::Null,
        };
        let error = assembler
            .on_kalshi(
                &KalshiStreamEvent::OfficialBenchmark(official),
                TimestampNs::new(2).unwrap(),
            )
            .expect_err("invalid authoritative average must fail closed");
        assert!(error.to_string().contains("cannot be represented"));
    }

    #[test]
    fn selected_book_accepts_sequences_consumed_by_interleaved_siblings() {
        let mut assembler = assembler();
        assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 10,
                    yes_bids: vec![level(400_000, 2_000_000)],
                    no_bids: vec![level(500_000, 3_000_000)],
                }),
                TimestampNs::new(1).unwrap(),
            )
            .unwrap();
        let event = assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookDelta(KalshiOrderbookDelta {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 12,
                    side: Side::Yes,
                    price: PriceMicros::new(400_000).unwrap(),
                    quantity_delta_micros: -1_000_000,
                    matching_engine_ts_ms: Some(1),
                }),
                TimestampNs::new(2).unwrap(),
            )
            .unwrap();
        assert!(event.is_some());
        assert!(
            assembler
                .snapshot(TimestampNs::new(2).unwrap())
                .quotes
                .is_some()
        );
    }

    #[test]
    fn non_increasing_selected_sequence_invalidates_until_new_snapshot() {
        let mut assembler = assembler();
        assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 10,
                    yes_bids: vec![level(400_000, 2_000_000)],
                    no_bids: vec![level(500_000, 3_000_000)],
                }),
                TimestampNs::new(1).unwrap(),
            )
            .unwrap();
        let error = assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookDelta(KalshiOrderbookDelta {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 10,
                    side: Side::Yes,
                    price: PriceMicros::new(400_000).unwrap(),
                    quantity_delta_micros: -1_000_000,
                    matching_engine_ts_ms: Some(1),
                }),
                TimestampNs::new(2).unwrap(),
            )
            .unwrap_err();
        assert!(matches!(
            error,
            AssemblyError::KalshiSequenceNotIncreasing { .. }
        ));
        assert!(
            assembler
                .snapshot(TimestampNs::new(2).unwrap())
                .quotes
                .is_none()
        );
    }

    #[test]
    fn configured_age_limit_expires_a_stale_constituent() {
        let mut assembler = assembler();
        assembler.configure_freshness(BTreeMap::from([("coinbase".to_owned(), 10)]), 10);
        let frame = ConstituentBookFrame {
            protocol: VenueProtocol::Coinbase,
            source_id: "coinbase".to_owned(),
            pair: "BTC-USD".to_owned(),
            connection_id: "one".to_owned(),
            receive_sequence: 1,
            received_at: TimestampNs::new(100).unwrap(),
            source_sequence: Some(1),
            source_time_ns: None,
            checksum: None,
            snapshot: true,
            changes: vec![
                BookChange {
                    side: BookSide::Bid,
                    level: BookLevel {
                        price: ExactDecimal::parse("100").unwrap(),
                        quantity: ExactDecimal::parse("1").unwrap(),
                    },
                },
                BookChange {
                    side: BookSide::Ask,
                    level: BookLevel {
                        price: ExactDecimal::parse("101").unwrap(),
                        quantity: ExactDecimal::parse("1").unwrap(),
                    },
                },
            ],
        };
        assembler.on_constituent(&frame, true).unwrap();
        assert!(
            assembler
                .snapshot(TimestampNs::new(110).unwrap())
                .synchronized_constituents
                .contains("coinbase")
        );
        let expired = assembler.snapshot(TimestampNs::new(111).unwrap());
        assert!(!expired.synchronized_constituents.contains("coinbase"));
        assert!(
            !expired
                .feature_values
                .iter()
                .any(|(name, _)| name == "public_mesh_simple_mid")
        );
        assert!(
            !expired
                .feature_values
                .iter()
                .any(|(name, _)| name == "public_mesh_healthy_constituents")
        );
    }

    #[test]
    fn configured_age_limit_expires_a_stale_feature_value() {
        let mut assembler = assembler();
        assembler.configure_freshness(BTreeMap::from([("coinbase-trades".to_owned(), 10)]), 10);
        assembler
            .on_public_trade(&trade(
                "coinbase-trades",
                Some(ReportedTradeSide::Buy),
                TradeSideSemantics::Taker,
                100,
            ))
            .unwrap();

        assert!(
            !assembler
                .snapshot(TimestampNs::new(99).unwrap())
                .feature_values
                .iter()
                .any(|(name, _)| name == "public_trade_coinbase-trades_price")
        );
        assert!(
            assembler
                .snapshot(TimestampNs::new(110).unwrap())
                .feature_values
                .iter()
                .any(|(name, _)| name == "public_trade_coinbase-trades_price")
        );
        assert!(
            !assembler
                .snapshot(TimestampNs::new(111).unwrap())
                .feature_values
                .iter()
                .any(|(name, _)| name == "public_trade_coinbase-trades_price")
        );
    }

    #[test]
    fn redundant_leader_update_is_published_once_by_source_sequence() {
        let mut assembler = assembler();
        assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 10,
                    yes_bids: vec![level(400_000, 2_000_000)],
                    no_bids: vec![level(500_000, 3_000_000)],
                }),
                TimestampNs::new(1).unwrap(),
            )
            .unwrap();
        let frame = LeaderQuoteFrame {
            source_id: "pyth-pro".to_owned(),
            pair: "Crypto.BTC/USD".to_owned(),
            connection_id: "pyth-0".to_owned(),
            receive_sequence: 1,
            received_at: TimestampNs::new(2).unwrap(),
            source_sequence: Some(99),
            source_time_ns: Some(99_000),
            bid_price_micros: Some(99_000_000),
            ask_price_micros: Some(101_000_000),
            bid_quantity_micros: Some(3_000_000),
            ask_quantity_micros: Some(1_000_000),
            mid_price_micros: 100_000_000,
        };
        let event = assembler
            .on_leader(&frame)
            .unwrap()
            .expect("first endpoint publishes");
        assert!(matches!(
            event.math_observation,
            Some(Observation::LeaderQuote {
                source,
                received_at_ns: 2,
                source_time_ns: Some(99_000),
                bid_price_micros: Some(99_000_000),
                ask_price_micros: Some(101_000_000),
                mid_price_micros: 100_000_000,
                bid_quantity_micros: Some(3_000_000),
                ask_quantity_micros: Some(1_000_000),
                ..
            }) if source == "pyth-pro"
        ));
        assert!(event.features.iter().any(|(name, value)| {
            name == "leader_pyth-pro_depth_imbalance" && (*value - 0.5).abs() < f64::EPSILON
        }));
        let duplicate = LeaderQuoteFrame {
            connection_id: "pyth-1".to_owned(),
            receive_sequence: 7,
            ..frame
        };
        assert!(assembler.on_leader(&duplicate).unwrap().is_none());
    }

    #[test]
    fn kalshi_pyth_relay_enters_the_typed_leader_lane_exactly() {
        let mut assembler = assembler();
        assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 10,
                    yes_bids: vec![level(400_000, 2_000_000)],
                    no_bids: vec![level(500_000, 3_000_000)],
                }),
                TimestampNs::new(1).unwrap(),
            )
            .unwrap();
        let event = assembler
            .on_kalshi(
                &KalshiStreamEvent::PythValue(KalshiPythValue {
                    underlying_ticker: "Crypto.BTC/USD".to_owned(),
                    value_usd: ExactDecimal::parse("118234.12345678").unwrap(),
                    source_ts_ms: 1,
                    relay_received_at_ms: Some(2),
                }),
                TimestampNs::new(2).unwrap(),
            )
            .unwrap()
            .expect("Kalshi Pyth relay publishes");
        assert!(matches!(
            event.math_observation,
            Some(Observation::LeaderQuote {
                source,
                mid_price_micros: 118_234_123_457,
                ..
            }) if source == "kalshi-pyth:Crypto.BTC/USD"
        ));
        let duplicate = KalshiStreamEvent::PythValue(KalshiPythValue {
            underlying_ticker: "Crypto.BTC/USD".to_owned(),
            value_usd: ExactDecimal::parse("119000.00000000").unwrap(),
            source_ts_ms: 1,
            relay_received_at_ms: Some(3),
        });
        assert!(
            assembler
                .on_kalshi(&duplicate, TimestampNs::new(3).unwrap())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn silent_official_and_pyth_subchannels_expire_at_their_age_limits() {
        let mut assembler = assembler();
        assembler.configure_freshness(
            BTreeMap::from([
                ("kalshi".to_owned(), 5),
                ("kalshi-pyth:Crypto.BTC/USD".to_owned(), 5),
            ]),
            5,
        );
        assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 10,
                    yes_bids: vec![level(400_000, 2_000_000)],
                    no_bids: vec![level(500_000, 3_000_000)],
                }),
                TimestampNs::new(1).unwrap(),
            )
            .unwrap();
        assembler
            .on_kalshi(
                &KalshiStreamEvent::OfficialBenchmark(OfficialBenchmarkFrame {
                    source_id: "official".to_owned(),
                    receive_sequence: 1,
                    received_at: TimestampNs::new(2).unwrap(),
                    raw_value: 118_235.0,
                    effective_time_ms: Some(0),
                    average_60s: None,
                    final_window_average: None,
                    final_window_count: None,
                    final_window_start_ms: None,
                    final_window_end_ms: None,
                    raw_upstream: serde_json::Value::Null,
                }),
                TimestampNs::new(2).unwrap(),
            )
            .unwrap();
        assembler
            .on_kalshi(
                &KalshiStreamEvent::PythValue(KalshiPythValue {
                    underlying_ticker: "Crypto.BTC/USD".to_owned(),
                    value_usd: ExactDecimal::parse("118234.0").unwrap(),
                    source_ts_ms: 1,
                    relay_received_at_ms: Some(1),
                }),
                TimestampNs::new(2).unwrap(),
            )
            .unwrap();

        let event = assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 11,
                    yes_bids: vec![level(410_000, 2_000_000)],
                    no_bids: vec![level(490_000, 3_000_000)],
                }),
                TimestampNs::new(8).unwrap(),
            )
            .unwrap()
            .expect("fresh selected book publishes");
        assert!(
            !event
                .features
                .iter()
                .any(|(name, _)| name == "official_brti")
        );
        assert!(
            !event
                .features
                .iter()
                .any(|(name, _)| name == "kalshi_pyth_btc_usd")
        );
        let snapshot = assembler.snapshot(TimestampNs::new(8).unwrap());
        assert!(!snapshot.official_relay_present);
        assert!(
            !snapshot
                .feature_values
                .iter()
                .any(|(name, _)| name == "official_brti")
        );
    }

    #[test]
    fn reconnect_invalidation_retains_last_source_state_for_age_weighting() {
        let mut assembler = assembler();
        assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-MARKET".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 10,
                    yes_bids: vec![level(400_000, 2_000_000)],
                    no_bids: vec![level(500_000, 3_000_000)],
                }),
                TimestampNs::new(1).unwrap(),
            )
            .unwrap();
        assembler
            .on_kalshi(
                &KalshiStreamEvent::PythValue(KalshiPythValue {
                    underlying_ticker: "Crypto.BTC/USD".to_owned(),
                    value_usd: ExactDecimal::parse("118234.0").unwrap(),
                    source_ts_ms: 1,
                    relay_received_at_ms: Some(1),
                }),
                TimestampNs::new(2).unwrap(),
            )
            .unwrap();
        assembler
            .on_kalshi(
                &KalshiStreamEvent::OfficialBenchmark(OfficialBenchmarkFrame {
                    source_id: "official".to_owned(),
                    receive_sequence: 1,
                    received_at: TimestampNs::new(3).unwrap(),
                    raw_value: 118_235.0,
                    effective_time_ms: Some(0),
                    average_60s: None,
                    final_window_average: None,
                    final_window_count: None,
                    final_window_start_ms: None,
                    final_window_end_ms: None,
                    raw_upstream: serde_json::Value::Null,
                }),
                TimestampNs::new(3).unwrap(),
            )
            .unwrap();
        assembler
            .on_leader(&LeaderQuoteFrame {
                source_id: "pyth-pro".to_owned(),
                pair: "Crypto.BTC/USD".to_owned(),
                connection_id: "pyth-0".to_owned(),
                receive_sequence: 1,
                received_at: TimestampNs::new(4).unwrap(),
                source_sequence: Some(1),
                source_time_ns: Some(1),
                bid_price_micros: Some(118_233_000_000),
                ask_price_micros: Some(118_235_000_000),
                bid_quantity_micros: None,
                ask_quantity_micros: None,
                mid_price_micros: 118_234_000_000,
            })
            .unwrap();

        assembler.invalidate_leader("pyth-pro");
        assembler.invalidate_kalshi();
        let snapshot = assembler.snapshot(TimestampNs::new(5).unwrap());
        assert!(snapshot.quotes.is_none());
        assert!(snapshot.official_relay_present);
        assert!(
            snapshot
                .feature_values
                .iter()
                .any(|(name, _)| name == "official_brti")
        );
        assert!(
            snapshot
                .feature_values
                .iter()
                .any(|(name, _)| name == "kalshi_pyth_btc_usd")
        );
        assert!(
            snapshot
                .feature_values
                .iter()
                .any(|(name, _)| name == "leader_pyth-pro_mid")
        );
    }
}
