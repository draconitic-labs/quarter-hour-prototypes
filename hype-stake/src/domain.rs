use std::{collections::BTreeMap, fmt, str::FromStr};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub type SourceId = String;
pub type MarketTicker = String;
pub type OrderId = String;
pub type ClientOrderId = String;
pub type LegId = Uuid;
pub type EvidenceId = Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Asset {
    Eth,
    Xrp,
    Hype,
    Bnb,
    Near,
    Zec,
}

impl fmt::Display for Asset {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self {
            Self::Eth => "ETH",
            Self::Xrp => "XRP",
            Self::Hype => "HYPE",
            Self::Bnb => "BNB",
            Self::Near => "NEAR",
            Self::Zec => "ZEC",
        };
        formatter.write_str(text)
    }
}

impl FromStr for Asset {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_uppercase().as_str() {
            "ETH" => Ok(Self::Eth),
            "XRP" => Ok(Self::Xrp),
            "HYPE" => Ok(Self::Hype),
            "BNB" => Ok(Self::Bnb),
            "NEAR" => Ok(Self::Near),
            "ZEC" => Ok(Self::Zec),
            other => anyhow::bail!("unsupported asset {other}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContractSide {
    Yes,
    No,
}

impl ContractSide {
    pub fn sign(self) -> Decimal {
        match self {
            Self::Yes => Decimal::ONE,
            Self::No => -Decimal::ONE,
        }
    }

    pub fn opposite(self) -> Self {
        match self {
            Self::Yes => Self::No,
            Self::No => Self::Yes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderAction {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiquidityIntent {
    PostOnly,
    RestingLimit,
    ImmediateOrCancel,
    TakerCap,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventPriority {
    /// Orders, fills, positions, benchmark observations, market lifecycle, and
    /// sequence-bearing depth deltas. Never coalesce these.
    Critical,
    /// Trades, native transactions, liquidation events, and other event flows
    /// whose multiplicity and order carry information.
    Protected,
    /// Repeated snapshots or telemetry that may be replaced by a newer state
    /// from the same lane when age pressure rises.
    Replaceable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceRole {
    KalshiMarket,
    KalshiAccount,
    OfficialBenchmark,
    ConstituentBook,
    PriceDiscoveryLeader,
    Derivatives,
    Oracle,
    NativeChain,
    NativeProtocol,
    IndependentProbability,
    Context,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContinuityState {
    Unknown,
    Continuous,
    GapDetected,
    Recovering,
    SnapshotRequired,
    Recovered,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventMetadata {
    pub event_id: Uuid,
    pub source_id: SourceId,
    pub connection_id: String,
    pub priority: EventPriority,
    pub roles: Vec<SourceRole>,
    pub source_time: Option<DateTime<Utc>>,
    pub exchange_time: Option<DateTime<Utc>>,
    pub receive_time: DateTime<Utc>,
    pub receive_unix_ns: u64,
    pub monotonic_ns: u64,
    pub sequence: Option<u64>,
    pub continuity: ContinuityState,
    pub queue_age_ms: u64,
    pub parents: Vec<Uuid>,
    pub schema_version: u16,
}

impl EventMetadata {
    pub fn child(&self, source_id: impl Into<String>, monotonic_ns: u64) -> Self {
        Self {
            event_id: Uuid::new_v4(),
            source_id: source_id.into(),
            connection_id: self.connection_id.clone(),
            priority: self.priority,
            roles: self.roles.clone(),
            source_time: self.source_time,
            exchange_time: self.exchange_time,
            receive_time: self.receive_time,
            receive_unix_ns: self.receive_unix_ns,
            monotonic_ns,
            sequence: self.sequence,
            continuity: self.continuity,
            queue_age_ms: self.queue_age_ms,
            parents: vec![self.event_id],
            schema_version: self.schema_version,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceLevel {
    pub price: Decimal,
    pub quantity: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookSnapshot {
    pub instrument: String,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
    pub checksum: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookDelta {
    pub instrument: String,
    pub side: BookSide,
    pub price: Decimal,
    pub new_quantity: Decimal,
    pub checksum: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BookSide {
    Bid,
    Ask,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradePrint {
    pub instrument: String,
    pub price: Decimal,
    pub quantity: Decimal,
    pub aggressor: Option<BookSide>,
    pub trade_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchmarkObservation {
    pub product_id: String,
    pub value: Decimal,
    pub upstream_timestamp: Option<DateTime<Utc>>,
    pub sequence: Option<u64>,
    pub running_average: Option<Decimal>,
    pub running_count: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BenchmarkReplicaObservation {
    pub value: Decimal,
    pub parent_event_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KalshiMarketDefinition {
    pub series_ticker: String,
    pub event_ticker: String,
    pub market_ticker: MarketTicker,
    pub yes_predicate_hash: String,
    pub open_time: DateTime<Utc>,
    pub close_time: DateTime<Utc>,
    pub settlement_source_text: String,
    pub benchmark_product_id: String,
    /// Opening reference average or threshold defined by the exact market rule.
    pub strike: Decimal,
    pub price_increment: Decimal,
    pub quantity_increment: Decimal,
    pub rule_hash: String,
    pub tradable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KalshiBookState {
    pub market_ticker: MarketTicker,
    pub yes_bids: Vec<PriceLevel>,
    pub yes_asks: Vec<PriceLevel>,
    pub no_bids: Vec<PriceLevel>,
    pub no_asks: Vec<PriceLevel>,
    pub synchronized: bool,
    pub sequence: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountPosition {
    pub market_ticker: MarketTicker,
    /// Positive is YES contracts and negative is NO contracts.
    pub signed_contracts: Decimal,
    pub realized_pnl_dollars: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OwnOrderUpdate {
    pub order_id: OrderId,
    pub client_order_id: ClientOrderId,
    pub market_ticker: MarketTicker,
    pub contract_side: ContractSide,
    pub action: OrderAction,
    pub price_dollars: Decimal,
    pub original_quantity: Decimal,
    pub filled_quantity: Decimal,
    pub remaining_quantity: Decimal,
    pub status: OrderStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    Planned,
    Submitted,
    Acknowledged,
    PartiallyFilled,
    Resting,
    CancelRequested,
    CancelAcknowledged,
    Replaced,
    Filled,
    Rejected,
    UnknownDisposition,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FillUpdate {
    pub fill_id: String,
    pub order_id: OrderId,
    pub market_ticker: MarketTicker,
    pub contract_side: ContractSide,
    pub action: OrderAction,
    pub price_dollars: Decimal,
    pub quantity: Decimal,
    pub fee_dollars: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountTargetVersion {
    pub market_ticker: MarketTicker,
    pub target_version: u64,
    pub transition_id: String,
    pub signed_contracts: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CancelRequested {
    pub market_ticker: MarketTicker,
    pub order_id: OrderId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeMetric {
    pub namespace: String,
    pub name: String,
    pub value: Decimal,
    pub unit: String,
    pub dimensions: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceHealthEvent {
    pub source_id: SourceId,
    pub state: SourceHealthState,
    pub detail: String,
    pub last_good_sequence: Option<u64>,
    pub oldest_queued_age_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceHealthState {
    Starting,
    Healthy,
    Quiet,
    UpstreamStale,
    LocalBacklog,
    Disconnected,
    GapDetected,
    Recovering,
    Disabled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketLifecycle {
    pub market_ticker: MarketTicker,
    pub state: MarketLifecycleState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketLifecycleState {
    Discovered,
    Open,
    Closed,
    Settled,
    Voided,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "payload", rename_all = "snake_case")]
pub enum NormalizedEventKind {
    /// Strictly parsed provider data with its complete causal ingress envelope.
    /// Phase 3 reducers consume these typed payloads; the legacy state must not
    /// reinterpret provider JSON centrally.
    CausalIngress(crate::causal_event::CausalEnvelope<crate::ingest::IngestPayload>),
    ContractGeneration(crate::contract_registry::ContractRecord),
    KalshiMarket(KalshiMarketDefinition),
    KalshiBook(KalshiBookState),
    BookSnapshot(BookSnapshot),
    BookDelta(BookDelta),
    Trade(TradePrint),
    Benchmark(BenchmarkObservation),
    BenchmarkReplica(BenchmarkReplicaObservation),
    AccountPosition(AccountPosition),
    OwnOrder(OwnOrderUpdate),
    Fill(FillUpdate),
    AccountTarget(AccountTargetVersion),
    CancelRequested(CancelRequested),
    NativeMetric(NativeMetric),
    SourceHealth(SourceHealthEvent),
    MarketLifecycle(MarketLifecycle),
    Timer(TimerEvent),
    RecoveryMarker(RecoveryMarker),
    OpaqueJson(Value),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedEvent {
    pub metadata: EventMetadata,
    pub kind: NormalizedEventKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimerEvent {
    pub market_ticker: Option<MarketTicker>,
    pub seconds_remaining: Option<Decimal>,
    pub final_minute: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryMarker {
    pub source_id: SourceId,
    pub phase: RecoveryPhase,
    pub reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryPhase {
    Entered,
    SnapshotRequested,
    SnapshotApplied,
    ContinuityRestored,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawSourceEvent {
    pub metadata: EventMetadata,
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignedTarget {
    pub market_ticker: MarketTicker,
    /// Positive values represent YES inventory and negative values represent NO.
    pub signed_contracts: Decimal,
    pub urgency: Decimal,
    pub leg_id: LegId,
    pub evidence_ids: Vec<EvidenceId>,
    pub reasons: Vec<String>,
    pub generated_monotonic_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TargetIntent {
    Active(SignedTarget),
    /// A hard truth required for coherent execution is unavailable. This is not
    /// a strategic no-action decision.
    Frozen {
        market_ticker: Option<MarketTicker>,
        reason: String,
        generated_monotonic_ns: u64,
    },
    Killed {
        reason: String,
        generated_monotonic_ns: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderIntent {
    pub client_order_id: ClientOrderId,
    pub market_ticker: MarketTicker,
    pub contract_side: ContractSide,
    pub action: OrderAction,
    pub quantity: Decimal,
    pub limit_price_dollars: Decimal,
    pub liquidity_intent: LiquidityIntent,
    pub reduce_only: bool,
    pub target_leg_id: LegId,
    pub parent_evidence: Vec<EvidenceId>,
    pub rationale: String,
}
